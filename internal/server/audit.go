package server

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/itmisx/open-iot-core/internal/events"
)

// auditLogName 是审计日志的文件名，放在数据目录里，不进运行日志。
const auditLogName = "audit.log"

// 审计日志的轮转参数（OBS-161）。
//
// 此前它**不轮转**：只 O_APPEND 加逐行 fsync，一直长到把盘写满。而它和
// raft 的 WAL、bbolt 的库在同一个卷上（k8s 的 volumeClaimTemplates 就一块
// 盘），所以"审计把盘占满"的终局不是"审计写不下去"，而是**复制层写不下去、
// 节点下线**。事件日志那一侧早就有轮转（见 timeline.go），审计这边漏了。
//
// 代价要写明：轮转会丢最老的那一截，所以 **audit.log 不是归档**。要留存就
// 必须有人把它搬走（日志采集、定期归档），这一点记在 deploy/README.md。
// 单份 32 MiB、留 8 份，上限约 256 MiB：一行审计约 200 字节，256 MiB 是
// 一百多万次写操作，而管理面写操作是人和脚本发的，不是设备流量。
const (
	auditLogMaxBytes = 32 << 20
	auditLogKeep     = 8
)

// auditQueueDepth 是审计订阅者的队列深度。
//
// 比别的订阅者深得多（事件日志是 1024，控制台的 SSE 是几百），因为它是
// **全系统最慢的消费者**：每行一次 fsync，也就是每秒几百到一千行。而
// 批量预置（一次脚本建几千台设备）会在几秒内发出同样多的审计事件。
// 总线的分发是非阻塞的（契约 11 不许 Emit 阻塞在订阅者上），所以队列满
// 就是丢行——深队列不能把这件事变成不可能，只能把它变成罕见；真正让它
// 可见的是 `events_dropped_total{kind="audit"}`。
const auditQueueDepth = 8192

// auditLine 是审计文件里的一行。
//
// 字段就这些。策略正文、私钥、令牌和设备负载没有位置可放，
// 调用方若把它们塞进 Target，测试会在文件里搜到。
type auditLine struct {
	At     int64  `json:"at"`
	Node   string `json:"node"`
	Seq    uint64 `json:"seq"`
	Kind   string `json:"kind"`
	Actor  string `json:"actor,omitempty"`
	Remote string `json:"remote,omitempty"`
	Method string `json:"method,omitempty"`
	Path   string `json:"path,omitempty"`
	Action string `json:"action"`
	Target string `json:"target,omitempty"`
	Role   string `json:"role,omitempty"`
	Detail string `json:"detail,omitempty"`
}

func (s *Server) emitAudit(actor, remote, method, path, action, target string) {
	s.bus.Emit(&events.Event{
		Kind: events.KindAudit,
		Audit: events.AuditFields{
			Actor: actor, Remote: remote, Method: method,
			Path: path, Action: action, Target: target,
		},
	})
}

// watchAudit 把审计事件与集群变更写成独立的 JSON 行。
//
// 集群变更已经在总线上，这里只是它的一个消费者。再在成员变更处
// 打一行日志，就会和这条分叉，以后两边各记各的。
func (s *Server) watchAudit(ctx context.Context) {
	defer s.wg.Done()

	path := filepath.Join(s.dd.Root(), auditLogName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		s.log.Error("审计日志无法打开", "错误", err.Error())
		return
	}
	defer func() { _ = f.Close() }()

	ch, cancel := s.bus.Subscribe(events.Filter{
		Kinds: events.KindAudit.Mask() | events.KindCluster.Mask(),
	}, auditQueueDepth)
	defer cancel()

	enc := json.NewEncoder(f)
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if err := enc.Encode(toAuditLine(&ev)); err != nil {
				s.log.Error("审计日志写入失败", "错误", err.Error())
				continue
			}
			// 逐行 fsync 保留：审计要回答的是「崩溃之前那次写操作发生过
			// 吗」，而攒批会让最后那几行恰好在最该相信它的时候不在盘上。
			// 代价是这个消费者很慢，由 auditQueueDepth 与丢弃指标兜着。
			_ = f.Sync()
			// 轮转在 fsync 之后判：先保证这一行落了盘，再决定要不要换文件。
			if nf, rerr := rotateAuditLog(f, path, auditLogMaxBytes); rerr != nil {
				s.log.Error("审计日志无法轮转", "错误", rerr.Error())
			} else if nf != nil {
				f = nf
				enc = json.NewEncoder(f)
			}
		}
	}
}

// rotateAuditLog 在文件超限时换一份新的，返回新句柄（没换时返回 nil）。
//
// 代次按 `.1` 最新、`.N` 最老滚动，与 logrotate 的默认方向一致——反过来
// （追加新编号）会让「最新的归档是哪一份」取决于当前有多少份。
//
// maxBytes 由调用方传入而不是直接读常量：用例要用一个小阈值验「留几份、
// 第几份被删」，而按真阈值写一份 32 MiB 的文件只是为了验改名顺序。
func rotateAuditLog(f *os.File, path string, maxBytes int64) (*os.File, error) {
	st, err := f.Stat()
	if err != nil || st.Size() < maxBytes {
		// Stat 失败不当成轮转失败：它不该让审计写入中断，而下一行会再试。
		return nil, nil
	}
	_ = f.Close()
	// 代次整体后移一位，`.N` 被 `.N-1` 覆盖掉——**上限就是这么成立的**：
	// 编号只到 auditLogKeep，所以第 keep 代被下一次轮转盖掉而不是另起一个
	// 编号。这里刻意不先 os.Remove 那一代：POSIX 的 rename 本来就会覆盖目标，
	// 多删一次只是看起来更谨慎（第一版写了那一行，而把它去掉用例照旧全绿
	// ——那说明它什么也没做）。
	for i := auditLogKeep - 1; i >= 1; i-- {
		_ = os.Rename(fmt.Sprintf("%s.%d", path, i), fmt.Sprintf("%s.%d", path, i+1))
	}
	if err := os.Rename(path, path+".1"); err != nil {
		// 改名失败时仍要把文件重新打开：否则这个节点此后一行审计也不写，
		// 而那比"轮转没成功"严重得多。
		nf, oerr := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if oerr != nil {
			return nil, oerr
		}
		return nf, err
	}
	nf, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	return nf, nil
}

// AppendAudit 把命令行上已经成功的写操作追加进 audit.log。
//
// 命令行和节点不是同一个进程，没有事件总线可发。这里写的一行与
// watchAudit 的字段相同，避免两套格式。调用方只在操作成功之后调用：
// 失败的签发若也记一行，审计会把没发生的事说成发生了。
// 目标只放指纹、设备名或吊销原因。私钥没有字段可放。
func AppendAudit(dir string, at int64, nodeID, path, action, target string) error {
	raw, err := json.Marshal(auditLine{
		At: at, Node: nodeID, Kind: events.KindAudit.String(),
		Actor: "cli", Method: "cli", Path: path,
		Action: action, Target: target,
	})
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	f, err := os.OpenFile(filepath.Join(dir, auditLogName),
		os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.Write(raw)
	serr := f.Sync()
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	if serr != nil {
		return serr
	}
	return cerr
}

func toAuditLine(ev *events.Event) auditLine {
	line := auditLine{
		At: ev.AtUnixMs, Node: string(ev.Node), Seq: ev.Seq, Kind: ev.Kind.String(),
	}
	switch ev.Kind {
	case events.KindCluster:
		line.Action = "Cluster"
		line.Target = string(ev.Cluster.Member)
		line.Role = ev.Cluster.Role
		line.Detail = ev.Cluster.Detail
	default:
		line.Actor = ev.Audit.Actor
		line.Remote = ev.Audit.Remote
		line.Method = ev.Audit.Method
		line.Path = ev.Audit.Path
		line.Action = ev.Audit.Action
		line.Target = ev.Audit.Target
	}
	return line
}
