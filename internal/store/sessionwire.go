package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/session"
)

// 会话复制命令的**线格式**与合批（CLU-111 至 CLU-117、CLU-134、CLU-193）。
//
// 单独成一个文件的理由：这里的每个字节都同时被两边读——提案侧编出来、
// 状态机侧解回去，而两边在不同的进程里，可能还是不同的版本。于是改这个
// 文件等于改一个跨进程契约，而改 sessionapply.go 只是改本地怎么应用。
// 原先三件事在一个 1900 行的文件里，这个区别看不出来。
//
// 落盘的会话记录是另一回事（sessionRecord 在 session.go）：命令是"要做
// 什么"，记录是"现在是什么"。

const sessionCmdVersion = 1

// 会话命令的操作码。
//
// 数字直接进复制日志，而日志是**跨版本持久**的（快照压不掉旧日志里
// 已有的编码）。所以这些值一经分配不得重用，加新操作只能往后排。
const (
	sessionOpSave    uint8 = 1
	sessionOpDelete  uint8 = 2
	sessionOpEnqueue uint8 = 3
	sessionOpTake    uint8 = 4
	sessionOpExpire  uint8 = 5
	sessionOpReplace uint8 = 6
	// sessionOpBatch 把同一分片的多条独立命令装进一条 Raft
	// 日志。它是持久会话 CONNECT 路径的合并提案（CLU-134）。
	sessionOpBatch             uint8 = 7
	sessionOpClaim             uint8 = 8
	sessionOpDisconnect        uint8 = 9
	sessionOpResume            uint8 = 10
	sessionOpEnqueueBounded    uint8 = 11
	sessionOpSaveQueuedBounded uint8 = 12
	sessionOpSourceFence       uint8 = 13
)

// MergeSessionProposals 把多个 Access 节点已经形成的会话 batch 在 shard
// leader 上再次展平。总逻辑命令数的上限是 sessionProposalBatchMax；
// widths 让 cluster 层把状态机回来的按条判定位切回每个原始请求（每个请求
// 自己那一段不超过 64 条，所以跨节点回传的仍是一个 uint64）。
//
// 同一 clientId 可以在同一条日志里出现多次：事务按数组顺序应用，后一个
// epoch 会围栏前一个，stale 位也仍按原位置返回。禁止重复反而会让旧连接的
// 断开 Save 与新 CONNECT 的 Save 拆成两次 fsync，正是重连风暴里最常见的
// 相邻写；这里严格保留 leader 队列前缀顺序，不做重排或丢弃。
//
// 那段「攒到哪里为止」的判定在 cluster.MergeProposals：它与影子那一组
// 共用（CLU-199），这里只剩会话自己的线格式与单飞规则。
func MergeSessionProposals(items [][]byte) ([]byte, []uint8, int, error) {
	if len(items) == 0 {
		return nil, nil, 0, errors.New("store: 没有可合并的会话提案")
	}
	// 两个 scratch 在**每次合并**时各要一份，而不是每条输入一份：
	// 一条日志最多 512 条子命令，按输入分配等于每条输入都要把这两个
	// 数组清一遍（原先就是这个形状）。闭包捕获使它们只在这里出现一次。
	var (
		viewBuf [sessionProposalBatchMax]json.RawMessage
		partBuf [sessionProposalBatchMax][]byte
	)
	split := func(raw []byte) ([][]byte, bool, error) {
		return splitSessionProposal(raw, viewBuf[:0], partBuf[:0])
	}
	return cluster.MergeProposals(items, cluster.MergeLimits{
		MaxParts:        sessionProposalBatchMax,
		MaxBytes:        sessionProposalBatchMaxBytes,
		MaxPartsPerItem: sessionProposalItemWidthMax,
	}, split, joinSessionProposal)
}

// splitSessionProposal 把一条输入解成它的逻辑子命令，并判断它能不能与
// 别人同处一条日志。
//
// 两类单飞。Expire 是一次分片全库扫描，状态机刻意禁止它作为 batch 子
// 命令，单独提交也避免一次事务里重复扫描同一分片。子命令自己又是批、
// 或是 Expire 的那种输入是不合法的：把它单独提上去，让状态机按自己的
// 规则报错——跟着它让整批失败会牵连一批本来没问题的请求。
func splitSessionProposal(raw []byte, viewScratch []json.RawMessage,
	partScratch [][]byte,
) ([][]byte, bool, error) {
	cmd, err := decodeSessionMergeView(raw, true, viewScratch)
	if err != nil {
		return nil, false, err
	}
	if cmd.op == sessionOpSourceFence {
		if _, err := decodeSessionCmd(raw); err != nil {
			return nil, false, err
		}
		return append(partScratch, raw), true, nil
	}
	if cmd.op == sessionOpExpire {
		return append(partScratch, raw), true, nil
	}
	if cmd.op != sessionOpBatch {
		// 非批命令不必再解一遍：它的 op 刚刚解出来，既不是 batch 也不是
		// expire，而子命令校验要查的正是这两个。
		return append(partScratch, raw), false, nil
	}
	parts := partScratch
	for _, part := range cmd.batch {
		parts = append(parts, part)
	}
	for _, part := range parts {
		sub, derr := decodeSessionMergeView(part, false, nil)
		if derr == nil && sub.op == sessionOpSourceFence {
			return nil, false, errors.New("store: 会话业务批不能包含来源围栏")
		}
		if derr != nil || sub.op == sessionOpBatch || sub.op == sessionOpExpire || sub.op == sessionOpSourceFence {
			return parts, true, nil
		}
	}
	return parts, false, nil
}

// joinSessionProposal 把展平后的子命令编回一条批命令。
//
// 每条输入已在 decodeSessionMergeView(validate=true) 里做过完整 JSON
// 校验，split 出来的子切片天然也是合法 JSON；这里不能再让 json.Valid
// 把一条最多 1 MiB 的日志重复扫描一遍。
func joinSessionProposal(parts [][]byte) ([]byte, error) {
	return encodeSessionRawBatchUnchecked(parts), nil
}

// sessionMergeHeader 是 leader 二次合批唯一需要解码的部分。
// 不能在这里解整个 session.State：它可含订阅、在途表和离线队列，
// 64 条合批若全量反序列化，会把 leader 变成 CONNECT 的 CPU/GC 瓶颈。
type sessionMergeHeader struct {
	V        int               `json:"v"`
	Op       uint8             `json:"op"`
	ClientID string            `json:"c"`
	Batch    []json.RawMessage `json:"b"`
}

type sessionMergeView struct {
	op       uint8
	clientID []byte
	batch    []json.RawMessage
}

func decodeSessionMergeView(raw []byte, validate bool,
	batchScratch []json.RawMessage,
) (sessionMergeView, error) {
	if validate && !json.Valid(raw) {
		return sessionMergeView{}, errors.New("store: 会话命令损坏")
	}
	if op, client, batchAt, ok := canonicalSessionHeader(raw); ok {
		view := sessionMergeView{op: op, clientID: client}
		if op == sessionOpBatch {
			parts, err := splitCanonicalSessionBatch(raw, batchAt, batchScratch)
			if err != nil {
				return sessionMergeView{}, err
			}
			view.batch = parts
		}
		return view, nil
	}
	return decodeSessionMergeViewFallback(raw)
}

func decodeSessionMergeViewFallback(raw []byte) (sessionMergeView, error) {
	var h sessionMergeHeader
	if err := json.Unmarshal(raw, &h); err != nil {
		return sessionMergeView{}, fmt.Errorf("store: 会话命令损坏: %w", err)
	}
	if h.V != sessionCmdVersion {
		return sessionMergeView{}, fmt.Errorf("store: 会话命令版本 %d 不支持", h.V)
	}
	return sessionMergeView{op: h.Op, clientID: []byte(h.ClientID), batch: h.Batch}, nil
}

// canonicalSessionHeader 只读 encoding/json 对 sessionCmd 产生的固定前缀。
// clientId 含 JSON 转义时回落通用解码，不为了快路径放宽线格式。
func canonicalSessionHeader(raw []byte) (op uint8, client []byte, batchAt int, ok bool) {
	const vPrefix = `{"v":`
	if !bytes.HasPrefix(raw, []byte(vPrefix)) {
		return 0, nil, 0, false
	}
	i := len(vPrefix)
	version, next, valid := parseCanonicalUint(raw, i)
	if !valid || version != sessionCmdVersion || !bytes.HasPrefix(raw[next:], []byte(`,"op":`)) {
		return 0, nil, 0, false
	}
	i = next + len(`,"op":`)
	op64, next, valid := parseCanonicalUint(raw, i)
	if !valid || op64 > 255 || !bytes.HasPrefix(raw[next:], []byte(`,"c":"`)) {
		return 0, nil, 0, false
	}
	i = next + len(`,"c":"`)
	start := i
	for i < len(raw) {
		switch raw[i] {
		case '\\':
			return 0, nil, 0, false
		case '"':
			return uint8(op64), raw[start:i], i + 1, true
		default:
			i++
		}
	}
	return 0, nil, 0, false
}

func parseCanonicalUint(raw []byte, start int) (uint64, int, bool) {
	if start >= len(raw) || raw[start] < '0' || raw[start] > '9' {
		return 0, start, false
	}
	var n uint64
	i := start
	for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
		n = n*10 + uint64(raw[i]-'0')
		i++
	}
	return n, i, true
}

func splitCanonicalSessionBatch(raw []byte, afterClient int,
	parts []json.RawMessage,
) ([]json.RawMessage, error) {
	const batchPrefix = `,"b":[`
	if afterClient > len(raw) || !bytes.HasPrefix(raw[afterClient:], []byte(batchPrefix)) {
		return nil, errors.New("store: 会话批命令缺少 b")
	}
	i := afterClient + len(batchPrefix)
	if i >= len(raw) {
		return nil, errors.New("store: 会话批命令截断")
	}
	if raw[i] == ']' {
		return parts, nil
	}
	start, depth := i, 0
	inString, escaped := false, false
	for ; i < len(raw); i++ {
		b := raw[i]
		if inString {
			if escaped {
				escaped = false
				continue
			}
			if b == '\\' {
				escaped = true
			} else if b == '"' {
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '{', '[':
			depth++
		case '}':
			depth--
		case ']':
			if depth == 0 {
				parts = append(parts, json.RawMessage(raw[start:i]))
				return parts, nil
			}
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, json.RawMessage(raw[start:i]))
				start = i + 1
			}
		}
	}
	return nil, errors.New("store: 会话批命令截断")
}

// 状态机的返回值，由 Propose 交回提案方。
const (
	sessionResOK    uint64 = 0
	sessionResStale uint64 = 1
)

// sessionCmd 是一条会话命令。
//
// 用 JSON 而不是手写二进制：会话状态本身就是 JSON 落盘的
// （sessionRecord），再给命令发明一套编码等于同一个结构有两份编解码，
// 而它们会各自演进。体积上的差别由「这条日志的频率是设备离线时的消息
// 速率，不是全部消息速率」兜住。
type sessionCmd struct {
	V          int                `json:"v"`
	Op         uint8              `json:"op"`
	ClientID   string             `json:"c"`
	State      *session.State     `json:"s,omitempty"`
	Msg        *session.QueuedMsg `json:"m,omitempty"`
	Epoch      cluster.Epoch      `json:"e,omitempty"`
	LiveEpoch  cluster.Epoch      `json:"live_epoch,omitempty"`
	Checkpoint *[32]byte          `json:"checkpoint,omitempty"`
	QueueLimit int                `json:"queue_limit,omitempty"`
	// UpTo 是 take 要删到的序号（含）。
	//
	// take 不是"清空队列"而是"删到第 N 条"：提案方读到的那一批就是
	// 它要补发的那一批，而命令在途期间可能又入队了新的消息。写成清空
	// 会把那几条一起删掉——设备收不到，而且没有任何位置会报错。
	UpTo uint64 `json:"u,omitempty"`
	// NowMs 是 expire 判定用的时刻。
	//
	// 必须进命令：状态机不许看自己的钟（ARCH-033），否则各节点按各自
	// 的时刻判定过期，同一条日志在不同节点上产生不同结果——那是分叉，
	// 而表现是"某个节点上会话莫名消失"。
	NowMs int64 `json:"n,omitempty"`
	// Batch 仅在 Op=sessionOpBatch 时有值。用 RawMessage 避免把已经
	// 编码好的子命令再做一次 base64；子命令仍各自带版本号。
	Batch  []json.RawMessage   `json:"b,omitempty"`
	Source string              `json:"source,omitempty"`
	Fence  *SessionSourceFence `json:"source_fence,omitempty"`
}

const (
	// sessionProposalBatchMax 是一条 Raft 日志里最多装多少条逻辑命令。
	//
	// 这一栏的天花板是**物理日志条数**而不是单条日志的大小：同机多进程
	// 上一条日志至少要 leader 的 WAL、多数派的 WAL 与各副本 apply 侧各
	// 一次 fsync，而一条会话命令只有几百字节。64 条时实测三节点 4 分片
	// 4,376 条/秒，12,000 条逻辑命令用掉 204 条物理日志，其中 135 条是被
	// 这个上限截断的；放到 512 条后同一配置是 10,273 条/秒（3 轮中位数，
	// 区间 9,963–10,623），物理日志降到 49 至 52 条（CLU-193）。
	//
	// 再往上加没有意义：那一轮平均只装到 230 至 245 条，车道已经是
	// **供给受限**（队列取空）而不是宽度受限。
	//
	// 它曾经等于 64 是因为状态机的判定结果是一个 uint64 位图；现在按条的
	// 位图走 ShardEntry.ResultBits，所以这个数不再受 64 位约束。**每个
	// 请求自己那一段仍必须不超过 64 条**（跨节点回传的是切好的 uint64），
	// 而那由 sessionAccessProposalBatchMax 保证。
	sessionProposalBatchMax = 512
	// Access 侧用较小块交给 leader，leader 仍会将多块展平到
	// sessionProposalBatchMax 条。避免 40+30 这类不可拆的 Access 批让前
	// 一条 Raft 日志只装 40 条，又不降低最终的共识合批上限。
	// 它同时是「一个请求自己那一段」的位宽上限，必须不超过 64。
	sessionAccessProposalBatchMax = 16
	// sessionProposalItemWidthMax 是单条输入自己那一段的位宽上限。
	//
	// 它与上面那个数不是一回事：上面是**本节点**合批时取多少，这一个是
	// leader 对**对端送来的那条**能接受多宽。按第 6 节第 13 条，发送侧
	// 自己守着不构成保证——一条声明了 300 个子命令的输入会让宽度被截成
	// 44，而那之后的判定位全部错位（静默覆盖）。所以 leader 侧要独立拦
	// 一次，取 64：跨节点回传的是切好的一个 uint64。
	sessionProposalItemWidthMax = 64
	// 条数上限之外再限编码前大小，避免一批拥有大量订阅的会话合成一条
	// 超过 dragonboat 提案上限的命令。单条超过时仍单独提案，让下层给出
	// 权威的大小错误。条数上限放宽到 512 之后这一条是实际生效的那个
	// 约束：订阅多的会话在装满 512 条之前就先撞到 1 MiB。
	sessionProposalBatchMaxBytes = 1 << 20
	sessionProposalBatchDelay    = time.Millisecond
	// 每个 session shard 允许少量提案同时交给 Dragonboat。此前 Access
	// 合批器必须等一轮 SyncPropose 完整返回才会派下一批，8 个 shard 因而
	// 最多只有 8 个物理提案在途，重连风暴即使已经合批仍会在用户态排队。
	// 有界 pipeline 让共识库合并 WAL/传输，同时避免失去多数派时无界堆积。
	//
	// 它同时是 leader 二次合批的**供给**上限：取 8 时 leader 平均只能攒到
	// 137 条/日志，提到 32 之后是 230 至 245 条，三节点 4 分片从 7,660
	// 升到 10,273 条/秒（CLU-193）。**不要再往上取**：实测 96 更快
	// （10,855），但在途乘分片数必须留在对端连接池缓存的连接数
	// （peerPoolPerNode = 256，按对端摊）之内——8 分片下 96 正好让每个
	// 对端约 256 条并发转发，超出的部分退回「每条转发一次 TLS 握手」，
	// 也就是 CLU-120 那个形状。
	sessionProposalConcurrentMax = 32
	// pipeline 已有提案在途时，小尾批稍等一会儿，避免把持续到达的请求
	// 打散成大量单项日志；满批不受这个等待影响。
	sessionProposalConcurrentMin = 8
	sessionProposalMaxWait       = 2 * time.Millisecond
	// 重连风暴后不永久留住峰值数量的 request/channel。
	sessionProposalRequestCacheMax = 4096
	sessionProposalSliceCacheMax   = 4096
)

// SessionProposalBatchMax 导出给装配处（`MergeMaxItems`）。
//
// leader 侧实际展平到多少条，必须与状态机侧的校验上限是同一个数：写成两个
// 字面量时，某一次只调了一边的后果是 leader 提出一条状态机会拒绝的日志，
// 而那条日志已经被多数派提交了——apply 报错等于节点停下来。
const SessionProposalBatchMax = sessionProposalBatchMax

func encodeSessionCmd(c *sessionCmd) ([]byte, error) {
	c.V = sessionCmdVersion
	b, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("store: 编码会话命令失败: %w", err)
	}
	return b, nil
}

func startSessionBatch(encodedBytes int) []byte {
	// 保持与 encoding/json 的 sessionCmd 字段顺序一致，便于抓包和旧节点排查。
	out := make([]byte, 0, encodedBytes+32)
	out = append(out, `{"v":`...)
	out = strconv.AppendInt(out, sessionCmdVersion, 10)
	out = append(out, `,"op":`...)
	out = strconv.AppendUint(out, uint64(sessionOpBatch), 10)
	out = append(out, `,"c":"","b":[`...)
	return out
}

func encodeSessionRawBatch(parts []json.RawMessage) ([]byte, error) {
	total := 0
	flat := make([][]byte, len(parts))
	for i, raw := range parts {
		if !json.Valid(raw) {
			return nil, errors.New("store: 会话批命令含无效 JSON")
		}
		total += len(raw)
		flat[i] = raw
	}
	return encodeSessionRawBatchUncheckedSize(flat, total), nil
}

func encodeSessionRawBatchUnchecked(parts [][]byte) []byte {
	total := 0
	for _, raw := range parts {
		total += len(raw)
	}
	return encodeSessionRawBatchUncheckedSize(parts, total)
}

func encodeSessionRawBatchUncheckedSize(parts [][]byte, total int) []byte {
	out := startSessionBatch(total + len(parts))
	for i, raw := range parts {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, raw...)
	}
	out = append(out, ']', '}')
	return out
}

func encodeSessionRequestBatch(batch []*sessionProposalRequest) ([]byte, error) {
	total := 0
	for _, req := range batch {
		if !json.Valid(req.data) {
			return nil, errors.New("store: 会话提案含无效 JSON")
		}
		total += len(req.data)
	}
	out := startSessionBatch(total + len(batch))
	for i, req := range batch {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, req.data...)
	}
	out = append(out, ']', '}')
	return out, nil
}

func decodeSessionCmd(raw []byte) (*sessionCmd, error) {
	var c sessionCmd
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, fmt.Errorf("store: 会话命令损坏: %w", err)
	}
	if c.V != sessionCmdVersion {
		return nil, fmt.Errorf("store: 会话命令版本 %d 不支持", c.V)
	}
	if c.Op == sessionOpSourceFence {
		if c.Fence == nil || c.Fence.Source == "" || c.Fence.Generation == 0 || c.ClientID != "" || c.Source != "" || c.State != nil || c.Msg != nil || c.Epoch != 0 || c.LiveEpoch != 0 || c.Checkpoint != nil || c.QueueLimit != 0 || c.UpTo != 0 || c.NowMs != 0 || len(c.Batch) != 0 {
			return nil, errors.New("store: 无效会话来源围栏")
		}
	} else if c.Fence != nil {
		return nil, errors.New("store: 非围栏会话命令携带围栏")
	}
	return &c, nil
}
