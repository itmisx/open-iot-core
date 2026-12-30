package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/meta"
)

var errPlacementBusy = errors.New("server: 已有分片迁移在途或布局已被其他请求修改")
var errInvalidPlacement = errors.New("server: 无效的分片放置目标")

// planPlacementRecord 在同一记录内规划所有分片组，既不写盘也不改源映射。
// 调用方只有整条 CAS 成功后才能启动收敛。
func planPlacementRecord(raw []byte, members map[cluster.NodeID]string) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.Version != 2 && record.Version != 3 && record.Version != 4 && record.Version != 5 && record.Version != 6 {
		return nil, errors.New("server: 动态放置要求身份布局版本 2")
	}
	for node := range members {
		if record.ExcludedNodes[node] || record.FencedNodes[node] != 0 || placementPolicy(record).Draining[node] {
			return nil, errors.New("server: 目标包含已排除的退役节点")
		}
	}
	for _, state := range record.States {
		if state.Target != nil {
			return nil, errPlacementBusy
		}
	}
	changed := false
	if record.Version >= 6 {
		identities := make(map[cluster.NodeID]uint64, len(members))
		for node := range members {
			identities[node] = dataAccessIdentity(record, node)
		}
		var err error
		record.DataAccess, changed, err = planDataAccessAdmission(record.DataAccess, record, identities)
		if err != nil {
			return nil, err
		}
	}
	for name, state := range record.States {
		next, err := state.PlanMembers(record.Groups[name].RF, members)
		if errors.Is(err, cluster.ErrPlacementUnchanged) {
			continue
		}
		if err != nil {
			return nil, err
		}
		delete(record.Agreements, name)
		delete(record.RecoveryAgreements, name)
		record.States[name] = next
		changed = true
	}
	if !changed {
		return nil, cluster.ErrPlacementUnchanged
	}
	return json.Marshal(record)
}

func (s *Server) commitPlacementIntent(ctx context.Context, before, after []byte) error {
	// 两次不同旧值上的变更不能共享幂等 ID；同一请求重放则必须共享。
	hash := sha256.New()
	_, _ = hash.Write(before)
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(after)
	_, err := s.store.Apply(ctx, meta.Command{ID: "placement-intent-" + hex.EncodeToString(hash.Sum(nil)), Kind: meta.CmdCompareRecord,
		Condition: &meta.RecordCondition{Exists: true, Value: before}, Records: []meta.RecordOp{{Key: shardLayoutKey, Value: after}}})
	if err != nil {
		return err
	}
	got, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, after) {
		return errPlacementBusy
	}
	return nil
}

// placementRoundBudget 是一轮推进或交接的总上限，只为不让一轮无限占住控制循环。
//
// 不应答的对端由每次请求自己的 5 秒去发现（CLU-318），不靠这个数。删成员与提交
// 布局之前都要在同一轮里重新取得全组确认，做不完就得从头来——这里原先也是 5 秒，
// 而九节点、16 个会话分片一轮正常就要 4 至 5 秒，稍慢一点便永远不收敛。
const placementRoundBudget = 30 * time.Second

// runPlacementReconcile 在设备监听就绪前也运行；否则新节点会等待一个只有
// 就绪后才启动的控制器。尚无目标时不增加元数据读屏障或网络流量。
func (s *Server) runPlacementReconcile(ctx context.Context) {
	var pacer controlPacer
	readLayout := func() ([]byte, error) { return s.kv.Get(shardLayoutKey) }
	last := make(map[string]string)
	routingTurn := make(map[string]bool)
	for {
		if !pacer.wait(ctx, readLayout) {
			return
		}
		raw, err := s.kv.Get(shardLayoutKey)
		if err != nil {
			continue
		}
		pacer.begin(raw)
		var record shardLayoutsRecord
		if err := json.Unmarshal(raw, &record); err != nil {
			continue
		}

		active := false

		if len(record.FencedNodes) != 0 && s.shadowShards.Load() != nil {
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			fenceErr := s.reconcileShadowSourceFences(attempt)
			cancel()
			message := ""
			if fenceErr != nil {
				message = fenceErr.Error()
			}
			if message != "" && message != last["shadow-fence"] {
				s.log.Warn("影子围栏安装等待重试", "错误", message)
			}
			last["shadow-fence"] = message
		}

		if len(record.FencedNodes) != 0 && s.shards != nil {
			attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
			fenceErr := s.reconcileSessionSourceFences(attempt)
			cancel()
			message := ""
			if fenceErr != nil {
				message = fenceErr.Error()
			}
			if message != "" && message != last["session-fence"] {
				s.log.Warn("会话数据围栏安装等待重试", "错误", message)
			}
			last["session-fence"] = message
		}

		for _, name := range []string{"session", "shadow"} {
			state, exists := record.States[name]
			if !exists || state.Target == nil {
				continue
			}
			group := s.shards
			if name == "shadow" {
				group = s.shadowShards.Load()
			}
			if group == nil {
				continue
			}
			// 接入节点与纯跟随者只需响应协商。没有本地leader时主动
			// 扫描全部参与者会形成随成员数平方增长的空控制流量。
			// 永久围栏恢复仍需每个存活节点主动观察授权并等待本地
			// 服务许可到期，不能推迟到它成为leader或收到交接请求。
			if len(record.FencedNodes) == 0 && !s.repl.IsLeader() && !group.HasMigrationLeader() {
				continue
			}
			active = true
			var progress []cluster.ReplicaProgress
			// 副本推进和全组交接各自可能用完本轮预算。元数据 leader
			// 交替执行两种工作，避免总在推进后检查路由而永久饥饿；
			// 失败下一轮重新取权威记录。
			isLeader := s.repl.IsLeader()
			doRouting := isLeader && routingTurn[name]
			attempt, cancel := context.WithTimeout(ctx, placementRoundBudget)
			if isLeader {
				routingTurn[name] = !routingTurn[name]
			}
			if doRouting {
				if err := s.advanceRoutingPhase(attempt, raw, record, name, group); err != nil {
					progress = append(progress, cluster.ReplicaProgress{Shard: state.Base, Step: "routing", Error: err.Error()})
				}
			} else if err := s.confirmPlacementAgreement(attempt, raw, record, name, group); err != nil {
				progress = []cluster.ReplicaProgress{{Shard: state.Base, Step: "capabilities", Error: err.Error()}}
			} else {
				progress = group.AdvanceReplicas(attempt, state)
			}
			cancel()
			// 两种工作交替执行，须各自与自己的上一次比，否则每轮都像有变化。
			var steps strings.Builder
			for _, p := range progress {
				steps.WriteString(controlStepState(fmt.Sprintf("%d/%s", p.Shard, p.Step), p.Replica, p.Error != ""))
			}
			pacer.observe(fmt.Sprintf("%s/%t", name, doRouting), steps.String())
			reportCtx, reportCancel := context.WithTimeout(ctx, time.Second)
			if err := s.persistPlacementObservation(reportCtx, name, state, progress); err != nil {
				s.log.Warn("保存迁移观测失败", "组", name, "错误", err)
			}
			reportCancel()
			for _, p := range progress {
				key := fmt.Sprintf("%s/%d", name, p.Shard)
				if p.Error != "" && p.Error != last[key] {
					s.log.Warn("分片迁移等待重试", "组", name, "分片", p.Shard, "阶段", p.Step, "错误", p.Error)
				}
				if p.Error == "" && last[key] != "" {
					s.log.Info("分片迁移恢复推进", "组", name, "分片", p.Shard, "阶段", p.Step)
				}
				last[key] = p.Error
			}
		}
		pacer.end(active)
	}
}

// advanceRoutingPhase 只由元数据 leader 提交阶段，提交仍使用整条 CAS。
// 不依赖本轮看到的进度列表：发布前必须向每个目标询问真实投票状态。
func (s *Server) advanceRoutingPhase(ctx context.Context, raw []byte, record shardLayoutsRecord, name string, group *cluster.ShardGroup) error {
	state := record.States[name]
	if state.Target == nil {
		return nil
	}
	if err := s.confirmPlacementAgreement(ctx, raw, record, name, group); err != nil {
		return fmt.Errorf("server: 能力协商: %w", err)
	}
	if err := group.ConfirmPlacementCompatibility(ctx, state); err != nil {
		return fmt.Errorf("server: 兼容性确认: %w", err)
	}
	if !state.RoutingTarget {
		if err := group.TargetsReady(ctx, state); err != nil {
			return err
		}
		next, err := state.RouteTargetRecord()
		if err != nil {
			return err
		}
		delete(record.Agreements, name)
		delete(record.RecoveryAgreements, name)
		record.States[name] = next
		after, err := json.Marshal(record)
		if err != nil {
			return err
		}
		return s.commitPlacementIntent(ctx, raw, after)
	}
	// 每次都重取路由确认；回复丢失只会使本轮延迟，不会被当成已完成。
	if err := group.ConfirmRouting(ctx, state); err != nil {
		return fmt.Errorf("server: 路由确认: %w", err)
	}
	if err := group.TargetsSettled(ctx, state); err != nil {
		return fmt.Errorf("server: 目标收敛: %w", err)
	}
	if err := group.RetireOldReplicas(ctx, state); err != nil {
		return fmt.Errorf("server: 旧副本退役: %w", err)
	}
	next, err := state.SettledRecord()
	if err != nil {
		return err
	}
	delete(record.Agreements, name)
	delete(record.RecoveryAgreements, name)
	record.States[name] = next
	after, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, raw, after)
}

// requestPlacement 将已获准成员的目标集合声明为一个复制意图。地址从真实
// 成员表取得，不能由请求方借调整放置改写复制地址。HTTP 成功只表示意图
// 持久化，不表示搬迁完成。
func (s *Server) requestPlacement(ctx context.Context, nodes []cluster.NodeID) error {
	if s.repl == nil {
		return fmt.Errorf("%w: 单机模式不能迁移分片", errInvalidPlacement)
	}
	if !s.repl.IsLeader() {
		return cluster.ErrNotLeader
	}
	if len(nodes) == 0 {
		return fmt.Errorf("%w: 目标成员集合不能为空", errInvalidPlacement)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.repl.Barrier(5 * time.Second); err != nil {
		return err
	}
	admitted := make(map[cluster.NodeID]string)
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	for _, member := range members {
		admitted[member.ID] = member.Addr
	}
	desired := make(map[cluster.NodeID]string, len(nodes))
	for _, node := range nodes {
		addr, ok := admitted[node]
		if !ok || node == "" || addr == "" {
			return cluster.ErrNotMember
		}
		if _, duplicate := desired[node]; duplicate {
			return fmt.Errorf("%w: 目标成员重复", errInvalidPlacement)
		}
		desired[node] = addr
	}
	before, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return err
	}
	if _, err := decodeShardLayouts(before); err != nil {
		return err
	}
	var policyRecord shardLayoutsRecord
	if err := json.Unmarshal(before, &policyRecord); err != nil {
		return err
	}
	if placementPolicy(policyRecord).Mode == placementModeMembers {
		return fmt.Errorf("%w: switch to manual policy before submitting a placement target", errPlacementBusy)
	}
	after, err := planDataAccessPlacement(before, desired)
	if err != nil {
		if errors.Is(err, errPlacementBusy) || errors.Is(err, cluster.ErrPlacementUnchanged) {
			return err
		}
		return fmt.Errorf("%w: %v", errInvalidPlacement, err)
	}
	before, err = s.confirmPolicyCapabilities(ctx, before, policyRecord, dataAccessCapability)
	if err != nil {
		return err
	}
	current, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return err
	}
	latest := make(map[cluster.NodeID]string, len(current))
	for _, member := range current {
		latest[member.ID] = member.Addr
	}
	for node, addr := range desired {
		if latest[node] != addr {
			return errPlacementBusy
		}
	}
	after, err = planDataAccessPlacement(before, desired)
	if err != nil {
		return err
	}
	return s.commitPlacementIntent(ctx, before, after)
}
