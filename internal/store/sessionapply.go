package store

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/itmisx/open-iot-core/internal/session"
)

// 会话复制命令的**状态机侧**（CLU-111 至 CLU-117）。
//
// 这一侧的每个函数都跑在 apply 协程上，判据是三条：批内后一条要看得见
// 前一条的效果；每条的判定值要逐条回填；出错即整批不生效、并由上层当作
// 致命（节点停止接受写入，而不是跳过那一条）。
//
// 它与 sessionrepl.go 的分工是：那边决定"提什么、什么时候提"，这边只
// 决定"收到了怎么办"。这边不许有任何等待网络的东西。

// SessionAppliedKey 是某个会话分片的 applied index 键。
//
// 一个分片一个键：分片是独立的日志，序号互不相干。合用一个键会让任一
// 分片的进度覆盖掉其余分片的（CLU-109 的那条约束对每个分片各成立一次）。
func SessionAppliedKey(shard uint64) []byte {
	return Key(PrefixSystem, fmt.Sprintf("session-applied-%d", shard))
}

// SessionAppliedIndex 读出某个分片已持久化到哪一条。
func (s *SessionStore) SessionAppliedIndex(shard uint64) uint64 {
	raw, err := s.kv.Get(SessionAppliedKey(shard))
	if err != nil || len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

func appliedIndexOp(shard, index uint64) Op {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], index)
	return Op{Kind: OpSet, Key: SessionAppliedKey(shard), Value: b[:]}
}

// kvReader 是 ops 构造函数需要的读能力。
//
// 它的存在是为了让同一段逻辑既能从 KV 读（单条 apply、补发前的预读），
// 也能从一个**写事务**里读（按批 apply，CLU-125）。两者的区别正是这一
// 条改动的全部：事务里的读看得见同一批里前面几条命令的写入，而批内
// 后一条必须看得见前一条——入队序号是在 apply 时由当前状态推出的
// （CLU-115），看不见就撞号，而撞号的表现是一条消息静默覆盖另一条。
type kvReader interface {
	Get(key []byte) ([]byte, error)
	Scan(prefix []byte, fn func(key, value []byte) bool) error
}

// ApplySessionCmd 应用一条已提交的会话命令。
//
// 状态与 applied index 进**同一个 Batch**（CLU-109）：分两次写会留出一个
// 窗口，在那里崩溃之后 Open 报的位置与盘上实际的状态不符——报大了就是
// 跳过日志，而 dragonboat 不会重放已被快照压掉的那些，于是丢数据。
//
// sync 传 false 不是放松持久性：bbolt 的 Batch 仍然在返回前提交并 fsync，
// 只是把多个并发调用合进同一个事务（见 boltKV.write）。会话写入落在
// CONNECT 与发布路径上，逐条 fsync 时它就是建连速率的天花板（MQTT-118）。
func (s *SessionStore) ApplySessionCmd(shard, index uint64, data []byte,
	owns func(string) bool,
) (uint64, error) {
	cmd, err := decodeSessionCmd(data)
	if err != nil {
		// 解不开的命令是致命的：它已被多数派提交，别的节点会应用它，
		// 本节点跳过就是状态机分叉。返回错误让 dragonboat 停掉本节点。
		return 0, err
	}
	unlock := s.lockSourceMutation(shard, cmd.Op == sessionOpSourceFence)
	defer unlock()

	if cmd.Op == sessionOpBatch {
		var result uint64
		err := s.kv.InTx(false, func(tx Tx) error {
			v, aerr := s.applyBatchCmd(tx, cmd, owns, shard)
			if aerr != nil {
				return aerr
			}
			result = v
			op := appliedIndexOp(shard, index)
			return tx.Set(op.Key, op.Value)
		})
		return result, err
	}
	var result uint64
	err = s.kv.InTx(false, func(tx Tx) error {
		value, err := s.applyOneLocked(tx, cmd, owns, shard)
		if err != nil {
			return err
		}
		result = value
		op := appliedIndexOp(shard, index)
		return tx.Set(op.Key, op.Value)
	})
	return result, err
}

// SessionEntry 是一批已提交会话命令中的一条。
//
// Result 由 ApplySessionBatch 回填：epoch 围栏的判定要逐条交回提案方
// （CLU-116），所以它不能是整批一个值。
type SessionEntry struct {
	Index  uint64
	Data   []byte
	Result uint64
	// ResultBits 是批命令按条的 stale 位图（一位一条），用于一条日志里
	// 装了超过 64 条命令的合并提案（CLU-193）。Result 那个 uint64 只装
	// 得下前 64 条，而合批宽度正是这一栏吞吐的主要杠杆。
	ResultBits []byte
}

// ApplySessionBatch 在**一个**写事务里应用一批已提交的会话命令（CLU-125）。
//
// 它与逐条调用 ApplySessionCmd 的区别只有一个：fsync 的次数。逐条时
// 每条命令一次事务提交，而可合并的并发度等于分片数（每个分片只有一个
// apply 协程，循环里是串行的）——实测单副本 8 分片 187 条/秒，而同一条
// 路径上把状态机换成不落盘的内存实现是 13772 条/秒，余量全在这里。
// 这正是 MQTT-119 当年在**本地**会话存储上做过的那件事（逐条 191 次/秒
// 对合并 27268 次/秒），复制路径把它丢了一次。
//
// 三件事不能丢，它们都只在多节点加并发时才显形：
//
//   - **批内后一条要看得见前一条的效果。** 所以读写都走同一个 Tx，而不是
//     先把全批的 ops 算完再一起写：入队序号是在 apply 时由当前状态推出的
//     （CLU-115），先算完的话同一批里两条 enqueue 会算出同一个序号，表现
//     是一条消息静默覆盖另一条。
//   - **每条命令的返回值要逐条保留**（CLU-116）。
//   - **applied index 要和数据进同一个事务**（CLU-109）。这里写的是这一批
//     **最后一条**的 index：中间任何一条的 index 都会让"报的位置"小于
//     "盘上的状态"，于是重启后那几条被重放，而 dragonboat 不保证重放
//     已被快照压掉的日志。
//
// 整批原子也让错误处理变简单：任何一条出错就整批回滚，由调用方把错误
// 交给 dragonboat 停掉本节点——它和逐条版一样，不跳过、不继续。
func (s *SessionStore) ApplySessionBatch(shard uint64, ents []SessionEntry,
	owns func(string) bool,
) error {
	if len(ents) == 0 {
		return nil
	}
	cmds := make([]*sessionCmd, len(ents))
	for i := range ents {
		cmd, err := decodeSessionCmd(ents[i].Data)
		if err != nil {
			// 解不开的命令是致命的（与逐条版同一条理由）：它已被多数派
			// 提交，别的节点会应用它，本节点跳过就是状态机分叉。
			return err
		}
		cmds[i] = cmd
	}
	hasFence := false
	for _, cmd := range cmds {
		hasFence = hasFence || cmd.Op == sessionOpSourceFence
	}
	unlock := s.lockSourceMutation(shard, hasFence)
	defer unlock()

	// sync 传 false：允许与别的分片的事务合并，这正是要的效果。持久性
	// 不受影响——bbolt 的 Batch 仍然在返回前提交并 fsync（见 boltKV.write）。
	return s.kv.InTx(false, func(tx Tx) error {
		// 结果每次都从头填：sync=false 的事务体可能被重跑（bbolt 的
		// Batch 语义），累积就会串味。
		for i := range ents {
			ents[i].Result, ents[i].ResultBits = 0, nil
		}
		for i := range ents {
			// 批命令走位图那条路径：一条日志可以装超过 64 条，而提案方
			// 要的是按条的判定（CLU-193）。
			if cmds[i].Op == sessionOpBatch {
				bits, err := s.applyBatchCmdBits(tx, cmds[i], owns, shard)
				if err != nil {
					return err
				}
				// Result 也要填：一条日志只装了一个 Access 批时，
				// cluster 层交回的是这个 uint64 而不是位图（那条路径
				// 还要给 Expire 回条数，所以不能改成按位切）。只填
				// 位图会让最常见的那条路径上的围栏判定静默变成
				// “没被拦”，而那是一次覆盖。
				ents[i].Result = resultBitsToUint64(bits, len(cmds[i].Batch))
				ents[i].ResultBits = bits
				continue
			}
			res, err := s.applyOneLocked(tx, cmds[i], owns, shard)
			if err != nil {
				return err
			}
			ents[i].Result = res
		}
		op := appliedIndexOp(shard, ents[len(ents)-1].Index)
		return tx.Set(op.Key, op.Value)
	})
}

// applyOneLocked 在给定事务里应用一条命令，返回状态机的判定值。
//
// lane 锁一条一取、取完即放，不是整批持着：lane 的作用是挡住同一个
// clientId 上的并发读改写，而一次只持一把就不会死锁（整批持着要先对
// clientId 排序，而那只是为了一个这里不需要的性质）。
func (s *SessionStore) applyOneLocked(tx Tx, cmd *sessionCmd,
	owns func(string) bool,
	shard uint64,
) (uint64, error) {
	if cmd.Op == sessionOpBatch {
		return s.applyBatchCmd(tx, cmd, owns, shard)
	}
	if cmd.Op == sessionOpSourceFence {
		return sessionResOK, applySessionFence(tx, shard, *cmd.Fence)
	}
	if err := checkSessionFence(tx, shard, cmd.Source); err != nil {
		if !errors.Is(err, errSessionSourceFenced) {
			return 0, err
		}
		if cmd.Op == sessionOpExpire {
			return 0, nil
		} // 删除数，不是拒绝位图。
		return sessionResStale, nil
	}
	lane := s.lane(cmd.ClientID)
	lane.Lock()
	defer lane.Unlock()
	ops, res, err := s.sessionCmdOps(tx, cmd, owns)
	if err != nil {
		return 0, err
	}
	for i := range ops {
		switch ops[i].Kind {
		case OpSet:
			if err := tx.Set(ops[i].Key, ops[i].Value); err != nil {
				return 0, err
			}
		case OpDelete:
			if err := tx.Delete(ops[i].Key); err != nil {
				return 0, err
			}
		default:
			return 0, fmt.Errorf("store: 未知的操作类型 %d", ops[i].Kind)
		}
	}
	return res, nil
}

// applyBatchCmdBits 在同一个状态机事务里顺序应用子命令。
// 返回位图的第 i 位表示第 i 条被拒绝（epoch、恢复检查点或入队限额）。
func (s *SessionStore) applyBatchCmdBits(tx Tx, cmd *sessionCmd,
	owns func(string) bool,
	shard uint64,
) ([]byte, error) {
	if len(cmd.Batch) == 0 || len(cmd.Batch) > sessionProposalBatchMax {
		return nil, fmt.Errorf("store: 会话批命令条数 %d 超出范围", len(cmd.Batch))
	}
	bits := make([]byte, (len(cmd.Batch)+7)/8)
	for i := range cmd.Batch {
		sub, err := decodeSessionCmd(cmd.Batch[i])
		if err != nil {
			return nil, err
		}
		if sub.Op == sessionOpBatch || sub.Op == sessionOpExpire || sub.Op == sessionOpSourceFence {
			return nil, fmt.Errorf("store: 会话批命令不允许子操作 %d", sub.Op)
		}
		v, err := s.applyOneLocked(tx, sub, owns, shard)
		if err != nil {
			return nil, err
		}
		// 位图一位只回答「这一条被拒了吗」，所以判的是 **!= OK** 而不是
		// 「恰好等于 stale」。新增一个拒绝码而这里还在比等号的话，那条
		// 命令会被静默当成「没被拦」，也就是一次静默覆盖（§6.23 的教训）。
		if v != sessionResOK {
			bits[i/8] |= 1 << uint(i%8)
		}
	}
	return bits, nil
}

// resultBitsToUint64 把前 min(n, 64) 位判定位折进一个 uint64。
func resultBitsToUint64(bits []byte, n int) uint64 {
	var result uint64
	for i := 0; i < n && i < 64; i++ {
		if i/8 < len(bits) && bits[i/8]&(1<<uint(i%8)) != 0 {
			result |= uint64(1) << uint(i)
		}
	}
	return result
}

// applyBatchCmd 是只能回一个 uint64 的那条路径（逐条 apply 与用例）。
//
// 超过 64 条时**报错而不是截断**：丢掉的那几位会被读成“这条没被围栏
// 拦”，而那正是契约 01 要拦的覆盖。整批 apply 走 applyBatchCmdBits。
func (s *SessionStore) applyBatchCmd(tx Tx, cmd *sessionCmd,
	owns func(string) bool,
	shard uint64,
) (uint64, error) {
	if len(cmd.Batch) > 64 {
		return 0, fmt.Errorf("store: 逐条 apply 不支持 %d 条的批命令", len(cmd.Batch))
	}
	bits, err := s.applyBatchCmdBits(tx, cmd, owns, shard)
	if err != nil {
		return 0, err
	}
	return resultBitsToUint64(bits, len(cmd.Batch)), nil
}

// sessionCmdOps 把一条命令翻成一组写入，不自己落盘。
//
// 拆出来是为了让 applied index 能和它们进同一个 Batch。所有分支都只
// **读**当前状态再算出写入——于是同一条命令在任何节点上算出的是同一组
// 写入，这正是复制日志要求的确定性。
func (s *SessionStore) sessionCmdOps(r kvReader, cmd *sessionCmd,
	owns func(string) bool,
) ([]Op, uint64, error) {
	switch cmd.Op {
	case sessionOpSaveQueuedBounded:
		return s.saveQueuedBoundedOps(r, cmd)
	case sessionOpResume:
		return s.resumeOps(r, cmd)
	case sessionOpEnqueueBounded:
		return s.enqueueBoundedOps(r, cmd)
	case sessionOpSave:
		return s.saveOps(r, cmd)
	case sessionOpDelete:
		return s.deleteOps(r, cmd)
	case sessionOpEnqueue:
		return s.enqueueOps(r, cmd)
	case sessionOpTake:
		return s.takeOps(r, cmd)
	case sessionOpDisconnect:
		return s.disconnectOps(r, cmd)
	case sessionOpClaim:
		// 记录必须仍然在：领取是「把已有的离线队列挪进检查点」，而 saveOps
		// 不要求记录存在，于是与过期清理或 clean start 的 Delete 竞争时会把
		// 一条已删掉的会话写回来（MQTT-142 同一形状）。
		//
		// 不在就是**无操作**，不是 stale：回 stale 会让 ClaimQueued 报
		// ErrStaleEpoch，而调用方把它当存储故障断开连接——内存实现对同一
		// 情形是「没有队列可领，继续」。三个实现必须一致，否则 broker 的
		// 用例在内存实现上全绿而集群里是另一套语义（与 checkWriteEpoch
		// 的注释同一条理由）。
		if _, found, perr := s.peek(r, cmd.ClientID); perr != nil || !found {
			return nil, sessionResOK, perr
		}
		ops, res, err := s.saveOps(r, cmd)
		if err != nil || res == sessionResStale {
			return ops, res, err
		}
		deletions, _, err := s.takeOps(r, cmd)
		return append(ops, deletions...), res, err
	case sessionOpExpire:
		return s.expireOps(r, cmd, owns)
	case sessionOpReplace:
		return s.replaceOps(r, cmd)
	case sessionOpBatch:
		return nil, 0, errors.New("store: 批命令必须在事务中应用")
	default:
		return nil, 0, fmt.Errorf("store: 未知的会话操作码 %d", cmd.Op)
	}
}

func (s *SessionStore) replaceOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	if cmd.State == nil || cmd.State.ClientID == "" {
		return nil, 0, errors.New("store: replace 命令缺少会话状态")
	}
	cur, found, err := s.peek(r, cmd.State.ClientID)
	if err != nil {
		return nil, 0, err
	}
	if found && cmd.State.Epoch < cur.Epoch {
		return nil, sessionResStale, nil
	}
	if found && s.staleAtEqualEpoch(cur, cmd.State) {
		return nil, sessionResStale, nil
	}
	ops, err := s.replaceStateOps(r, cmd.State)
	if err != nil {
		return nil, 0, err
	}
	return ops, sessionResOK, nil
}

func (s *SessionStore) saveOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	st := cmd.State
	if st == nil || st.ClientID == "" {
		return nil, 0, errors.New("store: save 命令缺少会话状态")
	}
	cur, found, err := s.peek(r, st.ClientID)
	if err != nil {
		return nil, 0, err
	}
	// 契约 01 的围栏判定就在这里，而不在提案之前。
	//
	// 提交之前判等于在提案方那个节点上判，而它看到的当前 epoch 可能比
	// 别的节点旧——两个节点并发接管同一个 clientId 时，旧 epoch 的那条
	// 写入就可能后落地。放在 apply 里判，看到的是日志序，判定因此唯一。
	if found && st.Epoch < cur.Epoch {
		return nil, sessionResStale, nil
	}
	// epoch 相等的那一种同样在这里判（CLU-131）。判定只看命令与当前
	// 状态，所以每个节点算出的结果相同——确定性不受影响，各节点各自
	// 累加自己的计数器。
	if found && s.staleAtEqualEpoch(cur, st) {
		return nil, sessionResStale, nil
	}
	return s.writeStateOps(r, st)
}

// writeStateOps 只负责把已经通过围栏判定的状态写下去。
func (s *SessionStore) writeStateOps(r kvReader, st *session.State) ([]Op, uint64, error) {
	bare := *st
	bare.Queued = nil
	enc, eerr := encodeSession(&bare)
	if eerr != nil {
		return nil, 0, eerr
	}
	ops := []Op{{Kind: OpSet, Key: sessionKey(st.ClientID), Value: enc}}
	// 队列只在传进来的那一份非 nil 时对账（与单机的 Save 同一条约定）。
	if st.Queued != nil {
		clear, cerr := s.queuedKeys(r, st.ClientID)
		if cerr != nil {
			return nil, 0, cerr
		}
		for _, k := range clear {
			ops = append(ops, Op{Kind: OpDelete, Key: k})
		}
		for i, m := range st.Queued {
			// 序号从 1 起重排：这一份就是队列的全部内容，没有"接着
			// 原来的序号往后排"可言。
			enc, merr := json.Marshal(&m)
			if merr != nil {
				return nil, 0, fmt.Errorf("store: 编码离线消息失败: %w", merr)
			}
			ops = append(ops, Op{
				Kind: OpSet, Key: queuedKey(st.ClientID, uint64(i)+1), Value: enc,
			})
		}
	}
	return ops, sessionResOK, nil
}

func (s *SessionStore) deleteOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	cur, found, err := s.peek(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	if !found {
		return nil, sessionResOK, nil
	}
	if cur != nil && cur.Epoch != cmd.Epoch {
		// 相等而非小于：删除是破坏性操作，只有持有当前 epoch 的那个
		// 连接有权删（与单机的 Delete 同一条）。
		return nil, sessionResStale, nil
	}
	keys, kerr := s.queuedKeys(r, cmd.ClientID)
	if kerr != nil {
		return nil, 0, kerr
	}
	ops := make([]Op, 0, len(keys)+1)
	for _, k := range keys {
		ops = append(ops, Op{Kind: OpDelete, Key: k})
	}
	return append(ops, Op{Kind: OpDelete, Key: sessionKey(cmd.ClientID)}), sessionResOK, nil
}

func (s *SessionStore) enqueueOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	if cmd.Msg == nil {
		return nil, 0, errors.New("store: enqueue 命令缺少消息")
	}
	// 序号在**应用时**由当前状态推出，不由提案方带过来。
	//
	// 这一步是确定性的来源：各节点按同一个日志序应用，于是算出同一个
	// 序号。换成提案方分配，两个节点并发入队就会撞号——而撞号的表现是
	// 一条消息静默覆盖另一条（键相同），不是报错。
	last, err := s.lastQueuedSeq(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	enc, merr := json.Marshal(cmd.Msg)
	if merr != nil {
		return nil, 0, fmt.Errorf("store: 编码离线消息失败: %w", merr)
	}
	return []Op{{
		Kind: OpSet, Key: queuedKey(cmd.ClientID, last+1), Value: enc,
	}}, sessionResOK, nil
}

func (s *SessionStore) takeOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	prefix := queuedPrefix(cmd.ClientID)
	var ops []Op
	err := r.Scan(prefix, func(key, _ []byte) bool {
		if len(key) != len(prefix)+8 {
			return true
		}
		if binary.BigEndian.Uint64(key[len(prefix):]) > cmd.UpTo {
			// 升序扫描，后面的序号只会更大，可以直接停。
			return false
		}
		ops = append(ops, Op{Kind: OpDelete, Key: append([]byte(nil), key...)})
		return true
	})
	if err != nil {
		return nil, 0, err
	}
	return ops, sessionResOK, nil
}

// expireOps 只清理**本分片拥有**的会话。
//
// 过期清理是全库扫描，它没有 clientId 可言——但它删出来的键必须落在
// 本分片的日志里，否则快照会把它们复活：另一个分片的快照含着这些键，
// 而它那条日志从没删过它们。所以同一轮清理在每个分片上各提一条命令，
// 各自只删自己那一批（CLU-114）。
func (s *SessionStore) expireOps(r kvReader, cmd *sessionCmd,
	owns func(string) bool,
) ([]Op, uint64, error) {
	if owns == nil {
		return nil, 0, errors.New("store: expire 命令缺少分片归属判定")
	}
	var ops []Op
	var ids []string
	err := r.Scan([]byte{byte(PrefixSession)}, func(key, value []byte) bool {
		st, derr := decodeSession(value)
		if derr != nil {
			if parts, ok := SplitKey(key, PrefixSession, 1); ok && owns(parts[0]) {
				ids = append(ids, parts[0])
			}
			return true
		}
		if st.Expired(cmd.NowMs) && owns(st.ClientID) {
			ids = append(ids, st.ClientID)
		}
		return true
	})
	if err != nil {
		return nil, 0, err
	}
	for _, id := range ids {
		ops = append(ops, Op{Kind: OpDelete, Key: sessionKey(id)})
		keys, kerr := s.queuedKeys(r, id)
		if kerr != nil {
			return nil, 0, kerr
		}
		for _, k := range keys {
			ops = append(ops, Op{Kind: OpDelete, Key: k})
		}
	}
	return ops, uint64(len(ids)), nil
}

// peek 读出会话当前状态（不含队列），供围栏判定使用。
func (s *SessionStore) peek(r kvReader, clientID string) (*session.State, bool, error) {
	raw, err := r.Get(sessionKey(clientID))
	if errors.Is(err, ErrNotFound) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	st, derr := decodeSession(raw)
	if derr != nil {
		// 记录损坏时按"不存在"处理，于是允许覆盖——与单机的 Save
		// 同一条理由：一个解不开的记录会让该 clientId 永久无法连接。
		return nil, false, nil
	}
	return st, true, nil
}

func (s *SessionStore) queuedKeys(r kvReader, clientID string) ([][]byte, error) {
	var keys [][]byte
	err := r.Scan(queuedPrefix(clientID), func(key, _ []byte) bool {
		keys = append(keys, append([]byte(nil), key...))
		return true
	})
	return keys, err
}

func (s *SessionStore) lastQueuedSeq(r kvReader, clientID string) (uint64, error) {
	var last uint64
	prefix := queuedPrefix(clientID)
	err := r.Scan(prefix, func(key, _ []byte) bool {
		if len(key) == len(prefix)+8 {
			last = binary.BigEndian.Uint64(key[len(prefix):])
		}
		return true
	})
	return last, err
}

// PeekQueued 读出离线队列与其中最大的序号，不删除。
//
// TakeQueued 的复制版要先读再提案（见 ReplicatedSessionStore.TakeQueued），
// 这个方法就是那一步。返回的序号用来限定命令删到哪里。
func (s *SessionStore) PeekQueued(clientID string) ([]session.QueuedMsg, uint64, error) {
	lane := s.lane(clientID)
	lane.Lock()
	defer lane.Unlock()
	msgs, err := s.loadQueued(clientID)
	if err != nil {
		return nil, 0, err
	}
	if len(msgs) == 0 {
		return nil, 0, nil
	}
	last, lerr := s.lastQueuedSeq(s.kv, clientID)
	if lerr != nil {
		return nil, 0, lerr
	}
	return msgs, last, nil
}

// --- 快照 ---

// SnapshotSessionShard 把属于某个分片的全部记录写进 w。
//
// 形如「applied index 头 + 键值流」。按分片过滤是必须的：一个分片的
// 快照被用来追平**那个分片**的落后副本，带上别的分片的数据会让接收侧
// 把那些键按本分片的日志覆盖一遍——而它们的权威在另一条日志上。
func (s *SessionStore) SnapshotSessionShard(shard uint64, owns func(string) bool,
	w io.Writer,
) error {
	var head [8]byte
	binary.BigEndian.PutUint64(head[:], s.SessionAppliedIndex(shard))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	var recordHeader [8]byte
	var writeErr error
	for _, prefix := range []Prefix{PrefixSession, PrefixQueued} {
		err := s.kv.Scan([]byte{byte(prefix)}, func(key, value []byte) bool {
			if !owns(clientOfKey(key, prefix)) {
				return true
			}
			writeErr = writeKVHeader(w, key, value, &recordHeader)
			return writeErr == nil
		})
		if err != nil {
			return err
		}
		if writeErr != nil {
			return writeErr
		}
	}
	err := s.kv.Scan(sessionFencePrefix(shard), func(key, value []byte) bool {
		writeErr = writeKVHeader(w, key, value, &recordHeader)
		return writeErr == nil
	})
	if err != nil {
		return err
	}
	return writeErr
}

// RestoreSessionShard 用快照替换本分片的记录。
//
// 先删后写，而不是直接覆盖：快照是那个分片的**全部**内容，本地多出来
// 的键（在快照之后被删掉的会话）必须跟着消失。只覆盖的话它们会留下，
// 表现是"已经删掉的会话在落后过的节点上又活了"。
func (s *SessionStore) RestoreSessionShard(shard uint64, owns func(string) bool,
	r io.Reader,
) error {
	lane := &s.sourceLanes[shard%uint64(len(s.sourceLanes))]
	lane.Lock()
	defer lane.Unlock()

	if owns == nil {
		return errors.New("store: 会话快照恢复缺少分片归属")
	}
	var head [8]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return fmt.Errorf("store: 会话快照缺少头部: %w", err)
	}
	var ops []Op
	for _, prefix := range []Prefix{PrefixSession, PrefixQueued} {
		err := s.kv.Scan([]byte{byte(prefix)}, func(key, _ []byte) bool {
			if owns(clientOfKey(key, prefix)) {
				ops = append(ops, Op{Kind: OpDelete, Key: append([]byte(nil), key...)})
			}
			return true
		})
		if err != nil {
			return err
		}
	}
	if err := s.kv.Scan(sessionFencePrefix(shard), func(key, _ []byte) bool {
		ops = append(ops, Op{Kind: OpDelete, Key: append([]byte(nil), key...)})
		return true
	}); err != nil {
		return err
	}
	seen := make(map[string]bool)
	for {
		key, value, err := readKV(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if bytes.HasPrefix(key, sessionFencePrefix(shard)) {
			if len(key) == len(sessionFencePrefix(shard)) || len(value) != 8 || binary.BigEndian.Uint64(value) == 0 || seen[string(key)] {
				return errors.New("store: 会话快照围栏损坏或重复")
			}
			seen[string(key)] = true
			ops = append(ops, Op{Kind: OpSet, Key: key, Value: value})
			continue
		}
		client := sessionSnapshotClient(key)
		if client == "" || !owns(client) {
			return fmt.Errorf("store: 会话快照含分片 %d 不拥有的键", shard)
		}
		if seen[string(key)] {
			return errors.New("store: 会话快照含重复键")
		}
		seen[string(key)] = true
		ops = append(ops, Op{Kind: OpSet, Key: key, Value: value})
	}
	// applied index 与数据同一个 Batch，同 ApplySessionCmd 的理由。
	ops = append(ops, Op{
		Kind: OpSet, Key: SessionAppliedKey(shard), Value: head[:],
	})
	return s.kv.Batch(ops, true)
}

// 只允许会话及完整八字节序号的队列键。快照不得夹带元数据、其他分片
// 的 applied index 或副本身份，也不能凭一个队列前缀猜它是合法记录。
func sessionSnapshotClient(key []byte) string {
	if len(key) < 2 {
		return ""
	}
	switch Prefix(key[0]) {
	case PrefixSession:
		if bytes.IndexByte(key[1:], KeySep) >= 0 {
			return ""
		}
		return string(key[1:])
	case PrefixQueued:
		separator := bytes.IndexByte(key[1:], KeySep)
		if separator <= 0 || len(key) != 1+separator+1+8 {
			return ""
		}
		return string(key[1 : 1+separator])
	default:
		return ""
	}
}

// clientOfKey 从一条记录的键里取出 clientId。
//
// 两种前缀的键形状不同：会话是 `c<clientID>`，队列是
// `Q<clientID>\x00<序号>`。取不出来时回空串——调用方的 owns 对空串
// 返回假，于是这条记录既不进快照也不被删，留在原地。那比"猜一个分片"
// 安全：猜错会让它在两个分片的快照里各出现一次。
func clientOfKey(key []byte, prefix Prefix) string {
	if len(key) < 1 || key[0] != byte(prefix) {
		return ""
	}
	body := key[1:]
	if prefix == PrefixQueued {
		i := bytes.IndexByte(body, KeySep)
		if i < 0 {
			return ""
		}
		return string(body[:i])
	}
	return string(body)
}

func writeKV(w io.Writer, key, value []byte) error {
	var hdr [8]byte
	return writeKVHeader(w, key, value, &hdr)
}

// writeKVHeader 允许大扫描复用头缓冲，避免每条记录因 io.Writer 接口逃逸
// 分配一个 8 字节对象。调用方串行使用 hdr。
func writeKVHeader(w io.Writer, key, value []byte, hdr *[8]byte) error {
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(key)))
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(value)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.Write(key); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

func readKV(r io.Reader) ([]byte, []byte, error) {
	var hdr [8]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil, io.EOF
		}
		return nil, nil, fmt.Errorf("store: 会话快照截断: %w", err)
	}
	kl := binary.BigEndian.Uint32(hdr[0:4])
	vl := binary.BigEndian.Uint32(hdr[4:8])
	// 上限是防御性的：快照来自对端，一个坏掉的长度会让这里申请几 GB。
	if kl > 1<<20 || vl > 1<<26 {
		return nil, nil, fmt.Errorf("store: 会话快照长度异常 %d/%d", kl, vl)
	}
	key := make([]byte, kl)
	if _, err := io.ReadFull(r, key); err != nil {
		return nil, nil, fmt.Errorf("store: 会话快照截断: %w", err)
	}
	value := make([]byte, vl)
	if _, err := io.ReadFull(r, value); err != nil {
		return nil, nil, fmt.Errorf("store: 会话快照截断: %w", err)
	}
	return key, value, nil
}

// --- 复制包装 ---

// sessionReplicaSnapshot 是 session cell 的只读快照。cluster 只把它当成
// 不透明字节转发；编码放在 store，避免传输层依赖 session 包。
//
// QueueUpTo 必须和 Queue 来自同一次本地读取。TakeQueued 随后提交的是
// “删到该序号”，而不是清空队列，因此快照之后新入队的消息不会被误删。
type sessionReplicaSnapshot struct {
	State     *session.State      `json:"s,omitempty"`
	Queue     []session.QueuedMsg `json:"q,omitempty"`
	QueueUpTo uint64              `json:"u,omitempty"`
}

// ReadReplicaSnapshot 编码一份可供非副本节点读取的完整 session-cell
// 快照。found 表示会话或队列至少有一项；队列可以在会话记录暂时不存在时
// 独立存在，所以不能只用 Load 的 found。
func (s *SessionStore) ReadReplicaSnapshot(clientID string) ([]byte, bool, error) {
	// 一把 client lane 锁内读取状态、队列与水位：既避免 Load 和
	// PeekQueued 各扫描一次队列，也保证三者来自同一个本地视图。
	lane := s.lane(clientID)
	lane.Lock()
	defer lane.Unlock()
	var st *session.State
	stateFound := false
	rawState, err := s.kv.Get(sessionKey(clientID))
	if err == nil {
		st, err = decodeSession(rawState)
		stateFound = err == nil
	} else if errors.Is(err, ErrNotFound) {
		err = nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("store: 读取远程会话快照 %s 失败: %w", clientID, err)
	}
	msgs, err := s.loadQueued(clientID)
	if err != nil {
		return nil, false, err
	}
	var upTo uint64
	if len(msgs) > 0 {
		upTo, err = s.lastQueuedSeq(s.kv, clientID)
		if err != nil {
			return nil, false, err
		}
	}
	if !stateFound && len(msgs) == 0 {
		return nil, false, nil
	}
	raw, err := json.Marshal(sessionReplicaSnapshot{
		State: st, Queue: msgs, QueueUpTo: upTo,
	})
	if err != nil {
		return nil, false, fmt.Errorf("store: 编码远程会话快照 %s 失败: %w", clientID, err)
	}
	return raw, true, nil
}

func decodeReplicaSnapshot(clientID string, raw []byte) (sessionReplicaSnapshot, error) {
	var snap sessionReplicaSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return sessionReplicaSnapshot{}, fmt.Errorf("store: 远程会话快照损坏 %s: %w", clientID, err)
	}
	return snap, nil
}

// disconnectOps 在 apply 时读权威的那份检查点——包括一次应答丢了的领取——
// 只改断开时刻。
//
// 绝不能拿调用方那份快照整体写回：领取可能已经提交而提案方没收到应答，
// 写回等于把已提交的积压抹掉。
func (s *SessionStore) disconnectOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	st, found, err := s.peek(r, cmd.ClientID)
	if err != nil || !found {
		return nil, sessionResOK, err
	}
	if st.Epoch != cmd.Epoch {
		return nil, sessionResStale, nil
	}
	st.DisconnectUnixMs = cmd.NowMs
	enc, err := encodeSession(st)
	if err != nil {
		return nil, 0, err
	}
	return []Op{{Kind: OpSet, Key: sessionKey(cmd.ClientID), Value: enc}}, sessionResOK, nil
}

// resumeOps 的「比较再写入」在 apply 时判，也就是排在所有更早的检查点写入
// 之后。判过之后 epoch 随这条日志推高，于是旧 owner 后续的写入全被围栏拦住。
//
// 本地接管走 epoch 比较而不是指纹比较：同一个节点上的交接有运行时作权威，
// 而指纹要算一次整份状态的 JSON 加 SHA256，这条路径在 CONNECT 上。
func (s *SessionStore) resumeOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	if cmd.State == nil || cmd.State.ClientID != cmd.ClientID {
		return nil, 0, errors.New("store: invalid resume state")
	}
	current, _, err := s.peek(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	if cmd.LiveEpoch.Valid() {
		if current != nil && current.Epoch > cmd.LiveEpoch {
			return nil, sessionResStale, nil
		}
	} else {
		if cmd.Checkpoint == nil {
			return nil, sessionResStale, nil
		}
		token, terr := session.CheckpointToken(current)
		if terr != nil {
			return nil, 0, terr
		}
		if token != *cmd.Checkpoint {
			return nil, sessionResStale, nil
		}
		// 指纹相符且 epoch 不变，是离线会话换归属（CLU-312），不是两个节点
		// 撞号：当前记录就是提案方看到的那一份，没有先后可争。走撞号判据会
		// 把每次移交都计成一次所有权缺陷，并拒掉"已停机节点上仍写着在线的
		// 会话改记为离线"这一种。
		if current != nil && current.Epoch == cmd.State.Epoch {
			return s.writeStateOps(r, cmd.State)
		}
	}
	return s.saveOps(r, cmd)
}

func (s *SessionStore) enqueueBoundedOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	if cmd.Msg == nil {
		return nil, 0, errors.New("store: bounded enqueue missing message")
	}
	st, found, err := s.peek(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	if !found || st.Epoch != cmd.Epoch {
		return nil, sessionResStale, nil
	}
	count, bytes, last, err := measureQueued(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	enc, err := json.Marshal(cmd.Msg)
	if err != nil {
		return nil, 0, fmt.Errorf("store: 编码离线消息失败: %w", err)
	}
	if err := session.CheckQueuedAdmission(cmd.QueueLimit,
		count+1, bytes+len(enc), st.PendingQueued); err != nil {
		return nil, sessionResStale, nil
	}
	// 不转调 enqueueOps：它会把同一次前缀扫描（取末序号）与同一次编码再做
	// 一遍，而这里两样都已经有了。apply 侧因此与不带限额那条路径付同样的
	// I/O——加限额不该顺带加一倍扫描。序号仍在**应用时**由当前状态推出
	// （enqueueOps 里那段说明讲了为什么不能由提案方分配）。
	return []Op{{
		Kind: OpSet, Key: queuedKey(cmd.ClientID, last+1), Value: enc,
	}}, sessionResOK, nil
}

// measureQueued 一次前缀扫描拿出离线消息的条数、总字节数与末序号。
//
// 只看键长与 value 长度，**不解码 value**：键是 prefix+8 字节序号。理由见
// session.CheckQueuedAdmission——这条判定在发布路径上，按 value 解码会把
// 累计 O(N²) 的成本加回来。
func measureQueued(r kvReader, clientID string) (int, int, uint64, error) {
	prefix := queuedPrefix(clientID)
	n, bytes := 0, 0
	var last uint64
	if err := r.Scan(prefix, func(key, value []byte) bool {
		if len(key) == len(prefix)+8 {
			n++
			bytes += len(value)
			// Scan 的约定是升序，所以最后看到的那个就是末序号。
			last = binary.BigEndian.Uint64(key[len(prefix):])
		}
		return true
	}); err != nil {
		return 0, 0, 0, err
	}
	return n, bytes, last, nil
}

// saveQueuedBoundedOps 按同一个 apply 事务里看得见的队列做限额判定。
//
// 在提案方判是不够的：两个节点并发入队时，各自看到的当前队列都可能比
// 真实的短（CLU-115 同一形状）。
func (s *SessionStore) saveQueuedBoundedOps(r kvReader, cmd *sessionCmd) ([]Op, uint64, error) {
	if cmd.State == nil || cmd.State.ClientID != cmd.ClientID || cmd.State.Queued != nil {
		return nil, 0, errors.New("store: invalid bounded checkpoint")
	}
	ops, res, err := s.saveOps(r, cmd)
	if err != nil || res == sessionResStale {
		return ops, res, err
	}
	count, bytes, _, err := measureQueued(r, cmd.ClientID)
	if err != nil {
		return nil, 0, err
	}
	if err := session.CheckQueuedAdmission(cmd.QueueLimit, count, bytes,
		cmd.State.PendingQueued); err != nil {
		return nil, sessionResStale, nil
	}
	return ops, res, nil
}
