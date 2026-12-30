package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

// prepareReplicaIdentity 在分片状态机 Open 前绑定本地物化状态的身份。
// fresh 仅用于已提交迁移中的新生命期，调用方须确保旧状态机完全卸载。
// 清理、applied index 归零与新身份在一个事务中完成；同一身份重试不再
// 清空追赶成果。标记是本地状态，不得进入其他节点的数据/元数据快照。
func prepareReplicaIdentity(kv KV, kind string, shard, replica uint64, fresh bool, applied []byte, prefixes []Prefix, owns func([]byte, Prefix) bool) error {
	if shard == 0 || replica == 0 || owns == nil {
		return errors.New("store: 无效的分片副本初始化参数")
	}
	key := Key(PrefixSystem, fmt.Sprintf("%s-replica-%d", kind, shard))
	return kv.InTx(true, func(tx Tx) error {
		raw, err := tx.Get(key)
		exists := err == nil
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if exists {
			if len(raw) != 8 {
				return errors.New("store: 副本身份标记损坏")
			}
			old := binary.BigEndian.Uint64(raw)
			if old == 0 {
				return errors.New("store: 副本身份标记为零")
			}
			if old == replica {
				return nil
			}
			if !fresh || replica <= old {
				return errors.New("store: 副本身份冲突或回退")
			}
		}
		if fresh {
			var keys [][]byte
			for _, prefix := range prefixes {
				if err := tx.Scan([]byte{byte(prefix)}, func(k, _ []byte) bool {
					if owns(k, prefix) {
						keys = append(keys, append([]byte(nil), k...))
					}
					return true
				}); err != nil {
					return err
				}
			}
			for _, k := range keys {
				if err := tx.Delete(k); err != nil {
					return err
				}
			}
			if err := tx.Set(applied, make([]byte, 8)); err != nil {
				return err
			}
		}
		var encoded [8]byte
		binary.BigEndian.PutUint64(encoded[:], replica)
		return tx.Set(key, encoded[:])
	})
}

func (s *SessionStore) PrepareSessionReplica(shard, replica uint64, fresh bool, owns func(string) bool) error {
	lane := &s.sourceLanes[shard%uint64(len(s.sourceLanes))]
	lane.Lock()
	defer lane.Unlock()

	if owns == nil {
		return errors.New("store: 会话副本缺少分片归属")
	}
	return prepareReplicaIdentity(s.kv, "session", shard, replica, fresh, SessionAppliedKey(shard), []Prefix{PrefixSession, PrefixQueued, PrefixSystem}, func(key []byte, prefix Prefix) bool {
		if prefix == PrefixSystem {
			return bytes.HasPrefix(key, sessionFencePrefix(shard))
		}
		client := clientOfKey(key, prefix)
		return client != "" && owns(client)
	})
}

func (s *ShadowStore) PrepareShadowReplica(shard, replica uint64, fresh bool, owns func(string) bool) error {
	if owns == nil {
		return errors.New("store: 影子副本缺少分片归属")
	}
	return prepareReplicaIdentity(s.kv, "shadow", shard, replica, fresh, ShadowAppliedKey(shard), []Prefix{PrefixShadow, PrefixSystem}, func(key []byte, prefix Prefix) bool {
		if prefix == PrefixSystem {
			return bytes.HasPrefix(key, shadowFencePrefix(shard))
		}
		parts, ok := SplitKey(key, PrefixShadow, 2)
		return ok && owns(parts[0])
	})
}
