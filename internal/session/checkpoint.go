package session

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
)

// ErrCheckpointChanged 表示这次恢复基于的快照已经过时。
var ErrCheckpointChanged = errors.New("session: checkpoint changed during resume")

// CheckpointToken 算出一份会话状态的指纹，用于恢复时的比较并写入。
//
// 刻意排除离线队列：它是独立追加的，发布者随时在往上加，算进指纹会让任何
// 一次并发入队都把恢复判成冲突。先 Clone 是为了让内存实现与持久实现得到
// 同一种表示（Clone 会把 nil 与空切片归一）。
func CheckpointToken(st *State) ([32]byte, error) {
	if st == nil {
		return [32]byte{}, nil
	}
	snapshot := st.Clone()
	snapshot.Queued = nil
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
