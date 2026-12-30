package store

import (
	"encoding/binary"
	"errors"
	"fmt"
)

type SessionSourceFence struct {
	Source     string `json:"source"`
	Generation uint64 `json:"generation"`
}

var errSessionSourceFenced = errors.New("store: 会话服务来源已围栏")

func sessionFencePrefix(shard uint64) []byte {
	return Key(PrefixSystem, fmt.Sprintf("session-source-fence-%d", shard), "")
}
func sessionFenceKey(shard uint64, source string) []byte {
	return append(sessionFencePrefix(shard), []byte(source)...)
}

func EncodeSessionSourceFence(source string, generation uint64) ([]byte, error) {
	if source == "" || generation == 0 {
		return nil, errors.New("store: 无效会话来源围栏")
	}
	return encodeSessionCmd(&sessionCmd{Op: sessionOpSourceFence, Fence: &SessionSourceFence{Source: source, Generation: generation}})
}
func applySessionFence(tx Tx, shard uint64, f SessionSourceFence) error {
	key := sessionFenceKey(shard, f.Source)
	raw, err := tx.Get(key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err == nil {
		if len(raw) != 8 || binary.BigEndian.Uint64(raw) == 0 {
			return errors.New("store: 会话来源围栏损坏")
		}
		if binary.BigEndian.Uint64(raw) >= f.Generation {
			return nil
		}
	}
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], f.Generation)
	return tx.Set(key, value[:])
}
func checkSessionFence(tx Tx, shard uint64, source string) error {
	if source == "" {
		found := false
		if err := tx.Scan(sessionFencePrefix(shard), func(_, _ []byte) bool { found = true; return false }); err != nil {
			return err
		}
		if found {
			return errSessionSourceFenced
		}
		return nil
	}
	raw, err := tx.Get(sessionFenceKey(shard, source))
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(raw) != 8 || binary.BigEndian.Uint64(raw) == 0 {
		return errors.New("store: 会话来源围栏损坏")
	}
	return errSessionSourceFenced
}
func (s *SessionStore) SessionSourceFenceGeneration(shard uint64, source string) (uint64, error) {
	raw, err := s.kv.Get(sessionFenceKey(shard, source))
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(raw) != 8 || binary.BigEndian.Uint64(raw) == 0 {
		return 0, errors.New("store: 会话来源围栏损坏")
	}
	return binary.BigEndian.Uint64(raw), nil
}

// WithSessionSource runs an in-memory ownership mutation before or after, never
// across, local fence installation. The callback must not call back into store.
// This is local applied-state ordering, not a quorum lease or network barrier.
func (s *SessionStore) WithSessionSource(shard uint64, source string, grant func() error) error {
	lane := &s.sourceLanes[shard%uint64(len(s.sourceLanes))]
	lane.RLock()
	defer lane.RUnlock()
	if source == "" {
		return errSessionSourceFenced
	}
	generation, err := s.SessionSourceFenceGeneration(shard, source)
	if err != nil {
		return err
	}
	if generation != 0 {
		return errSessionSourceFenced
	}
	return grant()
}

// Ordinary session writes do not change source fences, so they share the read
// side with grants. Only fence entries and replica restoration exclude grants;
// a normal persistent write must not make clean-session Claim wait for fsync.
func (s *SessionStore) lockSourceMutation(shard uint64, fence bool) func() {
	lane := &s.sourceLanes[shard%uint64(len(s.sourceLanes))]
	if fence {
		lane.Lock()
		return lane.Unlock
	}
	lane.RLock()
	return lane.RUnlock
}
