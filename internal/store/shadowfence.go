package store

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/itmisx/open-iot-core/internal/shadow"
)

// ShadowSourceFence 由所在分片的日志提交；不能直接使用元数据本地视图。
// 来源身份一旦封禁不可复活，Generation 只允许单调前进。
type ShadowSourceFence struct {
	Source     string `json:"source"`
	Generation uint64 `json:"generation"`
}

func shadowFencePrefix(shard uint64) []byte {
	return Key(PrefixSystem, fmt.Sprintf("shadow-source-fence-%d", shard), "")
}
func shadowFenceKey(shard uint64, source string) []byte {
	return append(shadowFencePrefix(shard), []byte(source)...)
}

func applyShadowFence(tx Tx, shard uint64, f ShadowSourceFence) error {
	key := shadowFenceKey(shard, f.Source)
	previous, err := tx.Get(key)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return err
	}
	if err == nil {
		if len(previous) != 8 || binary.BigEndian.Uint64(previous) == 0 {
			return errors.New("store: 影子来源围栏损坏")
		}
		if binary.BigEndian.Uint64(previous) >= f.Generation {
			return nil
		}
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], f.Generation)
	return tx.Set(key, raw[:])
}

func checkShadowFence(tx Tx, shard uint64, source string) error {
	if source == "" {
		// 历史条目只能在首个分片围栏之前无来源重放。围栏和此检查
		// 共享事务/日志顺序，不能让旧格式提案绕过已经安装的围栏。
		fenced := false
		if err := tx.Scan(shadowFencePrefix(shard), func(_, _ []byte) bool {
			fenced = true
			return false
		}); err != nil {
			return err
		}
		if fenced {
			return &shadow.Error{Code: 503, Message: "影子分片已启用围栏，写入缺少服务来源"}
		}
		return nil
	}
	raw, err := tx.Get(shadowFenceKey(shard, source))
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(raw) != 8 || binary.BigEndian.Uint64(raw) == 0 {
		return errors.New("store: 影子来源围栏损坏")
	}
	return &shadow.Error{Code: 503, Message: "影子分片服务来源已围栏"}
}

// ShadowSourceFenceGeneration 的读取方必须先确认本地分片的线性一致屏障。
func (s *ShadowStore) ShadowSourceFenceGeneration(shard uint64, source string) (uint64, error) {
	raw, err := s.kv.Get(shadowFenceKey(shard, source))
	if errors.Is(err, ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(raw) != 8 || binary.BigEndian.Uint64(raw) == 0 {
		return 0, errors.New("store: 影子来源围栏损坏")
	}
	return binary.BigEndian.Uint64(raw), nil
}
