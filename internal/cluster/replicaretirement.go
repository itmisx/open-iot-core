package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var retiredReplicaRecord = []byte("openiot-retired-replica-v1\n")

func retiredReplicaPath(dir string, shard, replica uint64) string {
	return filepath.Join(dir, fmt.Sprintf("retired-replica-%d-%d", shard, replica))
}

func replicaRetired(dir string, shard, replica uint64) (bool, error) {
	raw, err := os.ReadFile(retiredReplicaPath(dir, shard, replica))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !bytes.Equal(raw, retiredReplicaRecord) {
		return false, errors.New("cluster: 副本退役记录损坏")
	}
	return true, nil
}

// 只在目标实际成员及屏障已确认后持久化；先记退役再停止，使崩溃重放不会
// 在控制面完成记录尚未提交时重启旧身份。新生命期使用新 ID，不复用该记录。
func persistReplicaRetired(dir string, shard, replica uint64) error {
	if retired, err := replicaRetired(dir, shard, replica); retired || err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".retired-replica-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(retiredReplicaRecord); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), retiredReplicaPath(dir, shard, replica)); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	return parent.Sync()
}
