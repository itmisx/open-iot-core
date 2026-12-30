package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// 初始角色决定历史成员日志如何重放，不能在重启时用配置静默切换。
func ensureMetadataRole(dir string, nonVoting, existing bool) error {
	path := filepath.Join(dir, "metadata-initial-role-v1")
	want := []byte("voter\n")
	if nonVoting {
		want = []byte("non-voting\n")
	}
	got, err := os.ReadFile(path)
	if err == nil {
		if !bytes.Equal(got, want) {
			return errors.New("cluster: 元数据初始角色与磁盘守卫不一致")
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// 旧版本只支持投票副本；已有日志却无角色记录时不能升级成非投票角色。
	if existing && nonVoting {
		return errors.New("cluster: 已有元数据日志缺少非投票初始角色记录")
	}
	tmp, err := os.CreateTemp(dir, ".metadata-role-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(want); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	if err = parent.Sync(); err != nil {
		return fmt.Errorf("cluster: 同步元数据角色目录: %w", err)
	}
	return nil
}
