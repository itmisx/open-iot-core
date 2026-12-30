package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDataAccessGuardRequiresAuthorizationAndNeverDowngrades(t *testing.T) {
	dir := t.TempDir()
	state := testPlacementState(t)
	layout := &ShardLayout{Count: 2, Replicas: map[NodeID]uint64{"a": 1, "b": 9}}
	want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
	if err := ensureSessionLayout(dir, want, false); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, sessionLayoutName)
	before, _ := os.ReadFile(path)
	group := &ShardGroup{base: 16, count: 2, transport: &TLSGroup{dir: dir, id: "a"}, replicaOptions: &ShardOptions{Layout: layout, PlacementSource: func(context.Context) (PlacementState, error) { return state, nil }}}
	digest, err := placementDigest(state)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(replicaControlRequest{Protocol: placementControlProtocol, Operation: "prepare-data-access", Generation: state.Generation, Digest: digest})
	invoke := func() error { return group.handleReplicaControl(context.Background(), 16, raw) }
	if err := invoke(); err == nil {
		t.Fatal("缺少授权仍升级守卫")
	}
	denied := errors.New("not authorized")
	group.replicaOptions.PrepareDataAccessAuthorize = func(context.Context, PlacementState) error { return denied }
	if err := invoke(); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	unchanged, _ := os.ReadFile(path)
	if string(before) != string(unchanged) {
		t.Fatal("拒绝请求改变守卫")
	}
	group.replicaOptions.PrepareDataAccessAuthorize = func(context.Context, PlacementState) error { return nil }
	if err := invoke(); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(2); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(3); err != nil {
		t.Fatal(err)
	}
	if err := group.prepareLayoutVersion(4); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	var guard sessionLayoutRecord
	if err := json.Unmarshal(data, &guard); err != nil || guard.Version != 5 {
		t.Fatal("守卫未保持v5", guard, err)
	}
	if err := ensureSessionLayout(dir, want, true); err != nil {
		t.Fatal("新版无法原盘读取", err)
	}
	for _, unsupported := range []int{0, 6} {
		if err := group.prepareLayoutVersion(unsupported); err == nil {
			t.Fatal("接受不支持的守卫版本")
		}
	}
	group.lifecycleClosed = true
	if err := invoke(); !errors.Is(err, ErrClosed) {
		t.Fatal("关闭后接受守卫准备", err)
	}
}
