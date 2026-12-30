package cluster

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestDynamicLayoutGuardIsPermanentAndRejectsConflicts(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{true: "existing", false: "new-target"}[existing], func(t *testing.T) {
			dir := t.TempDir()
			layout := &ShardLayout{Count: 2, RF: 0, Replicas: map[NodeID]uint64{"a": 1, "b": 2}}
			want := makeSessionLayout(layout.Count, layout.RF, layout.Replicas)
			if existing {
				if err := ensureSessionLayout(dir, want, false); err != nil {
					t.Fatal(err)
				}
			}
			group := &ShardGroup{transport: &TLSGroup{dir: dir}, replicaOptions: &ShardOptions{Layout: layout}}
			if err := group.prepareDynamicLayout(); err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(filepath.Join(dir, sessionLayoutName))
			if err != nil {
				t.Fatal(err)
			}
			var got sessionLayoutRecord
			_ = json.Unmarshal(raw, &got)
			if got.Version != 2 {
				t.Fatal(got)
			}
			if err := ensureSessionLayout(dir, want, true); err != nil {
				t.Fatal("新版本无法恢复", err)
			}
			if err := group.prepareDynamicLayout(); err != nil {
				t.Fatal(err)
			}
			again, _ := os.ReadFile(filepath.Join(dir, sessionLayoutName))
			if string(raw) != string(again) {
				t.Fatal("守卫被降级或重写")
			}
			layout.Count++
			if err := group.prepareDynamicLayout(); err == nil {
				t.Fatal("接受冲突守卫")
			}
		})
	}
}
