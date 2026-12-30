package cluster

import (
	"os"
	"testing"
)

func TestReplicaRetirementIdentityAndCorruption(t *testing.T) {
	dir := t.TempDir()
	if retired, err := replicaRetired(dir, 16, 2); err != nil || retired {
		t.Fatal(retired, err)
	}
	for i := 0; i < 2; i++ {
		if err := persistReplicaRetired(dir, 16, 2); err != nil {
			t.Fatal(err)
		}
	}
	if retired, err := replicaRetired(dir, 16, 2); err != nil || !retired {
		t.Fatal(retired, err)
	}
	for _, identity := range [][2]uint64{{16, 3}, {17, 2}} {
		if retired, err := replicaRetired(dir, identity[0], identity[1]); err != nil || retired {
			t.Fatal("退役串到其他生命期", retired, err)
		}
	}
	if err := os.WriteFile(retiredReplicaPath(dir, 16, 2), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := replicaRetired(dir, 16, 2); err == nil {
		t.Fatal("损坏的退役记录未拒绝")
	}
	if err := persistReplicaRetired(dir, 16, 2); err == nil {
		t.Fatal("静默覆盖了损坏退役记录")
	}
}
