#!/usr/bin/env bash
# 固定旧基线的真实布局读取器；不拷贝当前实现来模拟旧行为。
set -euo pipefail
cd "$(dirname "$0")/../.."
baseline_ref=94ffeef
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
git show "$baseline_ref:internal/cluster/sessionplacement.go" > "$oracle_dir/sessionplacement.go"
cat > "$oracle_dir/oracle_test.go" <<'GO'
package cluster

import (
 "encoding/json"
 "os"
 "path/filepath"
 "strings"
 "testing"
)

type NodeID string
const shardSessionBase uint64 = 16

func TestBaselineRejectsDynamicLayoutGuard(t *testing.T) {
 dir := t.TempDir()
 want := makeSessionLayout(4,3,map[NodeID]uint64{"a":1,"b":2,"c":3})
 if err := ensureSessionLayout(dir,want,false); err != nil { t.Fatal(err) }
 if err := ensureSessionLayout(dir,want,true); err != nil { t.Fatal("基线不能恢复自身 v1",err) }
 migrated := want
 migrated.Version = 2
 raw, err := json.Marshal(migrated)
 if err != nil { t.Fatal(err) }
 if err := os.WriteFile(filepath.Join(dir,sessionLayoutName),raw,0600); err != nil { t.Fatal(err) }
 if err := ensureSessionLayout(dir,want,true); err == nil || !strings.Contains(err.Error(),"布局不可变") { t.Fatal("旧版未拒绝 v2",err) }
 actual, err := os.ReadFile(filepath.Join(dir,sessionLayoutName))
 if err != nil || string(actual) != string(raw) { t.Fatal("旧版覆盖了守卫",err) }
}
GO
(cd "$oracle_dir" && GO111MODULE=off go test -count=1 -v)
