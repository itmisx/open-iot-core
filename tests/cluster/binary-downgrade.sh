#!/usr/bin/env bash
# 使用固定旧版本的完整 server 实现，在五节点真实迁移后的原盘上尝试回滚。
set -euo pipefail
cd "$(dirname "$0")/../.."
baseline_ref=94ffeef
oracle_dir=$(mktemp -d)
trap 'rm -rf "$oracle_dir"' EXIT
git archive "$baseline_ref" | tar -x -C "$oracle_dir"
cat > "$oracle_dir/internal/server/downgrade_oracle_test.go" <<'GO'
package server

import (
 "context"
 "encoding/json"
 "fmt"
 "os"
 "strings"
 "testing"
 "time"

 "github.com/itmisx/open-iot-core/internal/config"
 "github.com/itmisx/open-iot-core/internal/node"
)

func TestDowngradeOracle(t *testing.T) {
 raw, err := os.ReadFile(os.Getenv("OPENIOT_DOWNGRADE_INPUT"))
 if err != nil { t.Fatal(err) }
 var input struct { Config config.Config; Manifest node.Manifest }
 if err := json.Unmarshal(raw,&input); err != nil { t.Fatal(err) }
 dd, err := node.Open(input.Config.Node.DataDir)
 if err != nil { t.Fatal(err) }
 s, err := New(Options{Config:input.Config,DataDir:dd,Manifest:input.Manifest})
 if err != nil { t.Fatal("尚未检查布局即失败",err) }
 defer s.Close()
 ctx,cancel := context.WithTimeout(context.Background(),20*time.Second)
 defer cancel()
 err = s.Run(ctx)
 if err == nil || !strings.Contains(err.Error(),"布局不可变") { t.Fatal("旧二进制未因布局守卫拒绝",err) }
 if len(s.MQTTAddrs()) != 0 { t.Fatal("旧二进制已提供设备监听") }
 fmt.Println("BASELINE_REJECTED_DYNAMIC_LAYOUT_BEFORE_MQTT")
}
GO
(cd "$oracle_dir" && go test -c -o "$oracle_dir/baseline-server.test" ./internal/server)
OPENIOT_DOWNGRADE_BINARY="$oracle_dir/baseline-server.test" go test -race ./internal/server -run "${OPENIOT_DOWNGRADE_TESTS:-^(TestServerBoundedReplicaResize|TestFenceReplacementCoordinatorRestart|TestAutomaticPlacementPolicyOriginalDiskDowngrade|TestMetadataVoterPolicyOriginalDiskDowngrade|TestDataAccessOriginalDiskDowngrade)$}" -count=1 -v
