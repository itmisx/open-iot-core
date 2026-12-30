package server

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// 外部验收脚本提供固定基线的完整旧服务测试二进制；普通门禁不依赖 git 历史。
func assertBaselineDowngradeRejected(t *testing.T, r *testRig) {
	t.Helper()
	binary := os.Getenv("OPENIOT_DOWNGRADE_BINARY")
	if binary == "" {
		return
	}
	raw, err := json.Marshal(resizeProcessInput{r.cfg, r.mf})
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(t.TempDir(), "input.json")
	if err := os.WriteFile(input, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestDowngradeOracle$", "-test.timeout=25s", "-test.v")
	cmd.Env = append(os.Environ(), "OPENIOT_DOWNGRADE_INPUT="+input)
	output, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "BASELINE_REJECTED_DYNAMIC_LAYOUT_BEFORE_MQTT") {
		t.Fatalf("旧二进制回滚未按守卫拒绝: %v\n%s", err, output)
	}
	t.Log("旧二进制在启动设备监听前因动态布局守卫拒绝；继续验证新版本原盘恢复")
}
