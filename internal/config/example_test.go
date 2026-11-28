package config

import (
	"path/filepath"
	"testing"
)

// TestExampleConfigLoads 钉住**随仓库发布的示例配置必须能通过校验**（CLU-195）。
//
// 它看起来平淡，而缺了它漏过的正是这一轮改动的起因：`view.resync_interval`
// 在示例配置里写着 `30s`，而全仓库没有一行代码读它。改成「配了就拒」的那一刻，
// 示例配置自己就起不来了——而两份 README 都把它当作上手的起点
// （「示例配置在 examples/openiotd.yaml」）。
//
// 这条用例的判据因此是双向的：示例里出现已退场的键会红，而把一个仍然生效的
// 键从校验里误删也不会被它掩盖（那种情况示例照样通过，另有校验表的用例管）。
//
// 不另起一个 testdata 副本：副本会和真正发出去的那一份分叉，而分叉之后这条
// 用例就只证明副本是对的。
func TestExampleConfigLoads(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "openiotd.yaml")
	cfg, err := LoadFile(path)
	if err != nil {
		t.Fatalf("示例配置解析失败（它是 README 给出的上手起点）: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("示例配置通不过校验: %v", err)
	}
}
