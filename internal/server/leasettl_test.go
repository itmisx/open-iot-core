package server

import (
	"os"
	"strings"
	"testing"
	"time"
)

// testServiceLeaseTTL 是测试进程里的服务许可期限（TST-394）。
//
// 围栏与失去多数派的用例都要等旧许可过期，验的是「过期之后才放行、过期之后必停」，
// 与期限多长无关。不取得更短：续约要过一次多数派读，负载下可能慢到秒级，期限太短
// 会让健康节点也断续失去许可，红的就不再是被测的东西。
const testServiceLeaseTTL = 6 * time.Second

// 放在 TestMain：自我重新执行的子进程也经过这里，同一条用例里的节点期限必须一致，
// 否则协调者会早于对方的许可过期就放行。
func TestMain(m *testing.M) {
	clusterServiceLeaseTTL = testServiceLeaseTTL
	os.Exit(m.Run())
}

// useProductionServiceLease 让本条用例按生产期限跑，须在建节点之前调用。
func useProductionServiceLease(t *testing.T) {
	t.Helper()
	clusterServiceLeaseTTL = productionServiceLeaseTTL
	t.Cleanup(func() { clusterServiceLeaseTTL = testServiceLeaseTTL })
}

// 期限是节点之间的协议约束，对端按能力串里写的时长等待，两处必须一致。
func TestProductionServiceLeaseMatchesAdvertisedCapability(t *testing.T) {
	if !strings.Contains(serviceLeaseCapability, "-"+productionServiceLeaseTTL.String()+"-") {
		t.Fatalf("能力 %q 与生产期限 %s 不一致", serviceLeaseCapability, productionServiceLeaseTTL)
	}
}
