package server

import (
	"context"
	"errors"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

// TestLateBindPointsFailLoudly 钉住装配期后置绑定点在绑定之前**报错而不是
// 静默成功**（CLU-196）。
//
// 这一条拦的是一个已经发生过的形状：`lateMesh.Forward` 原先返回 nil，于是
// 绑定前要跨节点投的那批帧被悄悄丢掉并报成功——订阅方收不到，发布方看不到
// 异常，事件与指标里都没有痕迹。而同一个文件里 `OnReceive` 的注释自己写着
// 「回调丢掉的后果是订阅成功但收不到」。
//
// 判据是**一个共同的哨兵错误**（errNotBound），不是「随便返回点什么」：
// 装配期的绑定点有两类——回落本地是正确语义的那一类（sessionSwitch、
// SwitchableOwnership），和没有本地等价物、只能报错的这一类（lateGroup、
// lateMesh）。统一哨兵让第二类不会再各自长出第三种行为。
func TestLateBindPointsFailLoudly(t *testing.T) {
	t.Run("复制组", func(t *testing.T) {
		var g lateGroup
		err := g.Propose([]byte("x"))
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Propose 的错误是 %v，期望匹配 errNotBound", err)
		}
	})

	t.Run("mesh 转发", func(t *testing.T) {
		m := &lateMesh{self: "node-1"}
		err := m.Forward(context.Background(),
			[]cluster.NodeID{"node-2"}, []cluster.Frame{{Topic: "t"}})
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Forward 的错误是 %v，期望匹配 errNotBound"+
				"（返回 nil 就是把帧丢了还报成功）", err)
		}
	})

	t.Run("mesh 查询", func(t *testing.T) {
		m := &lateMesh{self: "node-1"}
		res, err := m.Query(context.Background(),
			[]cluster.NodeID{"node-2"}, cluster.AdminQuery{})
		if !errors.Is(err, errNotBound) {
			t.Fatalf("绑定前 Query 的错误是 %v，期望匹配 errNotBound"+
				"（返回 nil,nil 会被扇出层当成「这些节点没有结果」，"+
				"而 ARCH-041 要的是 partial）", err)
		}
		if res != nil {
			t.Fatalf("绑定前 Query 还返回了 %d 条结果", len(res))
		}
	})
}
