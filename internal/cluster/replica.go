package cluster

import "sync"

// SingleReplica 是单机元数据写入的 **revision 分配器**。
//
// 先把它不是什么说清楚（ARCH-078）：它**没有日志、没有落盘、也不收命令**。
// 整个类型就是一把锁加一个计数器，`Append` 不带参数——它做的唯一一件事是
// 「发一个严格递增的号，并且只在命令已经通过校验之后发」。名字里的
// 「一副本 Raft 组」是它的**来路**（ARCH-057、ARCH-077 当初就是这么写的），
// 不是它的实现：别据这个名字假定「提交了就持久了」。单机的持久性来自冷层
// 自己的 sync，与这里无关；崩溃后的 revision 由重放冷层重建
// （见 LocalStore 里那段关于 applied index 的说明）。
//
// 那它为什么还在：**单机与集群共享同一条 apply 路径**。`LocalStore.Apply`
// 先取号再改视图，于是「校验失败的命令不占号」「相同命令 ID 不重复占号」
// 这两条在单机和集群上是同一段代码保证的。把它去掉、让单机直接改视图，
// 省下的是四十行，换来的是两条路径各自演化——而集群那条的判据贵得多。
//
// 曾经还有 Voters() 与 Term() 两个方法，**除一行测试断言外没有任何调用方**，
// 删掉了：它们是这个名字最容易让人误读的部分（一个返回常量 1，一个返回
// 从不变化的 1）。要知道集群有几个投票者，问复制组，不要问这里。
type SingleReplica struct {
	mu     sync.Mutex
	commit uint64
}

// NewSingleReplica 创建一个 revision 分配器。
func NewSingleReplica() *SingleReplica {
	return &SingleReplica{}
}

// CommitIndex 返回已经发出的最后一个号。还没有命令时是 0。
//
// 它同时是「已应用的命令条数」，用例据此断言「非法命令不占号」。
func (g *SingleReplica) CommitIndex() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.commit
}

// Append 发一个号给一条**已经通过校验**的命令。
//
// 调用方必须先拒绝非法命令：号一旦发出就不能靠返回错误收回，而 revision
// 在视图里是严格递增的（契约 08 要求它是确定性全序，不是时钟）。
func (g *SingleReplica) Append() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.commit++
	return g.commit
}
