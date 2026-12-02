package cluster

import (
	"errors"
	"fmt"
)

// 领导者二次合批的通用骨架（CLU-193、CLU-199）。
//
// 为什么它在这里而不是在各自的调用方：合批的收益与风险都不在"怎么编码"
// 那一层，而在这段循环的四个判定上——装不下时整条**后退**而不是截断、
// 第一条无论多大都要进去（否则它永远提不上去）、每条输入占几个逻辑命令
// 要按原位置记进 widths、以及"必须单飞"的那一条不得与别人同处一条日志。
// 其中任何一条写错的现象都是静默的：会话那边是按条判定位错位，于是一次
// 围栏变成一次覆盖（见 sliceResultBits 的说明）。
//
// 这段循环原先在会话与影子两处各有一份，影子那份是简化副本：它少了单飞
// 与嵌套校验，widths 也因为 MergeIgnoresResult 而没有消费方。两份实现
// 等于同一个微妙协议要对两次，而只有一份带着踩出来的守卫。编码仍然各自
// 管（线格式不同，而且都是热路径上的拼字节），分出来的只有判定。

// ErrNoMergeItems 是空输入。调用方通常在自己那一层先拦一次，以便错误里
// 带上它自己的域名字；留一个哨兵是为了这段循环单独可测。
var ErrNoMergeItems = errors.New("cluster: 没有可合并的提案")

// MergeSplitter 把一条输入提案解成它的逻辑子命令。
//
// parts 是这条输入在状态机看来的命令序列：普通命令是它自己一条，Access
// 节点已经合过一次的批则是它的子命令。**长度就是这条输入的判定位宽度**，
// 所以解不动也要尽量给出条数（见 solo）。
//
// solo 为真表示这一条不得与别人同处一条日志。两种来源：一是状态机刻意
// 禁止它作为子命令（会话的 Expire 是一次分片全库扫描），二是这条输入
// 自己就不合法——那时把它单独提上去，让状态机按它自己的规则报错，而不是
// 让整批跟着它一起失败。
//
// err 非 nil 表示连条数都给不出。它只在第一条上会把整批弄失败；之后的
// 位置一律当作"到此为止"，已经攒下的那些照常提交。
type MergeSplitter func(raw []byte) (parts [][]byte, solo bool, err error)

// MergeJoiner 把展平后的子命令编回一条日志。只在真的合并了两条以上时调用。
type MergeJoiner func(parts [][]byte) ([]byte, error)

// MergeLimits 是一条日志的上限。
//
// MaxParts 数的是**逻辑命令**而不是输入条数：一条输入可能自己就是一个批。
// MaxBytes 只在已经攒下至少一条时才生效——第一条无论多大都必须进得去，
// 否则它每轮都被挡在门外，表现是那个请求永久超时。
type MergeLimits struct {
	MaxParts int
	MaxBytes int
	// MaxPartsPerItem 是**单条输入自己那一段**的宽度上限。0 取 widths
	// 能表示的上限。
	//
	// 会话取 64：这一段的判定位要跨节点回传，而回传的是切好的一个
	// uint64（见 sliceResultBits）。上限由发送侧的合批器保证不够——
	// 「须由对端复现」的规则，自己保证自己不构成保证（第 6 节第 13 条）：
	// 一条声明了 300 个子命令的输入会让这里把宽度记成 44，而 44 之后的
	// 那些判定位全部错位，表现是一次围栏静默变成一次覆盖。所以这里宁可
	// 报错：报错只影响这一条，错位会影响它后面的每一条。
	MaxPartsPerItem int
}

// maxWidthPerItem 是 widths 的元素类型能表示的上限。
//
// 它不是取舍出来的数，而是线格式的事实：超过它就只能换宽 widths，
// 而不能靠"应该不会有那么多"挡着。
const maxWidthPerItem = 255

// ErrItemTooWide 是单条输入的子命令数超过了它那一段的宽度上限。
var ErrItemTooWide = errors.New("cluster: 单条提案的子命令数超过判定位宽度")

// MergeProposals 按 lim 把 items 的前缀合成一条日志。
//
// 返回：合并后的日志、每条**被消费的**输入占了几个逻辑命令、消费了几条
// 输入、错误。没有全部消费是正常结果而不是失败：调用方把剩下的留在队列
// 里下一轮再提，所以这里严格保留输入顺序，不重排也不跳过——跳过一条会让
// 同一个 clientId 的相邻两次写入换序，而换序就是覆盖。
func MergeProposals(items [][]byte, lim MergeLimits,
	split MergeSplitter, join MergeJoiner) ([]byte, []uint8, int, error) {
	if len(items) == 0 {
		return nil, nil, 0, ErrNoMergeItems
	}
	perItem := lim.MaxPartsPerItem
	if perItem <= 0 || perItem > maxWidthPerItem {
		perItem = maxWidthPerItem
	}
	flat := make([][]byte, 0, lim.MaxParts)
	widths := make([]uint8, 0, len(items))
	bytesUsed, consumed := 0, 0
	for _, raw := range items {
		parts, solo, err := split(raw)
		if err == nil && len(parts) > perItem {
			err = fmt.Errorf("%w: %d 条 > %d", ErrItemTooWide, len(parts), perItem)
		}
		if err != nil {
			if consumed == 0 {
				// 第一条就解不动：整批失败，由调用方把这个错误逐个
				// 交回等待方。后面那些还在队列里，下一轮重来。
				return nil, nil, 1, err
			}
			break
		}
		if solo || len(parts) == 0 {
			if consumed == 0 {
				return soloMerge(raw, len(parts))
			}
			break
		}
		if len(flat)+len(parts) > lim.MaxParts ||
			(consumed > 0 && bytesUsed+len(raw) > lim.MaxBytes) {
			break
		}
		flat = append(flat, parts...)
		widths = append(widths, uint8(len(parts)))
		bytesUsed += len(raw)
		consumed++
	}
	switch consumed {
	case 0:
		// 一条都没攒下（第一条就单飞或超限）。原样提它，宽度按 1 报：
		// 报 0 会让按宽度切判定位的那一侧什么也取不到，而"取不到"在
		// 会话那边等于"没被围栏拦"。
		return soloMerge(items[0], 1)
	case 1:
		// 只有一条时**不重新编码**：原样提上去，抓包看到的就是设备那条
		// 命令本身，少一层壳也少一次拼接。
		return append([]byte(nil), items[0]...), widths, 1, nil
	}
	out, err := join(flat)
	return out, widths, consumed, err
}

// soloMerge 把一条输入原样提上去。n 是它自己声明的逻辑命令数——即使这条
// 输入不合法，这个数仍然要如实返回：状态机会按它逐条回填判定位。
func soloMerge(raw []byte, n int) ([]byte, []uint8, int, error) {
	if n <= 0 {
		n = 1
	}
	return append([]byte(nil), raw...), []uint8{uint8(n)}, 1, nil
}
