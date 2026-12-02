package broker

import (
	"errors"
	"strings"

	"github.com/itmisx/open-iot-core/internal/authz"
)

// ErrPlatformTopic 表示有人试图伪造平台自己产出的通知。
var ErrPlatformTopic = errors.New("broker: $aws/events 下的主题仅允许平台发布")

// denyPolicyMarker 占事件里「命中策略」那一栏（PRD OBS-174），说明这次拒绝
// 不出自任何策略语句。
//
// 不能留空串：被拒日志与控制台的事件流都把「有策略名」当成「有命中语句」，
// 空串于是打出 `命中策略= 命中语句=-1`，运维拿着空串去 grep 策略文件。更要
// 紧的是策略调试器（/api/admin/v1/authz/simulate）只跑策略求值，对同一个
// 请求会答 Allow——不把真实原因随事件带出去，这条拒绝就恰好落进 AUTH-035
// 要消掉的那个坑里（「策略看起来写对了却被拒」）。
//
// 用尖括号与 emit.go 的 `<无法求值>` 是同一个办法；尖括号不是合法策略名
// （registry.ValidatePolicyName），所以不会与真的策略撞名。
const denyPolicyMarker = "<来源约束：平台保留主题>"

// platformVia 是发布入口，作为 platformDenied 的下标。
//
// 按入口分开计数而不是只给一个总数：三条入口的主体完全不同（设备、access
// key、控制台操作者），「哪条路在被试」决定下一步去看哪份凭据（OBS-176）。
type platformVia int

const (
	viaMQTT platformVia = iota
	viaData
	viaConsole
	numPlatformVia
)

var platformViaName = [...]string{"mqtt", "data", "console"}

func (v platformVia) String() string { return platformViaName[v] }

// denyPlatform 是三条入口共用的出口：判定与埋点在同一处。
//
// 分散到各入口去加计数的话，下一条发布入口会只接上判定而漏掉计数——而漏掉
// 的恰好是这道控制唯一的观测面：broker 没有 logger（它只经事件总线说话），
// 而兼容面与控制台这两条路上没有设备主体，伪造一个 clientId 填进授权事件
// 比没有事件更糟。
func (b *Broker) denyPlatform(via platformVia) error {
	b.platformDenied[via].Add(1)
	return ErrPlatformTopic
}

func (b *Broker) platformDenies() []PlatformDeny {
	out := make([]PlatformDeny, 0, numPlatformVia)
	for i := platformVia(0); i < numPlatformVia; i++ {
		out = append(out, PlatformDeny{Via: i.String(), Count: b.platformDenied[i].Load()})
	}
	return out
}

// 约束的覆盖面是 $aws/events 整个命名空间，不是 presence 一族（OBS-175）。
//
// 这个命名空间下的消息**全部由平台产出**：presence（OBS-163）、还没实现的
// 订阅事件（OBS-169 的 $aws/events/subscriptions/...）与 connect_failed
// （OBS-171）都是。按 presence 前缀收口的话，那两族实现时只要加上消费者、
// 不碰这里，新主题立刻可伪造**而现有用例照样绿**——它们断言的是 presence
// 这两个主题。设备真正要发的保留主题是 $aws/things/...（影子与任务），
// 不在这个命名空间里。
func platformTopic(name string) bool {
	return name == "$aws/events" || strings.HasPrefix(name, "$aws/events/")
}

// 平台通知的来源约束优先于策略，即使 iot:* / Resource:* 也不能放行
// （PRD OBS-173）。订阅、接收和 PublishInternal 不受影响。
func (c *conn) allowClientTopic(name string, retain bool) bool {
	if !platformTopic(name) {
		return true
	}
	act := authz.ActPublish
	if retain {
		act = authz.ActRetainPublish
	}
	// ExplicitDeny 而不是 ImplicitDeny：策略里很可能真有一条 Allow 命中了它
	// （攻击者用的就是放行一切的那种策略），说成 ImplicitDeny 会让运维去补一条
	// 永远不起作用的 Allow。StatementIndex 保持 -1，由消费者据此跳过语句号。
	c.emitAuthz(act, name, &authz.Trace{
		Decision:       authz.ExplicitDeny,
		PolicyName:     denyPolicyMarker,
		StatementIndex: -1,
	})
	// 设备这条路有授权事件（进被拒日志、指标与控制台），计数仍然要加：
	// authz_decisions_total 分不出「策略拒的」与「来源约束拒的」。
	c.b.platformDenied[viaMQTT].Add(1)
	return false
}
