package server

import (
	"bytes"
	"context"
	"fmt"
	"time"
)

const (
	// controlIdleInterval 是控制循环无事可做、或等不到变化时的间隔。
	controlIdleInterval = time.Second
	// controlActiveInterval 是刚有进展之后的间隔，也是察觉布局变化的粒度。
	controlActiveInterval = 50 * time.Millisecond
)

// controlPacer 决定控制循环多久之后跑下一轮（CLU-323）。
//
// 一次迁移由十几个必须先后完成的步骤组成，而每一步通常几十毫秒就做完。固定间隔
// 会让每一步都白等一个周期，搬迁耗时几乎全是等待。所以有变化就紧接着推进，
// 没有变化则逐次加倍退回空闲间隔——对端不可达时不能变成空转的控制流量。
type controlPacer struct {
	delay  time.Duration
	layout []byte
	seen   map[string]string
}

// wait 等到该跑下一轮，或本地布局记录与上一轮读到的不同。ctx 取消时返回 false。
//
// 察觉变化只读本地冷层，不发请求也不做读屏障。
func (p *controlPacer) wait(ctx context.Context, read func() ([]byte, error)) bool {
	delay := p.delay
	if delay <= 0 {
		delay = controlIdleInterval
	}
	due := time.NewTimer(delay)
	defer due.Stop()
	poll := time.NewTicker(controlActiveInterval)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-due.C:
			return true
		case <-poll.C:
			if raw, err := read(); err == nil && !bytes.Equal(raw, p.layout) {
				return true
			}
		}
	}
}

// begin 登记本轮所依据的布局；与上一轮不同就算一次进展。
func (p *controlPacer) begin(raw []byte) {
	if !bytes.Equal(raw, p.layout) {
		p.layout = append([]byte(nil), raw...)
		p.delay = 0
	}
}

// observe 登记某项工作这一轮的状态；与该项上一次不同就算一次进展。
//
// state 里不得放错误原文：网络错误带临时端口，每次都不同，会被当成一直有进展。
func (p *controlPacer) observe(key, state string) {
	if p.seen == nil {
		p.seen = make(map[string]string)
	}
	if p.seen[key] != state {
		p.seen[key] = state
		p.delay = 0
	}
}

// end 定下一轮的间隔。active 为假表示没有待推进的工作。
func (p *controlPacer) end(active bool) {
	switch {
	case !active:
		p.delay = controlIdleInterval
	case p.delay <= 0:
		p.delay = controlActiveInterval
	default:
		p.delay = min(p.delay*2, controlIdleInterval)
	}
}

func controlStepState(step string, replica uint64, failed bool) string {
	return fmt.Sprintf("%s/%d/%t;", step, replica, failed)
}
