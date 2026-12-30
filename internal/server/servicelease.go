package server

import (
	"errors"
	"sync"
	"time"
)

// serviceLease 是离线围栏的本地时间边界，不自行证明多数派授权。
// 调用者必须在 begin 后执行权威读取，且只在授权允许时调用 confirm。
// 时间由宿主注入并须保留单调部分；许可不持久化，重启默认不允许服务。
// 尚未接入全部设备入口前，不能据此跳过失联节点的路由确认。
type serviceLease struct {
	mu       sync.Mutex
	now      func() time.Time
	ttl      time.Duration
	sequence uint64
	accepted uint64
	deadline time.Time
	revoked  bool
}

type serviceLeaseAttempt struct {
	owner    *serviceLease
	sequence uint64
	started  time.Time
}

func newServiceLease(ttl time.Duration, now func() time.Time) (*serviceLease, error) {
	if ttl <= 0 || now == nil {
		return nil, errors.New("server: 服务许可必须有正期限和单调时钟")
	}
	return &serviceLease{ttl: ttl, now: now}, nil
}

// begin 的时间点必须早于多数派读取。若从响应到达时起算，网络/进程
// 暂停会把已经过期的授权延长，协调者就无法安全等待旧许可失效。
func (l *serviceLease) begin() serviceLeaseAttempt {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revoked || l.sequence == ^uint64(0) {
		return serviceLeaseAttempt{}
	}
	l.sequence++
	return serviceLeaseAttempt{owner: l, sequence: l.sequence, started: l.now()}
}

func (l *serviceLease) confirm(attempt serviceLeaseAttempt) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.revoked || attempt.owner != l || attempt.sequence == 0 || attempt.sequence <= l.accepted {
		return false
	}
	now := l.now()
	expires := attempt.started.Add(l.ttl)
	if now.Before(attempt.started) || !now.Before(expires) {
		return false
	}
	// 新请求的时钟若反而早于此前请求，拒绝它，不能缩短后又允许旧响应
	// 恢复许可；真实宿主应提供单调时钟，测试故意模拟错误时钟。
	if !l.deadline.IsZero() && expires.Before(l.deadline) {
		return false
	}
	l.accepted, l.deadline = attempt.sequence, expires
	return true
}

func (l *serviceLease) allowed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.revoked && !l.deadline.IsZero() && l.now().Before(l.deadline)
}

// revoke 是本生命期永久的；迟到的读取、旧的续约尝试都不能重新开启。
// 临时失联只让期限自然耗尽，重新取得权威授权后才可再次 confirm。
func (l *serviceLease) revoke() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.revoked = true
	l.deadline = time.Time{}
}
