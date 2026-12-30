package server

import (
	"sync"
	"testing"
	"time"
)

func TestServiceLeaseUsesReadStartAndExpiresClosed(t *testing.T) {
	now := time.Unix(100, 0)
	lease, err := newServiceLease(10*time.Second, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if lease.allowed() {
		t.Fatal("启动未取得授权却允许服务")
	}
	attempt := lease.begin()
	now = now.Add(9 * time.Second)
	if !lease.confirm(attempt) || !lease.allowed() {
		t.Fatal("有效授权被拒绝")
	}
	now = now.Add(time.Second)
	if lease.allowed() {
		t.Fatal("期限从响应到达重新起算")
	}
	if lease.confirm(attempt) {
		t.Fatal("过期授权重放被接受")
	}
	delayed := lease.begin()
	now = now.Add(11 * time.Second)
	if lease.confirm(delayed) || lease.allowed() {
		t.Fatal("暂停后迟到的读取延长了许可")
	}
	fresh := lease.begin()
	if !lease.confirm(fresh) || !lease.allowed() {
		t.Fatal("重新取得授权未恢复服务许可")
	}
	restarted, _ := newServiceLease(10*time.Second, func() time.Time { return now })
	if restarted.allowed() || restarted.confirm(fresh) {
		t.Fatal("重启继承了旧生命期许可")
	}
}

func TestServiceLeaseRejectsOutOfOrderAndRevocationRace(t *testing.T) {
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(10*time.Second, func() time.Time { return now })
	old := lease.begin()
	now = now.Add(time.Second)
	latest := lease.begin()
	if !lease.confirm(latest) || lease.confirm(old) {
		t.Fatal("响应乱序回退了授权")
	}
	pending := lease.begin()
	lease.revoke()
	if lease.allowed() || lease.confirm(pending) || lease.confirm(lease.begin()) {
		t.Fatal("撤销被迟到续约重新开启")
	}
}

func TestServiceLeaseRejectsInvalidInputs(t *testing.T) {
	if _, err := newServiceLease(0, time.Now); err == nil {
		t.Fatal("接受零期限")
	}
	if _, err := newServiceLease(time.Second, nil); err == nil {
		t.Fatal("接受缺失时钟")
	}
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(time.Second, func() time.Time { return now })
	if lease.confirm(serviceLeaseAttempt{}) {
		t.Fatal("接受未开始的确认")
	}
	attempt := lease.begin()
	now = now.Add(-time.Second)
	if lease.confirm(attempt) {
		t.Fatal("接受来自未来的请求起点")
	}
}

func TestServiceLeaseConcurrentRevokeWins(t *testing.T) {
	now := time.Unix(100, 0)
	lease, _ := newServiceLease(time.Second, func() time.Time { return now })
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 16; i++ {
		attempt := lease.begin()
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			lease.confirm(attempt)
			_ = lease.allowed()
		}()
	}
	close(start)
	lease.revoke()
	workers.Wait()
	if lease.allowed() {
		t.Fatal("并发确认覆盖了撤销")
	}
}
