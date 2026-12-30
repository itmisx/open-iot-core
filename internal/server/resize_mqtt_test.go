package server

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

type resizeMQTTDevice struct {
	id   string
	cert tls.Certificate
}

func provisionResizeMQTTDevices(t *testing.T, r *testRig) []resizeMQTTDevice {
	t.Helper()
	devices := make([]resizeMQTTDevice, 4)
	for n := 0; ; n++ {
		id := fmt.Sprintf("moving-mqtt-%d", n)
		slot := cluster.ShardFor(16, 4, id) - 16
		if devices[slot].id == "" {
			devices[slot] = resizeMQTTDevice{id: id, cert: r.issue(id)}
		}
		full := true
		for _, d := range devices {
			full = full && d.id != ""
		}
		if full {
			return devices
		}
	}
}

// 四个持久订阅覆盖全部会话分片。消息在另一节点发布，逐条核对 PUBACK、
// 送达内容与订阅端 ACK；重复投递允许，但跳号、丢失及连接失败均失败。
func startResizeMQTTTraffic(t *testing.T, subscriber, publisher *testRig, devices []resizeMQTTDevice, pubCert *tls.Certificate) (checkpoint func() func(), finish func()) {
	t.Helper()
	eventCh, cancelEvents := subscriber.s.bus.Subscribe(events.Filter{Kinds: events.KindCluster.Mask()}, 4096)
	pubEvents, cancelPubEvents := publisher.s.bus.Subscribe(events.Filter{Kinds: events.KindCluster.Mask()}, 4096)
	t.Cleanup(cancelEvents)
	t.Cleanup(cancelPubEvents)
	logFailures := func() {
		for _, source := range []struct {
			name string
			ch   <-chan events.Event
		}{{"subscriber", eventCh}, {"publisher", pubEvents}} {
		drain:
			for {
				select {
				case event, ok := <-source.ch:
					if !ok {
						break drain
					}
					t.Logf("%s cluster at=%d role=%s detail=%s", source.name, event.AtUnixMs, event.Cluster.Role, event.Cluster.Detail)
				default:
					break drain
				}
			}
		}
	}
	diagnose := func(id, topic string) {
		stacks := make([]byte, 4<<20)
		n := runtime.Stack(stacks, true)
		if f, err := os.CreateTemp("", "openiot-resize-stacks-*.log"); err == nil {
			_, writeErr := f.Write(stacks[:n])
			closeErr := f.Close()
			t.Logf("delivery at=%s fullStacks=%s writeErr=%v closeErr=%v", time.Now().Format(time.RFC3339Nano), f.Name(), writeErr, closeErr)
		}
		for _, stack := range strings.Split(string(stacks[:n]), "\n\n") {
			if strings.Contains(stack, "proposeAfterLeaderChange") || strings.Contains(stack, "checkpointLocked") || strings.Contains(stack, "runPeer") || strings.Contains(stack, "trackAndSendLocked") || strings.Contains(stack, "finishProposalBatch") || strings.Contains(stack, "runLeaderProposalLane") || strings.Contains(stack, "runProposalLane") {
				t.Log(stack)
			}
		}

		for _, rig := range []*testRig{publisher, subscriber} {
			t.Logf("delivery node=%s shardStats=%+v", rig.mf.NodeID, rig.s.shards.Stats())
			if repl := rig.s.sessions.repl.Load(); repl != nil {
				t.Logf("delivery node=%s proposalQueue=%+v", rig.mf.NodeID, repl.ProposalQueueStats())
			}
			if raw, err := rig.s.kv.Get(shardLayoutKey); err == nil {
				t.Logf("delivery node=%s layout=%s", rig.mf.NodeID, raw)
			}
			local, remote := rig.s.rt.Route([]byte(topic))
			conn, online := rig.s.brk.GetConn(id)
			state, found, err := rig.s.sessionLocal.Load(context.Background(), id)
			leader, known := rig.s.shards.LeaderNode(id)
			t.Logf("delivery node=%s ready=%t allowed=%t routeLocal=%+v routeRemote=%v online=%t conn=%+v leader=%s known=%t sessionFound=%t sessionErr=%v session=%+v", rig.mf.NodeID, rig.s.Ready(), rig.s.deviceServiceAllowed(), local, remote, online, conn, leader, known, found, err, state)
		}
	}
	clients := make([]*mqttClient, len(devices))
	for i, d := range devices {
		c, err := subscriber.dial(&d.cert)
		if err != nil {
			t.Fatal(err)
		}
		props := packet.Properties{SessionExpiry: 3600}
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte(d.id), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success {
			t.Fatal(ack.Code)
		}
		if code := c.subscribe("telemetry/" + d.id + "/#"); code.IsError() {
			t.Fatal(code)
		}
		clients[i] = c
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		matched := 0
		for _, d := range devices {
			for _, node := range publisher.s.rt.Interest().MatchInto(nil, []byte("telemetry/"+d.id+"/messages")) {
				if node == cluster.NodeID(subscriber.mf.NodeID) {
					matched++
					break
				}
			}
		}
		if matched == len(devices) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("跨节点订阅兴趣尚未收敛")
		}
		time.Sleep(20 * time.Millisecond)
	}
	pub, err := publisher.dial(pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := pub.connect("moving-mqtt-publisher"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	// 通过真实首条收发确认跨节点兴趣已可用，然后才提交扩缩容意图。
	send := func(c *mqttClient, p packet.Packet) error {
		raw, err := packet.Encode(p, packet.V5)
		if err != nil {
			return err
		}
		if err = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return err
		}
		_, err = c.nc.Write(raw)
		return err
	}
	var mu sync.Mutex
	counts := make([]int, len(devices))
	var failure error
	stop, done, ready := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		first := true
		run := func() error {
			for round := 1; ; round++ {
				for i, d := range devices {
					topic := "telemetry/" + d.id + "/messages"
					payload := fmt.Sprintf("%s/%d", d.id, round)
					pid := pub.nextPID()
					if err := send(pub, &packet.Publish{Topic: []byte(topic), Payload: []byte(payload), QoS: packet.QoS1, PacketID: pid}); err != nil {
						return err
					}
					p, err := pub.recv()
					if err != nil {
						return err
					}
					ack, ok := p.(*packet.Ack)
					if !ok || ack.Kind != packet.PUBACK || ack.PacketID != pid || ack.Code.IsError() {
						return fmt.Errorf("发布确认失败: %v", p)
					}
					for {
						p, err := clients[i].recv()
						if err != nil {
							diagnose(d.id, topic)
							return fmt.Errorf("已确认消息 %s 未送达: %w", payload, err)
						}
						msg, ok := p.(*packet.Publish)
						if !ok || string(msg.Topic) != topic || msg.QoS != packet.QoS1 {
							diagnose(d.id, topic)
							return fmt.Errorf("订阅消息无效: %v", p)
						}
						got := string(msg.Payload)
						if err := send(clients[i], &packet.Ack{Kind: packet.PUBACK, PacketID: msg.PacketID}); err != nil {
							return err
						}
						if got == payload {
							break
						}
						var seq int
						if _, err := fmt.Sscanf(got, d.id+"/%d", &seq); err != nil || seq < 1 || seq >= round {
							return fmt.Errorf("消息跳号: want=%s got=%s", payload, got)
						}
					}
					mu.Lock()
					counts[i] = round
					mu.Unlock()
				}
				if first {
					close(ready)
					first = false
				}
				select {
				case <-stop:
					return nil
				case <-time.After(25 * time.Millisecond):
				}
			}
		}
		err := run()
		mu.Lock()
		failure = err
		mu.Unlock()
	}()
	var once sync.Once
	finish = func() {
		t.Helper()
		once.Do(func() {
			close(stop)
			<-done
			for _, c := range clients {
				_ = c.nc.Close()
			}
			_ = pub.nc.Close()
		})
		mu.Lock()
		defer mu.Unlock()
		if failure != nil {
			logFailures()
			t.Error(failure)
		}
	}
	t.Cleanup(finish)
	select {
	case <-ready:
	case <-done:
		finish()
		t.Fatal("连续 MQTT 流量未启动")
	}
	checkpoint = func() func() {
		mu.Lock()
		before := append([]int(nil), counts...)
		mu.Unlock()
		return func() {
			t.Helper()
			mu.Lock()
			defer mu.Unlock()
			if failure != nil {
				logFailures()
				t.Fatal(failure)
			}
			for i, n := range counts {
				if n-before[i] < 2 {
					t.Fatalf("会话分片 %d 在迁移区间仅完成 %d 条消息", i, n-before[i])
				}
			}
		}
	}
	return checkpoint, finish
}
