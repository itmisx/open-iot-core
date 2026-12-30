package server

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/events"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

func newFleetPlacementCluster(t *testing.T, mut ...func(*config.Config)) (map[string]*testRig, map[string]string, func() *testRig) {
	t.Helper()
	ids := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	const voterLimit, sessions, shadows = 3, 16, 4
	pki := mintResizePKI(t, ids)
	peers := map[string]string{}
	replicas := map[string]uint64{}
	for i, id := range ids {
		peers[id] = freeAddr(t)
		replicas[id] = uint64(i + 1)
	}
	var logs safeBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(logs.String())
		}
	})
	rigs := map[string]*testRig{}
	for _, id := range ids {
		r := newAdminRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			if id != "a" {
				c.Node.Mode, c.Node.Seeds = config.ModeJoin, []string{peers["a"]}
			}
			c.Cluster.Voters = 3
			initialPeers := map[string]string{}
			initialReplicas := map[string]uint64{}
			for _, seed := range ids[:3] {
				initialPeers[seed] = peers[seed]
				initialReplicas[seed] = replicas[seed]
			}
			if id != "a" && id != "b" && id != "c" {
				initialPeers = map[string]string{id: peers[id]}
				initialReplicas = map[string]uint64{id: replicas[id]}
				c.Cluster.Voters = 1
			}
			c.Cluster.Replication = config.ReplicationConfig{Addr: peers[id], CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2], Peers: initialPeers, Replicas: initialReplicas, SessionShards: sessions, ShadowShards: shadows, SessionReplicationFactor: 3, ShadowReplicationFactor: 3, MetadataNonVoting: id != "a" && id != "b" && id != "c", MetadataVoterLimit: voterLimit, PumpInterval: config.Duration(50 * time.Millisecond)}
			for _, m := range mut {
				m(c)
			}
		})
		if id != "a" {
			r.cfg.Listeners.MQTTTLS.ClientCAFile = resolvePKIPaths(rigs["a"].dd, &rigs["a"].cfg).caCert
		}
		r.logw = &logs
		var err error
		r.s, err = New(Options{Config: r.cfg, DataDir: r.dd, Manifest: r.mf, Logger: slog.New(slog.NewTextHandler(&logs, nil)).With("node", id)})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		r.cancel, r.done = cancel, make(chan error, 1)
		go func() { r.done <- r.s.Run(ctx) }()
		t.Cleanup(r.stop)
		rigs[id] = r
	}
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	wait("initial nodes not ready", func() bool {
		for _, id := range ids[:3] {
			if !rigs[id].s.Ready() {
				return false
			}
		}
		return true
	})
	leader := func() *testRig { t.Helper(); return waitMetadataLeader(t, rigs, ids) }
	return rigs, peers, leader
}

// 完整Run的九个服务实例；每阶段只经管理API接纳/排空，不能用纯规划代替搬迁。
func TestFleetAutomaticResizePreservesMQTTHistory(t *testing.T) {
	rigs, peers, leader := newFleetPlacementCluster(t)
	ids := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"}
	active := append([]string(nil), ids[:3]...)
	wait := func(label string, predicate func() bool) {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for !predicate() {
			if time.Now().After(deadline) {
				t.Fatal(label)
			}
			time.Sleep(40 * time.Millisecond)
		}
	}
	read := func() shardLayoutsRecord {
		t.Helper()
		record, err := leader().s.readPlacementStatusRecord()
		if err != nil {
			t.Fatal(err)
		}
		return record
	}
	settle := func() shardLayoutsRecord {
		t.Helper()
		var record shardLayoutsRecord
		wait("规模阶段未在90秒内收敛", func() bool {
			record = read()
			members := make(map[cluster.NodeID]string, len(active))
			for _, id := range active {
				members[cluster.NodeID(id)] = peers[id]
				if !rigs[id].s.Ready() || !hasDataAccess(record.DataAccess, record, cluster.NodeID(id)) {
					return false
				}
			}
			for _, state := range record.States {
				if state.Target != nil || len(state.Abandoned) != 0 {
					return false
				}
				for _, replicas := range state.Current {
					if len(replicas) != 3 {
						t.Fatal("扩缩容改变RF", replicas)
					}
					for id := range replicas {
						if !slices.Contains(active, string(id)) {
							return false
						}
					}
				}
				// 同一有效成员的HRW目标必须已兑现，不能只等Ready而错过自动迁移。
				if _, err := state.PlanMembers(3, members); err != cluster.ErrPlacementUnchanged {
					return false
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			membership, err := leader().s.repl.ReadMetadataMembership(ctx)
			cancel()
			if err != nil || len(membership.Members) != len(active) {
				return false
			}
			for _, m := range membership.Members {
				if !slices.Contains(active, string(m.ID)) {
					return false
				}
				if m.NonVoting == slices.Contains(ids[:3], string(m.ID)) {
					t.Fatal("元数据投票角色改变", m.ID, m.NonVoting)
				}
			}
			return true
		})
		return record
	}
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/cluster/placement-policy", map[string]any{"mode": "members", "expectedPolicyGeneration": 0}); code != 202 {
		t.Fatal(code, string(body))
	}
	initial := settle()
	logLayout := func(label string, record shardLayoutsRecord) {
		t.Helper()
		raw, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s layout=%s", label, raw)
	}
	logLayout("initial", initial)
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for _, id := range ids {
			if record, err := rigs[id].s.readPlacementStatusRecord(); err == nil {
				logLayout("failure-"+id, record)
			}
		}
	})
	if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/policies/fleet-history", policyFullAccess); code != 204 {
		t.Fatal(code, string(body))
	}
	issue := func(id string) tls.Certificate {
		t.Helper()
		if code, body := leader().adminReq(t, "PUT", "/api/admin/v1/things/"+id, map[string]any{"policyName": "fleet-history"}); code != 200 && code != 201 && code != 204 {
			t.Fatal(code, string(body))
		}
		if err := rigs["a"].s.repl.Barrier(5 * time.Second); err != nil {
			t.Fatal(err)
		}
		code, body := rigs["a"].adminReq(t, "POST", "/api/admin/v1/certificates/issue", map[string]any{"thing": id, "policyName": "fleet-history"})
		if code != 201 {
			t.Fatal(code, string(body))
		}
		cert := issueResp(t, body)
		return tlsPairFromPEM(t, cert.CertificatePem, cert.PrivateKeyPem, cert.ChainPem)
	}
	type device struct {
		id    string
		shard uint64
		cert  tls.Certificate
		owed  []string
	}
	devices := make([]device, 16)
	for n, found := 0, 0; found < len(devices); n++ {
		id := fmt.Sprintf("fleet-history-%d", n)
		shard := cluster.ShardFor(16, 16, id)
		if devices[shard-16].id != "" {
			continue
		}
		devices[shard-16] = device{id: id, shard: shard, cert: issue(id)}
		found++
	}
	connect := func(r *testRig, d device, present bool) *mqttClient {
		t.Helper()
		c, err := r.dial(&d.cert)
		if err != nil {
			t.Fatal(err)
		}
		props := packet.Properties{SessionExpiry: 3600}
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte(d.id), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success || ack.SessionPresent != present {
			t.Fatal("持久会话恢复错误", d.id, ack)
		}
		return c
	}
	for _, d := range devices {
		c := connect(rigs["a"], d, false)
		if code := c.subscribe("fleet/" + d.id + "/#"); code.IsError() {
			t.Fatal(code)
		}
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
	}
	pubCert := issue("fleet-publisher")
	if err := rigs["b"].s.repl.Barrier(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	pub, err := rigs["b"].dial(&pubCert)
	if err != nil {
		t.Fatal(err)
	}
	if ack := pub.connect("fleet-publisher"); ack.Code != reason.Success {
		t.Fatal(ack)
	}
	// 发布前观察真实跨节点兴趣，不重试后续业务写入。
	interestDeadline := time.Now().Add(5 * time.Second)
	for {
		all := true
		for _, d := range devices {
			all = all && slices.Contains(rigs["b"].s.rt.Interest().MatchInto(nil, []byte("fleet/"+d.id+"/messages")), cluster.NodeID("a"))
		}
		if all {
			break
		}
		if time.Now().After(interestDeadline) {
			t.Fatal("跨节点离线订阅兴趣未收敛")
		}
		time.Sleep(20 * time.Millisecond)
	}
	things := make(map[uint64]string)
	for n := 0; len(things) < 4; n++ {
		id := fmt.Sprintf("fleet-shadow-%d", n)
		things[cluster.ShardFor(shadowShardBase, 4, id)] = id
	}
	history := []shardLayoutsRecord{initial}
	for stage := 0; stage < 4; stage++ {
		started := time.Now()
		if stage == 1 || stage == 2 {
			from := len(active)
			for i := from; i < from+3; i++ {
				id := ids[i]
				if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/members", map[string]any{"id": id, "addr": peers[id], "replicaId": i + 1, "nonVoting": true}); code != 200 {
					t.Fatal(code, string(body))
				}
				active = append(active, id)
			}
		} else if stage == 3 {
			// 只排空一台：再排两台是同样的步骤、更小的规模，而每台都要多付一次
			// 完整迁移。曾经活锁的正是九节点时的这第一台（CLU-318）。
			victim := active[len(active)-1]
			before := read()
			if code, body := leader().adminReq(t, "POST", "/api/admin/v1/cluster/placement-drains", map[string]any{"nodeId": victim, "expectedPolicyGeneration": placementPolicy(before).Generation}); code != 202 {
				t.Fatal(code, string(body))
			}
			active = active[:len(active)-1]
			retired := settle()
			logLayout("retired-"+victim, retired)
			if !read().ExcludedNodes[cluster.NodeID(victim)] || rigs[victim].s.Ready() {
				t.Fatal("排空未完成", victim)
			}
			rigs[victim].stop()
		}
		record := settle()
		settleElapsed := time.Since(started)
		for name, state := range record.States {
			previous := history[len(history)-1].States[name]
			changed := 0
			for shard, members := range state.Current {
				if !reflect.DeepEqual(previous.Current[shard], members) {
					changed++
				}
			}
			t.Logf("stage=%d group=%s changedShards=%d totalShards=%d", stage, name, changed, len(state.Current))
		}
		logLayout(fmt.Sprintf("stage-%d", stage), record)
		history = append(history, record)
		for i := range devices {
			d := &devices[i]
			payload := fmt.Sprintf("%s/stage-%d", d.id, stage)
			if code := pub.publish("fleet/"+d.id+"/messages", payload, packet.QoS1); code.IsError() {
				t.Fatal("阶段发布失败", code)
			}
			d.owed = append(d.owed, payload)
		}
		for _, thing := range things {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := rigs["b"].s.applyForwardedShadow(ctx, "", shadow.Command{Kind: shadow.CmdUpdate, Thing: thing, NowSec: int64(stage + 1), Patch: shadow.Object{"reported": shadow.Object{fmt.Sprintf("stage%d", stage): true}}})
			cancel()
			if err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("阶段%d nodes=%d settle=%s total=%s acknowledged=%d", stage, len(active), settleElapsed, time.Since(started), len(devices)*(stage+1))
	}
	pub.send(&packet.Disconnect{})
	pub.expectClosed(5 * time.Second)
	final := read()
	moved, newcomer := 0, 0
	for _, d := range devices {
		old := history[0].States["session"].Current[d.shard]
		for _, h := range history[1:] {
			if !reflect.DeepEqual(old, h.States["session"].Current[d.shard]) {
				moved++
				break
			}
		}
		target := "a"
		for _, id := range active[3:] {
			if final.States["session"].Current[d.shard][cluster.NodeID(id)].ID != 0 {
				target = id
				newcomer++
				break
			}
		}
		if target != "a" {
			// 本地历史核验防止远端转发掩盖新副本根本没有迁入数据。
			deadline := time.Now().Add(5 * time.Second)
			for {
				ctx, cancel := context.WithDeadline(context.Background(), deadline)
				st, found, err := rigs[target].s.sessionLocal.Load(ctx, d.id)
				cancel()
				var got []string
				if found && st != nil {
					for _, q := range st.Queued {
						got = append(got, string(q.Payload))
					}
				}
				if err == nil && found && reflect.DeepEqual(got, d.owed) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("新副本历史不完整", d.id, target, got, d.owed, err)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
		c := connect(rigs[target], d, true)
		seen := make(map[string]bool)
		var received []string
		deadline := time.Now().Add(5 * time.Second)
		for len(seen) < len(d.owed) {
			if time.Now().After(deadline) {
				t.Fatal("离线补发超过5秒", d.id, seen)
			}
			p := c.expect(packet.PUBLISH).(*packet.Publish)
			if time.Now().After(deadline) {
				t.Fatal("离线补发完成时超过5秒", d.id)
			}
			payload := string(p.Payload)
			if string(p.Topic) != "fleet/"+d.id+"/messages" || p.QoS != packet.QoS1 || !slices.Contains(d.owed, payload) {
				t.Fatal("未知消息", d.id, payload)
			}
			seen[payload] = true
			received = append(received, payload)
			c.send(&packet.Ack{Kind: packet.PUBACK, PacketID: p.PacketID})
		}
		if err := checkFleetHistory(d.owed, received); err != nil {
			t.Fatal(d.id, err)
		}
		c.send(&packet.Disconnect{})
		c.expectClosed(5 * time.Second)
	}
	if moved == 0 || newcomer == 0 {
		t.Fatal("未验证实际迁入non-voter", moved, newcomer)
	}
	for _, thing := range things {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		doc, found, err := rigs["f"].s.localShadowGet(ctx, thing, "")
		cancel()
		if err != nil || !found || doc.Version != 4 {
			t.Fatal("影子历史丢失", thing, doc, found, err)
		}
		for stage := 0; stage < 4; stage++ {
			if doc.Reported[fmt.Sprintf("stage%d", stage)] != true {
				t.Fatal("缺少影子阶段", thing, stage)
			}
		}
	}
	t.Logf("3→6→9→8: moved=%d newcomer=%d acknowledged=%d", moved, newcomer, len(devices)*4)
}

// 只允许MQTT QoS1的重复；未知载荷或缺失已确认的载荷不能被计数掩盖。
func checkFleetHistory(owed, received []string) error {
	if len(owed) == 0 {
		return fmt.Errorf("没有已确认消息，无法验证历史")
	}
	expected := make(map[string]bool, len(owed))
	for _, payload := range owed {
		if expected[payload] {
			return fmt.Errorf("账本重复: %s", payload)
		}
		expected[payload] = true
	}
	seen := make(map[string]bool, len(owed))
	for _, payload := range received {
		if !expected[payload] {
			return fmt.Errorf("未知载荷: %s", payload)
		}
		seen[payload] = true
	}
	for _, payload := range owed {
		if !seen[payload] {
			return fmt.Errorf("缺少已确认载荷: %s", payload)
		}
	}
	return nil
}

func TestFleetHistoryOracleRejectsLostFacts(t *testing.T) {
	for _, tc := range []struct {
		name           string
		owed, received []string
		valid          bool
	}{
		{"完整", []string{"before", "after"}, []string{"before", "after"}, true},
		{"QoS1重复", []string{"before", "after"}, []string{"before", "before", "after"}, true},
		{"用重复掩盖缺失", []string{"before", "after"}, []string{"before", "before"}, false},
		{"未知载荷替换历史", []string{"before", "after"}, []string{"alien", "after"}, false},
		{"完全缺失", []string{"before"}, nil, false},
		{"空账本", nil, nil, false},
		{"账本本身重复", []string{"before", "before"}, []string{"before"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkFleetHistory(tc.owed, tc.received); (err == nil) != tc.valid {
				t.Fatalf("valid=%v err=%v", tc.valid, err)
			}
		})
	}
}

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
