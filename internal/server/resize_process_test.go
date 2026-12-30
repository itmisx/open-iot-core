package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/metrics"
	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/node"
)

type resizeProcessInput struct {
	Config   config.Config
	Manifest node.Manifest
}
type resizeProcessCommand struct{ Op, Addr string }
type resizeProcessStatus struct {
	DataAssembled  bool
	Error          string
	ServiceAllowed bool
	Ready          bool
	MQTT           []string
	Layout         shardLayoutsRecord
	Queued         int
	Placement      map[string]placementGroupStatus
	Metrics        string
}

// 子进程只在测试环境变量存在时运行。控制命令走私有 stdin，未增加产品接口。
func TestResizeProcessHelper(t *testing.T) {
	path := os.Getenv("OPENIOT_RESIZE_PROCESS_INPUT")
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var input resizeProcessInput
	if err = json.Unmarshal(raw, &input); err != nil {
		t.Fatal(err)
	}
	dd, err := node.Open(input.Config.Node.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	s, err := New(Options{Config: input.Config, DataDir: dd, Manifest: input.Manifest, Logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var preparedBefore, preparedAfter []byte
	for {
		var command resizeProcessCommand
		if err = dec.Decode(&command); err != nil {
			cancel()
			<-done
			return
		}
		err = nil
		status := resizeProcessStatus{}
		switch command.Op {
		case "status":
		case "admit":
			err = s.AddClusterNonVotingMember("b", command.Addr, 2)
		case "intent-crash", "intent":
			err = s.requestPlacement(ctx, []cluster.NodeID{"a", "b"})
		case "prepare-intent":
			preparedBefore, preparedAfter, err = prepareResizeProcessIntent(ctx, s)
		case "commit-intent":
			if len(preparedBefore) == 0 || len(preparedAfter) == 0 {
				err = fmt.Errorf("缺少已准备意图")
			} else {
				err = s.commitPlacementIntent(ctx, preparedBefore, preparedAfter)
				preparedBefore, preparedAfter = nil, nil
			}
		case "stop-shadow":
			g := s.shadowShards.Load()
			if g == nil {
				err = fmt.Errorf("影子分片尚未装配")
			} else {
				err = g.Close()
			}
		case "restore-shadow":
			replicas := map[cluster.NodeID]uint64{}
			for id, replica := range s.cfg.Cluster.Replication.Replicas {
				replicas[cluster.NodeID(id)] = replica
			}
			err = s.startShadowShards(replicas)
		default:
			err = fmt.Errorf("未知测试命令 %s", command.Op)
		}
		if err != nil {
			status.Error = err.Error()
		}
		status.Ready, status.MQTT = s.Ready(), s.MQTTAddrs()
		status.ServiceAllowed = s.deviceServiceAllowed()
		// Prepare的registry就绪发布发生在数据组装配之后，包含无shadow的配置。
		status.DataAssembled = !slices.Contains(s.ready.NotReady(), compRegistry)
		if s.shadowShards.Load() != nil {
			status.Placement, _ = s.placementStatus()
			var buffer bytes.Buffer
			encoder := metrics.NewEncoder(&buffer)
			(&adminServer{s: s}).collectPlacement(encoder, metrics.Label{Name: "node", Value: s.mf.NodeID})
			if err := encoder.Flush(); err != nil {
				t.Fatal(err)
			}
			status.Metrics = buffer.String()
		}
		if raw, readErr := s.kv.Get(shardLayoutKey); readErr == nil {
			_ = json.Unmarshal(raw, &status.Layout)
		}
		if command.Op == "status" && s.Ready() {
			if st, ok, readErr := s.Sessions().Load(ctx, "crash-device"); readErr == nil && ok {
				status.Queued = len(st.Queued)
			}
		}
		if err = enc.Encode(status); err != nil {
			t.Fatal(err)
		}
		if command.Op == "intent-crash" && status.Error == "" {
			// 故意绕过 cancel、Close 和任何正常退出清理，Unix 上为 SIGKILL。
			process, _ := os.FindProcess(os.Getpid())
			if err = process.Kill(); err != nil {
				t.Fatal(err)
			}
			select {}
		}
	}
}

type resizeProcess struct {
	cmd    *exec.Cmd
	input  io.WriteCloser
	output *json.Decoder
	exited chan struct{}
	err    error
}

func startResizeProcess(t *testing.T, r *testRig) *resizeProcess {
	t.Helper()
	raw, err := json.Marshal(resizeProcessInput{r.cfg, r.mf})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "input.json")
	if err = os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, "-test.run=^TestResizeProcessHelper$", "-test.timeout=3m")
	cmd.Env = append(os.Environ(), "OPENIOT_RESIZE_PROCESS_INPUT="+path)
	logFile, err := os.Create(filepath.Join(t.TempDir(), "process.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = logFile
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	p := &resizeProcess{cmd: cmd, input: in, output: json.NewDecoder(out), exited: make(chan struct{})}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = cmd.Wait(); close(p.exited) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-p.exited
		_ = in.Close()
		_ = logFile.Close()
		if t.Failed() {
			raw, err := os.ReadFile(logFile.Name())
			if err != nil {
				t.Log("读取子进程日志失败", err)
			} else {
				t.Logf("节点%s子进程日志:\n%s", r.mf.NodeID, raw)
			}
		}
	})
	return p
}

func (p *resizeProcess) request(t *testing.T, command resizeProcessCommand) resizeProcessStatus {
	t.Helper()
	if err := json.NewEncoder(p.input).Encode(command); err != nil {
		t.Fatal(err)
	}
	type response struct {
		status resizeProcessStatus
		err    error
	}
	result := make(chan response, 1)
	go func() { var value response; value.err = p.output.Decode(&value.status); result <- value }()
	select {
	case value := <-result:
		if value.err != nil {
			t.Fatal(value.err)
		}
		return value.status
	case <-time.After(30 * time.Second):
		t.Fatal("子进程控制请求超时")
	}
	return resizeProcessStatus{}
}

func TestResizeIntentSurvivesProcessKill(t *testing.T) {
	testResizeProcessRecovery(t, true)
}

func TestResizePartialShardFailureRecovers(t *testing.T) {
	testResizeProcessRecovery(t, false)
}

func testResizeProcessRecovery(t *testing.T, crash bool) {
	pki := mintResizePKI(t, []string{"a", "b"})
	seed := freeAddr(t)
	makeRig := func(id string, replica uint64) *testRig {
		return newTestRig(t, func(c *config.Config) {
			c.Node.ID, c.Node.Mode = id, config.ModeBootstrap
			addr := seed
			if id == "b" {
				c.Node.Mode = config.ModeJoin
				c.Node.Seeds = []string{seed}
				addr = freeAddr(t)
			}
			c.Cluster.Voters = 1
			c.Cluster.Replication = config.ReplicationConfig{Addr: addr, Peers: map[string]string{id: addr}, Replicas: map[string]uint64{id: replica}, CertFile: pki[id][0], KeyFile: pki[id][1], CAFile: pki[id][2], SessionShards: 1, MetadataNonVoting: id == "b"}
			if !crash {
				c.Cluster.Replication.ShadowShards = 1
			}
			if id == "a" {
				c.Cluster.Replication.MetadataVoterLimit = 1
			}
		})
	}
	a, b := makeRig("a", 1), makeRig("b", 2)
	if err := os.WriteFile(filepath.Join(NewRegistry(a.dd.Root()).PoliciesDir(), "device.json"), []byte(policyFullAccess), 0600); err != nil {
		t.Fatal(err)
	}
	cert, pubCert := a.issue("crash-device"), a.issue("crash-publisher")
	b.cfg.Listeners.MQTTTLS.ClientCAFile = resolvePKIPaths(a.dd, &a.cfg).caCert
	pa := startResizeProcess(t, a)
	wait := func(p *resizeProcess, predicate func(resizeProcessStatus) bool) resizeProcessStatus {
		t.Helper()
		until := time.Now().Add(60 * time.Second)
		for {
			status := p.request(t, resizeProcessCommand{Op: "status"})
			if predicate(status) {
				return status
			}
			if time.Now().After(until) {
				t.Fatalf("子进程未收敛: %+v", status)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	ready := wait(pa, func(s resizeProcessStatus) bool { return s.Ready && len(s.MQTT) > 0 })
	dial := func(r *testRig, addr string, cert *tls.Certificate) *mqttClient {
		t.Helper()
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, &tls.Config{RootCAs: r.trustPool(), ServerName: "localhost", Certificates: []tls.Certificate{*cert}, MinVersion: tls.VersionTLS12})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return &mqttClient{t: t, nc: conn}
	}
	connect := func(c *mqttClient) *packet.Connack {
		t.Helper()
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		c.send(&packet.Connect{Version: packet.V5, ClientID: []byte("crash-device"), Props: props})
		ack := c.expect(packet.CONNACK).(*packet.Connack)
		if ack.Code != reason.Success {
			t.Fatalf("持久连接拒绝: %+v", ack)
		}
		return ack
	}
	subscriber := dial(a, ready.MQTT[0], &cert)
	connect(subscriber)
	if code := subscriber.subscribe("crash/messages"); code.IsError() {
		t.Fatal(code)
	}
	subscriber.send(&packet.Disconnect{})
	subscriber.expectClosed(5 * time.Second)
	publisher := dial(a, ready.MQTT[0], &pubCert)
	if ack := publisher.connect("crash-publisher"); ack.Code != reason.Success {
		t.Fatal(ack.Code)
	}
	if code := publisher.publish("crash/messages", "before-kill", packet.QoS1); code.IsError() {
		t.Fatal(code)
	}
	wait(pa, func(s resizeProcessStatus) bool { return s.Queued == 1 })
	pb := startResizeProcess(t, b)
	if status := pa.request(t, resizeProcessCommand{Op: "admit", Addr: b.cfg.Cluster.Replication.Addr}); status.Error != "" {
		t.Fatal(status.Error)
	}
	wait(pb, func(s resizeProcessStatus) bool { return s.DataAssembled })
	op := "intent-crash"
	if !crash {
		wait(pb, func(s resizeProcessStatus) bool { return len(s.Placement["shadow"].Shards) == 1 })
		// 所有参与者先完成能力与守卫准备，再让目标组故障；验证的是
		// 已提交意图的恢复，而不是把提前拒绝误当成提交成功。
		if status := pa.request(t, resizeProcessCommand{Op: "prepare-intent"}); status.Error != "" {
			t.Fatal(status.Error)
		}
		if status := pb.request(t, resizeProcessCommand{Op: "stop-shadow"}); status.Error != "" {
			t.Fatal(status.Error)
		}
		op = "commit-intent"
	}
	status := pa.request(t, resizeProcessCommand{Op: op})
	state := status.Layout.States["session"]
	if status.Error != "" || state.Generation != 2 || state.Target == nil {
		t.Fatalf("故障未落在已提交意图窗口: %+v", status)
	}
	if crash {
		select {
		case <-pa.exited:
			if pa.err == nil {
				t.Fatal("协调进程没有被强制终止")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("协调进程未退出")
		}
		pa = startResizeProcess(t, a)
	} else {
		// 会话分片必须能单独完成；故障影子分片不能使其饥饿，也不能提前接设备。
		wait(pa, func(s resizeProcessStatus) bool {
			session, shadow := s.Layout.States["session"], s.Layout.States["shadow"]
			hasFailure := false
			for _, observation := range s.Placement["shadow"].Observations {
				for _, step := range observation.Progress {
					hasFailure = hasFailure || step.Error != ""
				}
			}
			return session.Generation == 2 && session.Target == nil && shadow.Target != nil && hasFailure
		})
		for i := 0; i < 3; i++ {
			partial := pb.request(t, resizeProcessCommand{Op: "status"})
			shards := partial.Placement["shadow"].Shards
			if partial.Ready || len(partial.MQTT) != 0 || len(shards) != 1 || shards[0].DesiredReplica == 0 || shards[0].RunningReplica != 0 || shards[0].ServingReplica != 0 {
				t.Fatalf("部分迁移失败时就绪或进度错误: %+v", partial)
			}
			if !strings.Contains(partial.Metrics, `openiot_placement_shard_pending{node="b",group="shadow",shard="2"} 1`) ||
				!strings.Contains(partial.Metrics, `openiot_placement_shard_pending{node="b",group="session",shard="16"} 0`) {
				t.Fatalf("指标未区分失败和已收敛分片: %s", partial.Metrics)
			}
			time.Sleep(time.Second)
		}
		if restored := pb.request(t, resizeProcessCommand{Op: "restore-shadow"}); restored.Error != "" {
			t.Fatal(restored.Error)
		}
	}
	wait(pa, func(s resizeProcessStatus) bool {
		state := s.Layout.States["session"]
		shadow := s.Layout.States["shadow"]
		return state.Generation == 2 && state.Target == nil && (crash || (shadow.Generation == 2 && shadow.Target == nil))
	})
	ready = wait(pb, func(s resizeProcessStatus) bool { return s.Ready && len(s.MQTT) > 0 })
	if !crash && !strings.Contains(ready.Metrics, `openiot_placement_shard_pending{node="b",group="shadow",shard="2"} 0`) {
		t.Fatalf("故障恢复后 pending 未清零: %s", ready.Metrics)
	}
	if !crash && len(ready.Placement["shadow"].Observations) != 0 {
		t.Fatal("完成后仍展示旧故障观测", ready.Placement["shadow"].Observations)
	}
	// SIGKILL后的池中旧连接可能使首次Claim得到模糊结果，服务端必须
	// 拒绝而不能重放写。客户端只在明确拒绝CONNACK后退避建新连接；
	// 不重发业务消息，且整个连接恢复仍限于5秒。
	var resumed *mqttClient
	reconnectDeadline := time.Now().Add(5 * time.Second)
	for {
		resumed = dial(b, ready.MQTT[0], &cert)
		var props packet.Properties
		props.SessionExpiry = 3600
		props.Set(packet.PropSessionExpiry)
		resumed.send(&packet.Connect{Version: packet.V5, ClientID: []byte("crash-device"), Props: props})
		ack := resumed.expect(packet.CONNACK).(*packet.Connack)
		if time.Now().After(reconnectDeadline) {
			t.Fatal("恢复连接超过5秒", ack)
		}
		if ack.Code == reason.Success {
			if !ack.SessionPresent {
				t.Fatal("强制终止恢复后持久会话丢失")
			}
			break
		}
		_ = resumed.nc.Close()
		if ack.Code != reason.ServerUnavailable {
			t.Fatal("恢复连接被非暂时原因拒绝", ack)
		}
		if time.Until(reconnectDeadline) <= 1100*time.Millisecond {
			t.Fatal("恢复连接期限内无法再次退避", ack)
		}
		time.Sleep(1100 * time.Millisecond)
	}
	message := resumed.expect(packet.PUBLISH).(*packet.Publish)
	if string(message.Topic) != "crash/messages" || string(message.Payload) != "before-kill" || message.QoS != packet.QoS1 {
		t.Fatalf("强制终止恢复后离线消息错误: %+v", message)
	}
	resumed.send(&packet.Ack{Kind: packet.PUBACK, PacketID: message.PacketID})
	if code := resumed.publish("crash/messages", "after-kill", packet.QoS0); code.IsError() {
		t.Fatal(code)
	}
	message = resumed.expect(packet.PUBLISH).(*packet.Publish)
	if string(message.Payload) != "after-kill" {
		t.Fatalf("恢复后订阅无法继续接收消息: %+v", message)
	}
}

// 仅私有测试子进程将生产准备与CAS分开，精确在二者之间关闭目标数据组。
// 不提供产品接口、不伪造协商报告，也不重试结果不确定的提交。
func prepareResizeProcessIntent(ctx context.Context, s *Server) ([]byte, []byte, error) {
	raw, record, err := s.readPlacementRecord(ctx)
	if err != nil {
		return nil, nil, err
	}
	members, err := s.repl.ReadMembers(ctx)
	if err != nil {
		return nil, nil, err
	}
	desired := map[cluster.NodeID]string{}
	for _, member := range members {
		if member.ID == "a" || member.ID == "b" {
			desired[member.ID] = member.Addr
		}
	}
	if len(desired) != 2 {
		return nil, nil, cluster.ErrNotMember
	}
	if _, err := planDataAccessPlacement(raw, desired); err != nil {
		return nil, nil, err
	}
	prepared, err := s.confirmPolicyCapabilities(ctx, raw, record, dataAccessCapability)
	if err != nil {
		return nil, nil, err
	}
	after, err := planDataAccessPlacement(prepared, desired)
	return prepared, after, err
}

// 外部验收脚本提供固定基线的完整旧服务测试二进制；普通门禁不依赖 git 历史。
func assertBaselineDowngradeRejected(t *testing.T, r *testRig) {
	t.Helper()
	binary := os.Getenv("OPENIOT_DOWNGRADE_BINARY")
	if binary == "" {
		return
	}
	raw, err := json.Marshal(resizeProcessInput{r.cfg, r.mf})
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(t.TempDir(), "input.json")
	if err := os.WriteFile(input, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestDowngradeOracle$", "-test.timeout=25s", "-test.v")
	cmd.Env = append(os.Environ(), "OPENIOT_DOWNGRADE_INPUT="+input)
	output, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(output), "BASELINE_REJECTED_DYNAMIC_LAYOUT_BEFORE_MQTT") {
		t.Fatalf("旧二进制回滚未按守卫拒绝: %v\n%s", err, output)
	}
	t.Log("旧二进制在启动设备监听前因动态布局守卫拒绝；继续验证新版本原盘恢复")
}
