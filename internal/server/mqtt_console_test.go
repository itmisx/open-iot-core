package server

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/mqtt/packet"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// TestConsoleMQTTRoundTrip 验证管理面测试客户端能订阅、发布，并收到设备的发布。
//
// 去掉进程内订阅之后，WebSocket 仍能升级，但消息不会回来。
// 审计里出现负载，说明把设备数据写进了审计文件。
func TestConsoleMQTTRoundTrip(t *testing.T) {
	r := newAdminRig(t, nil)
	cert := r.issue("dev-m")
	r.start()

	ws := dialConsoleMQTT(t, r.s.AdminAddr(), testAdminToken)
	defer ws.Close()
	ready := ws.readJSON(t)
	if ready["op"] != "ready" {
		t.Fatalf("首帧 = %v", ready)
	}

	ws.sendJSON(t, map[string]any{"op": "subscribe", "filter": "things/dev-m/#", "qos": 1})
	ack := ws.readJSON(t)
	if ack["op"] != "suback" {
		t.Fatalf("订阅应答 = %v", ack)
	}

	secret := "-----BEGIN PRIVATE KEY-----\nnot-a-real-key"
	ws.sendJSON(t, map[string]any{
		"op": "publish", "topic": "things/dev-m/temp", "qos": 2,
		"payload":        base64.StdEncoding.EncodeToString([]byte(secret)),
		"contentType":    "application/json",
		"userProperties": [][2]string{{"src", "console"}},
	})
	var got, echo map[string]any
	seenPub, seenEcho := false, false
	for i := 0; i < 6 && !(seenPub && seenEcho); i++ {
		got = ws.readJSON(t)
		switch got["op"] {
		case "published":
			seenPub = true
		case "message":
			seenEcho = true
			echo = got
		default:
			t.Fatalf("意外的帧: %v", got)
		}
	}
	if !seenEcho {
		t.Fatalf("没有收到自己发布的消息: %v", got)
	}
	raw, err := base64.StdEncoding.DecodeString(echo["payload"].(string))
	if err != nil || string(raw) != secret {
		t.Fatalf("负载 = %q %v", raw, err)
	}
	if echo["contentType"] != "application/json" {
		t.Fatalf("contentType = %v", echo["contentType"])
	}
	if echo["qos"].(float64) != 1 {
		t.Fatalf("出站 QoS 应按订阅降到 1，得到 %v", echo["qos"])
	}

	dev, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	defer dev.nc.Close()
	if ack := dev.connect("dev-m"); ack.Code != reason.Success {
		t.Fatalf("设备连接 = %s", ack.Code)
	}
	if code := dev.publish("things/dev-m/from-device", "from-device", packet.QoS0); code != reason.Success {
		t.Fatalf("设备发布 = %s", code)
	}
	msg := ws.readJSON(t)
	if msg["op"] != "message" || msg["topic"] != "things/dev-m/from-device" {
		t.Fatalf("没有收到设备的发布: %v", msg)
	}

	body := waitAudit(t, r.dd.Path(auditLogName), `"action":"ConsolePublish"`)
	if strings.Contains(body, "PRIVATE KEY") || strings.Contains(body, secret) {
		t.Fatalf("审计带上了负载: %s", body)
	}
	if !strings.Contains(body, "things/dev-m/temp") {
		t.Fatalf("审计没有主题: %s", body)
	}
}

func TestConsoleMQTTRejectsMissingToken(t *testing.T) {
	r := newAdminRig(t, nil)
	r.start()
	conn, err := net.Dial("tcp", r.s.AdminAddr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	key := base64.StdEncoding.EncodeToString([]byte("0123456789abcdef"))
	_, err = io.WriteString(conn, "GET "+adminAPIPrefix+"/mqtt HTTP/1.1\r\n"+
		"Host: "+r.s.AdminAddr()+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: "+key+"\r\nSec-WebSocket-Version: 13\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(testPatience))
	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(line, "401") {
		t.Fatalf("无令牌应是 401，得到 %s", line)
	}
}

type consoleDial struct {
	c net.Conn
	r *bufio.Reader
}

func dialConsoleMQTT(t *testing.T, addr, token string) *consoleDial {
	t.Helper()
	return dialAdminWS(t, addr, adminAPIPrefix+"/mqtt", token)
}

func dialAdminWS(t *testing.T, addr, path, token string) *consoleDial {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var keyBuf [16]byte
	if _, err := rand.Read(keyBuf[:]); err != nil {
		t.Fatal(err)
	}
	key := base64.StdEncoding.EncodeToString(keyBuf[:])
	_, err = io.WriteString(conn, "GET "+path+"?token="+token+" HTTP/1.1\r\n"+
		"Host: "+addr+"\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: "+key+"\r\nSec-WebSocket-Version: 13\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	status, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("升级状态 = %s", status)
	}
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line == "\r\n" {
			break
		}
	}
	return &consoleDial{c: conn, r: br}
}

func (d *consoleDial) Close() { _ = d.c.Close() }

func (d *consoleDial) sendJSON(t *testing.T, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	_ = d.c.SetWriteDeadline(time.Now().Add(testPatience))
	if _, err := d.c.Write(maskClientFrame(0x1, raw)); err != nil {
		t.Fatal(err)
	}
}

func (d *consoleDial) readJSON(t *testing.T) map[string]any {
	t.Helper()
	_ = d.c.SetReadDeadline(time.Now().Add(testPatience))
	payload := readServerFrame(t, d.r)
	var m map[string]any
	if err := json.Unmarshal(payload, &m); err != nil {
		t.Fatalf("无法解析 %q: %v", payload, err)
	}
	return m
}

func maskClientFrame(op byte, payload []byte) []byte {
	var mask [4]byte
	_, _ = rand.Read(mask[:])
	hdr := []byte{0x80 | op}
	n := len(payload)
	switch {
	case n < 126:
		hdr = append(hdr, 0x80|byte(n))
	default:
		hdr = append(hdr, 0x80|126, byte(n>>8), byte(n))
	}
	hdr = append(hdr, mask[:]...)
	out := append([]byte(nil), hdr...)
	for i, b := range payload {
		out = append(out, b^mask[i%4])
	}
	return out
}

func readServerFrame(t *testing.T, r *bufio.Reader) []byte {
	t.Helper()
	var hdr [2]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		t.Fatal(err)
	}
	if hdr[1]&0x80 != 0 {
		t.Fatal("服务端帧不应掩码")
	}
	n := int(hdr[1] & 0x7f)
	if n == 126 {
		var ext [2]byte
		if _, err := io.ReadFull(r, ext[:]); err != nil {
			t.Fatal(err)
		}
		n = int(binary.BigEndian.Uint16(ext[:]))
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

// 控制台 WebSocket 的帧解析。
//
// 这条路径的输入来自浏览器，所以它是不可信输入。每一条拒绝都对应 RFC 6455
// 的一句硬要求；一条都不验的后果是一个畸形帧让服务端读出错长度，而那之后
// 读到的全是错位的字节——而现象只是「控制台的测试客户端偶尔不响应」。

func newConsoleFrameReader(raw []byte) *consoleWS {
	br := bufio.NewReader(bytes.NewReader(raw))
	return &consoleWS{rw: bufio.NewReadWriter(br, bufio.NewWriter(&bytes.Buffer{}))}
}

// consoleClientFrame 按浏览器方向组一帧：置 FIN、带掩码。
func consoleClientFrame(op byte, payload []byte) []byte {
	out := []byte{0x80 | op}
	mask := []byte{0x11, 0x22, 0x33, 0x44}
	switch n := len(payload); {
	case n < 126:
		out = append(out, byte(n)|0x80)
	case n <= 65535:
		out = append(out, 126|0x80, 0, 0)
		binary.BigEndian.PutUint16(out[len(out)-2:], uint16(n))
	default:
		out = append(out, 127|0x80)
		var l [8]byte
		binary.BigEndian.PutUint64(l[:], uint64(n))
		out = append(out, l[:]...)
	}
	out = append(out, mask...)
	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ mask[i%4]
	}
	return append(out, masked...)
}

func TestConsoleReadFrameAcceptsWellFormed(t *testing.T) {
	for _, n := range []int{0, 7, 125, 126, 2000, 65536} {
		payload := bytes.Repeat([]byte{0x5a}, n)
		op, got, err := newConsoleFrameReader(consoleClientFrame(0x1, payload)).readFrame()
		if err != nil {
			t.Fatalf("长度 %d: %v", n, err)
		}
		if op != 0x1 || !bytes.Equal(got, payload) {
			t.Fatalf("长度 %d 解出 op=%#x %d 字节", n, op, len(got))
		}
	}
}

func TestConsoleReadFrameRejectsMalformed(t *testing.T) {
	long := func(u uint64) []byte {
		out := []byte{0x81, 127 | 0x80}
		var l [8]byte
		binary.BigEndian.PutUint64(l[:], u)
		return append(append(out, l[:]...), 1, 2, 3, 4)
	}
	cases := []struct {
		name string
		raw  []byte
	}{
		// 分片帧不支持：控制台的命令都是单帧 JSON，接受分片等于要维护一个
		// 重组缓冲，而那是一条没人用的攻击面。
		{"未置 FIN", []byte{0x01, 0x80, 1, 2, 3, 4}},
		{"RSV 位非零", []byte{0x81 | 0x40, 0x80, 1, 2, 3, 4}},
		{"客户端帧未掩码", []byte{0x81, 0x01, 0x00}},
		{"64 位长度超过上限", long(maxConsoleFrame + 1)},
		{"16 位长度超过上限", func() []byte {
			out := []byte{0x81, 126 | 0x80, 0, 0}
			binary.BigEndian.PutUint16(out[2:4], uint16(65535))
			return append(out, 1, 2, 3, 4)
		}()},
		{"头部被截断", []byte{0x81}},
		{"扩展长度被截断", []byte{0x81, 126 | 0x80, 0x01}},
		{"掩码键被截断", []byte{0x81, 0x85, 1, 2}},
		{"负载被截断", []byte{0x81, 0x85, 1, 2, 3, 4, 0x00}},
	}
	for _, c := range cases {
		if _, _, err := newConsoleFrameReader(c.raw).readFrame(); err == nil {
			t.Fatalf("%s：必须被拒绝", c.name)
		}
	}
}
