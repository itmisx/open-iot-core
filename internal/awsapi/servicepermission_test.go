package awsapi

import (
	"github.com/itmisx/open-iot-core/internal/shadow"
	"github.com/itmisx/open-iot-core/internal/sigv4"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

func TestShadowServiceUnavailableException(t *testing.T) {
	kind, message := shadowException(&shadow.Error{Code: http.StatusServiceUnavailable, Message: "许可失效"})
	if kind != "ServiceUnavailableException" || message != "许可失效" {
		t.Fatal(kind, message)
	}
}

func TestDataPermissionRejectsAllDataRoutes(t *testing.T) {
	var allowed atomic.Bool
	_, srv := newHarnessFull(t, nil, func(h *Handler) { h.ServiceAllowed = allowed.Load })
	for _, route := range []struct{ method, path string }{
		{"POST", "/api/aws/topics/test"},
		{"GET", "/api/aws/things/device/shadow"},
		{"POST", "/api/aws/things/device/shadow"},
		{"DELETE", "/api/aws/things/device/shadow"},
		{"GET", "/api/aws/api/things/shadow/ListNamedShadowsForThing/device"},
		{"GET", "/api/aws/retainedMessage/topic"},
		{"GET", "/api/aws/retainedMessage"},
	} {
		resp, raw := doData(t, srv, route.method, route.path, "")
		if resp.StatusCode != 503 || awsType(t, raw) != "ServiceUnavailableException" {
			t.Fatal(route, resp.StatusCode, string(raw))
		}
	}
	resp, raw := doSvc(t, srv, "GET", "/api/aws/things", "", sigv4.ServiceIoT)
	if resp.StatusCode != 200 {
		t.Fatal("控制面被误停", resp.StatusCode, string(raw))
	}
	allowed.Store(true)
	resp, raw = doData(t, srv, "GET", "/api/aws/retainedMessage", "")
	if resp.StatusCode != 503 || !strings.Contains(string(raw), "保留消息未启用") {
		t.Fatal("恢复许可后未进入路由", resp.StatusCode, string(raw))
	}
}
