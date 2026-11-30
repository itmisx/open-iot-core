package server

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
)

// AWS regions and accounts work with default local configuration through both
// real mTLS and the policy debugger; partition isolation remains enforced.
func TestPolicyNamespace(t *testing.T) {
	for _, tc := range []struct {
		name, partition, region, account string
		allow                            bool
	}{
		{"exact", "aws", "ap-southeast-1", "123456789012", true},
		{"wildcard", "aws", "*", "*", true},
		{"other-region", "aws", "us-east-1", "123456789012", true},
		{"other-account", "aws", "ap-southeast-1", "999999999999", true},
		{"wrong-partition", "aws-cn", "ap-southeast-1", "123456789012", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAdminRig(t, nil)
			prefix := "arn:" + tc.partition + ":iot:" + tc.region + ":" + tc.account + ":"
			doc := strings.ReplaceAll(devicePolicy, "arn:aws:iot:*:*:", prefix)
			reg := NewRegistry(r.dd.Root())
			if err := os.WriteFile(filepath.Join(reg.PoliciesDir(), "device.json"), []byte(doc), 0o600); err != nil {
				t.Fatal(err)
			}
			cert := r.issue("namespace-device")
			r.start()
			c, err := r.dial(&cert)
			if err != nil {
				t.Fatal(err)
			}
			defer c.nc.Close()
			if ack := c.connect("namespace-device"); (ack.Code == reason.Success) != tc.allow {
				t.Fatalf("CONNECT = %v, allow = %v", ack.Code, tc.allow)
			}
			for action, resource := range map[string]string{
				"iot:Connect": "namespace-device", "iot:Publish": "things/namespace-device/data",
				"iot:Receive": "things/namespace-device/data", "iot:Subscribe": "things/namespace-device/#",
			} {
				code, body := r.adminReq(t, "POST", adminAPIPrefix+"/authz/simulate", map[string]any{"thing": "namespace-device", "action": action, "resource": resource})
				if code != http.StatusOK {
					t.Fatalf("simulate = %d: %s", code, body)
				}
				var out simulateResponse
				if err := json.Unmarshal(body, &out); err != nil {
					t.Fatal(err)
				}
				if out.Allowed != tc.allow {
					t.Fatalf("%s: %s", action, body)
				}
				if !tc.allow {
					advice := strings.Join(out.Advice, " ")
					if !strings.Contains(advice, "arn:aws:iot:*:*:") || !strings.Contains(advice, "不参与") {
						t.Fatalf("missing namespace diagnosis: %s", body)
					}
				}
			}
		})
	}
}
