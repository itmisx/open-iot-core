package server

import (
	"bytes"
	"encoding/json"
	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/metrics"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPlacementStatusAndMetrics(t *testing.T) {
	r := newTestRig(t, func(c *config.Config) { clusterConfig(t, c, "n1"); c.Cluster.Replication.SessionShards = 1 })
	r.start()
	a := &adminServer{s: r.s}
	response := httptest.NewRecorder()
	a.handlePlacementStatus(response, httptest.NewRequest("GET", "/", nil))
	if response.Code != 200 {
		t.Fatal(response.Body.String())
	}
	var body struct {
		Groups map[string]placementGroupStatus `json:"groups"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	st := body.Groups["session"]
	if st.Phase != "settled" || st.Generation != 1 || len(st.Shards) != 1 {
		t.Fatal(st)
	}
	shard := st.Shards[0]
	if shard.DesiredReplica == 0 || shard.RunningReplica != shard.DesiredReplica || shard.ServingReplica != shard.DesiredReplica {
		t.Fatal(shard)
	}
	var buf bytes.Buffer
	e := metrics.NewEncoder(&buf)
	a.collectPlacement(e, metrics.Label{Name: "node", Value: "n1"})
	if err := e.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`openiot_placement_shards_desired{node="n1",group="session"} 1`,
		`openiot_placement_shards_running{node="n1",group="session"} 1`,
		`openiot_placement_shard_pending{node="n1",group="session",shard="16"} 0`,
	} {
		if !strings.Contains(buf.String(), want) {
			t.Fatal("缺少指标", want, buf.String())
		}
	}
}
