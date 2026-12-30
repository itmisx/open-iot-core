package server

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/metrics"
)

type placementGroupStatus struct {
	Observations []placementObservation                                 `json:"observations,omitempty"`
	Agreement    *cluster.PlacementAgreement                            `json:"agreement,omitempty"`
	Generation   uint64                                                 `json:"generation"`
	Phase        string                                                 `json:"phase"`
	Shards       []cluster.LocalPlacementStatus                         `json:"shards"`
	Current      map[uint64]map[cluster.NodeID]cluster.PlacementReplica `json:"current"`
	Target       map[uint64]map[cluster.NodeID]cluster.PlacementReplica `json:"target,omitempty"`
	Abandoned    map[uint64]map[cluster.NodeID]cluster.PlacementReplica `json:"abandoned,omitempty"`
}

func (s *Server) readPlacementStatusRecord() (shardLayoutsRecord, error) {
	var record shardLayoutsRecord
	raw, err := s.kv.Get(shardLayoutKey)
	if err != nil {
		return record, err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return record, err
	}
	err = json.Unmarshal(raw, &record)
	return record, err
}

func (s *Server) placementStatus() (map[string]placementGroupStatus, error) {
	record, err := s.readPlacementStatusRecord()
	if err != nil {
		return nil, err
	}
	return s.placementStatusFor(record)
}

func (s *Server) placementStatusFor(record shardLayoutsRecord) (map[string]placementGroupStatus, error) {
	var err error
	out := make(map[string]placementGroupStatus, len(record.States))
	for name, state := range record.States {
		if err := state.Validate(); err != nil {
			return nil, err
		}
		group := s.shards
		if name == "shadow" {
			group = s.shadowShards.Load()
		}
		phase := "settled"
		if state.Target != nil {
			phase = "copying"
		}
		if state.RoutingTarget {
			phase = "handoff"
		}
		st := placementGroupStatus{Generation: state.Generation, Phase: phase, Current: state.Current, Target: state.Target, Abandoned: state.Abandoned}
		if agreement, ok := record.Agreements[name]; ok {
			st.Agreement = &agreement
		}
		st.Observations, err = s.placementObservations(name, state)
		if err != nil {
			return nil, err
		}
		if group != nil {
			st.Shards = group.LocalPlacement(state)
		}
		out[name] = st
	}
	return out, nil
}

func (a *adminServer) handlePlacementStatus(w http.ResponseWriter, r *http.Request) {
	record, err := a.s.readPlacementStatusRecord()
	if err != nil {
		http.Error(w, "分片布局状态暂不可用", http.StatusServiceUnavailable)
		return
	}
	status, err := a.s.placementStatusFor(record)
	if err != nil {
		http.Error(w, "分片布局状态暂不可用", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"groups": status, "dataAccess": dataAccessStatusFor(record)})
}

func (a *adminServer) collectPlacement(e *metrics.Encoder, node metrics.Label) {
	if a.s.shards == nil {
		return
	}
	status, err := a.s.placementStatus()
	if err != nil {
		return
	}
	e.Help(metricPrefix+"placement_shards_desired", "本节点期望承载的分片数", metrics.TypeGauge)
	e.Help(metricPrefix+"placement_shards_running", "本节点已启动且身份符合目标的分片数，不表示追平", metrics.TypeGauge)
	e.Help(metricPrefix+"placement_shards_serving", "本节点已发布业务路由的分片数", metrics.TypeGauge)
	e.Help(metricPrefix+"placement_phase", "复制布局当前阶段", metrics.TypeGauge)
	e.Help(metricPrefix+"placement_shard_pending", "本节点目标身份尚未同时启动并发布路由", metrics.TypeGauge)
	for name, st := range status {
		group := metrics.Label{Name: "group", Value: name}
		desired, running, serving := int64(0), int64(0), int64(0)
		for _, shard := range st.Shards {
			pending := int64(0)
			if shard.DesiredReplica != 0 {
				desired++
				if shard.RunningReplica == shard.DesiredReplica {
					running++
				}
				if shard.RunningReplica != shard.DesiredReplica || shard.ServingReplica != shard.DesiredReplica {
					pending = 1
				}
			}
			if shard.ServingReplica != 0 {
				serving++
				if shard.DesiredReplica != shard.ServingReplica {
					pending = 1
				}
			}
			e.GaugeInt(metricPrefix+"placement_shard_pending", pending, node, group, metrics.Label{Name: "shard", Value: strconv.FormatUint(shard.Shard, 10)})
		}
		e.GaugeInt(metricPrefix+"placement_shards_desired", desired, node, group)
		e.GaugeInt(metricPrefix+"placement_shards_running", running, node, group)
		e.GaugeInt(metricPrefix+"placement_shards_serving", serving, node, group)
		e.GaugeInt(metricPrefix+"placement_phase", 1, node, group, metrics.Label{Name: "phase", Value: st.Phase})
	}
}
