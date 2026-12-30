package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/meta"
	"github.com/itmisx/open-iot-core/internal/store"
)

// 观测与权威布局分开存储，诊断失败不能改变迁移意图或授权。
// 每个组/报告节点仅保留一条最后变化的报告；时间只用于展示，不参与安全判据。
type placementObservation struct {
	Node          cluster.NodeID          `json:"node"`
	Generation    uint64                  `json:"generation"`
	RoutingTarget bool                    `json:"routingTarget"`
	Digest        string                  `json:"digest"`
	RecordedAt    int64                   `json:"recordedAt"`
	Progress      []placementObservedStep `json:"progress"`
}
type placementObservedStep struct {
	Shard   uint64 `json:"shard"`
	Step    string `json:"step"`
	Replica uint64 `json:"replica,omitempty"`
	Error   string `json:"error,omitempty"`
}

func observationKey(group string, node cluster.NodeID) []byte {
	return store.Key(store.PrefixSystem, "placement-observation", group, string(node))
}
func observationDigest(state cluster.PlacementState) string {
	raw, _ := json.Marshal(state)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
func makePlacementObservation(state cluster.PlacementState, node cluster.NodeID, progress []cluster.ReplicaProgress, now time.Time) (placementObservation, error) {
	if err := state.Validate(); err != nil {
		return placementObservation{}, err
	}
	if node == "" || state.Target == nil || len(progress) == 0 || len(progress) > int(state.Count)+2 {
		return placementObservation{}, errors.New("server: 无效的迁移观测")
	}
	out := placementObservation{Node: node, Generation: state.Generation, RoutingTarget: state.RoutingTarget, Digest: observationDigest(state), RecordedAt: now.UnixMilli()}
	for _, p := range progress {
		if p.Shard < state.Base || p.Shard >= state.Base+state.Count || len(p.Step) > 64 {
			return placementObservation{}, errors.New("server: 无效的迁移观测步骤")
		}
		if p.Step == "" {
			p.Step = "unknown"
		}
		detail := p.Error
		if len(detail) > 2048 {
			detail = strings.ToValidUTF8(detail[:2048], "") + "…"
		}
		out.Progress = append(out.Progress, placementObservedStep{p.Shard, p.Step, p.Replica, detail})
	}
	sort.Slice(out.Progress, func(i, j int) bool {
		a, b := out.Progress[i], out.Progress[j]
		if a.Shard != b.Shard {
			return a.Shard < b.Shard
		}
		return a.Step < b.Step
	})
	return out, nil
}

func (s *Server) persistPlacementObservation(ctx context.Context, name string, state cluster.PlacementState, progress []cluster.ReplicaProgress) error {
	if len(progress) == 0 {
		return nil
	}
	report, err := makePlacementObservation(state, cluster.NodeID(s.mf.NodeID), progress, time.Now())
	if err != nil {
		return err
	}
	key := observationKey(name, report.Node)
	before, err := s.kv.Get(key)
	exists := err == nil
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return err
	}
	if exists {
		var previous placementObservation
		if err := json.Unmarshal(before, &previous); err != nil {
			return err
		}
		// 旧协调者的迟到报告不能覆盖新一代或已交接阶段的报告。
		if previous.Generation > report.Generation || (previous.Generation == report.Generation && previous.RoutingTarget && !report.RoutingTarget) {
			return nil
		}
		comparable := report
		comparable.RecordedAt = previous.RecordedAt
		if reflect.DeepEqual(previous, comparable) {
			return nil
		}
	}
	after, err := json.Marshal(report)
	if err != nil {
		return err
	}
	hash := sha256.New()
	_, _ = hash.Write(key)
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(before)
	_, _ = hash.Write([]byte{0})
	_, _ = hash.Write(after)
	_, err = s.store.Apply(ctx, meta.Command{ID: "placement-observation-" + hex.EncodeToString(hash.Sum(nil)), Kind: meta.CmdCompareRecord,
		Condition: &meta.RecordCondition{Exists: exists, Value: before}, Records: []meta.RecordOp{{Key: key, Value: after}}})
	return err
}

func (s *Server) placementObservations(name string, state cluster.PlacementState) ([]placementObservation, error) {
	// 完成迁移后不把旧错误当作当前故障；新目标/阶段只展示精确匹配的报告。
	if state.Target == nil {
		return nil, nil
	}
	prefix := append(store.Key(store.PrefixSystem, "placement-observation", name), store.KeySep)
	digest := observationDigest(state)
	var result []placementObservation
	var decodeErr error
	err := s.kv.Scan(prefix, func(key, raw []byte) bool {
		var report placementObservation
		if decodeErr = json.Unmarshal(raw, &report); decodeErr != nil {
			return false
		}
		if report.Digest != digest || report.Generation != state.Generation || report.RoutingTarget != state.RoutingTarget || !bytes.Equal(key, observationKey(name, report.Node)) {
			return true
		}
		result = append(result, report)
		return true
	})
	if err != nil {
		return nil, err
	}
	if decodeErr != nil {
		return nil, decodeErr
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Node < result[j].Node })
	return result, err
}
