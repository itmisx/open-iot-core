package server

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

func TestMetadataVoterSkipsUnreadyLearnerWithoutRemovingVoters(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{{ID: "v", Addr: "v:1"}, {ID: "z", Addr: "z:1", NonVoting: true}, {ID: "a", Addr: "a:1", NonVoting: true}}
	before := append([]cluster.Member(nil), members...)
	var calls []cluster.NodeID
	unavailable := errors.New("candidate unavailable")
	candidate, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(_ context.Context, m cluster.Member) error {
		calls = append(calls, m.ID)
		if m.ID == "a" {
			return unavailable
		}
		return nil
	})
	if err != nil || !found || candidate.ID != "z" || !reflect.DeepEqual(calls, []cluster.NodeID{"a", "z"}) || !reflect.DeepEqual(before, members) {
		t.Fatal(candidate, found, err, calls)
	}
	record.MetadataVoterLimit = 1
	if _, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(context.Context, cluster.Member) error { t.Fatal("满额时探测候选"); return nil }); err != nil || found {
		t.Fatal(found, err)
	}
	record.MetadataVoterLimit = 3
	if _, found, err := preparedMetadataVoterCandidate(context.Background(), record, members, func(context.Context, cluster.Member) error { return unavailable }); found || !errors.Is(err, unavailable) {
		t.Fatal("全部不可达时隐藏失败", found, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if _, found, err := preparedMetadataVoterCandidate(ctx, record, members, func(context.Context, cluster.Member) error { cancel(); return unavailable }); found || !errors.Is(err, context.Canceled) {
		t.Fatal(found, err)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if _, found, err := preparedMetadataVoterCandidate(ctx2, record, members, func(context.Context, cluster.Member) error { cancel2(); return nil }); found || !errors.Is(err, context.Canceled) {
		t.Fatal("已取消调用仍发布候选", found, err)
	}

}

func TestMetadataVoterCandidateHasIndividualProbeBudget(t *testing.T) {
	record := shardLayoutsRecord{MetadataVoterLimit: 3}
	members := []cluster.Member{{ID: "v", Addr: "v:1"}, {ID: "a", Addr: "a:1", NonVoting: true}, {ID: "b", Addr: "b:1", NonVoting: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	candidate, found, err := preparedMetadataVoterCandidate(ctx, record, members, func(probe context.Context, m cluster.Member) error {
		deadline, ok := probe.Deadline()
		if !ok || time.Until(deadline) > time.Second {
			t.Fatal("单候选没有独立预算")
		}
		if m.ID == "a" {
			<-probe.Done()
			return probe.Err()
		}
		return nil
	})
	if err != nil || !found || candidate.ID != "b" || ctx.Err() != nil {
		t.Fatal(candidate, found, err)
	}
}
