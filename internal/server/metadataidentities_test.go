package server

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/store"
)

func TestMetadataIdentityReservationIsDurableAndDoesNotGrantPlacement(t *testing.T) {
	kv := store.NewMemKV()
	s := layoutServer(t, kv, nil)
	if err := s.loadShardLayouts(context.Background(), map[cluster.NodeID]uint64{"a": 1, "b": 2, "c": 3}); err != nil {
		t.Fatal(err)
	}
	before, err := kv.Get(shardLayoutKey)
	if err != nil {
		t.Fatal(err)
	}
	after, err := planMetadataIdentityBindings(before, nil, "d", 4)
	if err != nil {
		t.Fatal(err)
	}
	var previous, next shardLayoutsRecord
	_ = json.Unmarshal(before, &previous)
	_ = json.Unmarshal(after, &next)
	if next.MetadataIdentities["d"] != 4 || !reflect.DeepEqual(previous.States, next.States) || !reflect.DeepEqual(previous.Groups, next.Groups) {
		t.Fatal("identity reservation changed data placement")
	}
	if err := kv.Set(shardLayoutKey, after, true); err != nil {
		t.Fatal(err)
	}
	blank := &Server{kv: kv}
	if id, err := blank.resolveMetadataIdentity(context.Background(), 4); err != nil || id != "d" {
		t.Fatal(id, err)
	}
	if id, err := blank.resolveMetadataIdentity(context.Background(), 99); err != nil || id != "" {
		t.Fatal("unknown identity invented", id, err)
	}
	for _, pair := range []struct {
		id      cluster.NodeID
		replica uint64
	}{{"d", 5}, {"e", 4}, {"a", 4}, {"", 5}, {"e", 0}} {
		if _, err := planMetadataIdentityBindings(after, nil, pair.id, pair.replica); err == nil {
			t.Fatal("identity conflict accepted", pair)
		}
	}
	again, err := planMetadataIdentityBindings(after, nil, "d", 4)
	if err != nil || string(again) != string(after) {
		t.Fatal("same reservation not idempotent", err)
	}
	next.MetadataIdentities["e"] = 4
	corrupt, _ := json.Marshal(next)
	if _, err := decodeShardLayouts(corrupt); err == nil {
		t.Fatal("duplicate metadata replica accepted")
	}
	if err := kv.Set(shardLayoutKey, corrupt, true); err != nil {
		t.Fatal(err)
	}
	if _, err := blank.resolveMetadataIdentity(context.Background(), 4); err == nil {
		t.Fatal("resolver accepted corrupt authority")
	}
}
