package cluster

import (
	"encoding/gob"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
)

func TestPlacedProposalRetriesOnlyExplicitlyDropped(t *testing.T) {
	for _, dropped := range []bool{false, true} {
		name := "ambiguous-timeout"
		if dropped {
			name = "explicitly-dropped"
		}
		t.Run(name, func(t *testing.T) {
			transport := &TLSGroup{id: "access", peers: map[NodeID]string{"b": "b-address", "c": "c-address"}, reqTO: time.Second}
			var calls [2]atomic.Int32
			var servers []net.Conn
			var completed []chan struct{}
			for i, node := range []NodeID{"b", "c"} {
				client, server := net.Pipe()
				servers = append(servers, server)
				transport.pool.put(node, &peerConn{c: client, addr: transport.peers[node], enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
				done := make(chan struct{})
				completed = append(completed, done)
				go func() {
					defer close(done)
					defer server.Close()
					var request wireMsg
					if gob.NewDecoder(server).Decode(&request) != nil {
						return
					}
					calls[i].Add(1)
					response := wireResp{OK: true, Value: 42}
					if i == 0 {
						failure := dragonboat.ErrTimeout
						if dropped {
							failure = dragonboat.ErrShardNotReady
						}
						response = wireResp{Err: shardProposalError(failure).Error()}
					}
					_ = gob.NewEncoder(server).Encode(response)
				}()
			}
			defer transport.pool.closeAll()
			placement, err := newShardPlacement(16, map[NodeID]uint64{"b": 1, "c": 2}, 1, 0)
			if err != nil {
				t.Fatal(err)
			}
			shards := &ShardGroup{base: 16, count: 1, placement: placement, transport: transport, replicaNode: map[uint64]NodeID{1: "b", 2: "c"}}
			value, err := shards.proposePlaced(16, []byte("write-once"))
			for _, server := range servers {
				_ = server.Close()
			}
			for _, done := range completed {
				<-done
			}
			if calls[0].Load() != 1 {
				t.Fatal("未到达首个副本")
			}
			if dropped {
				if err != nil || value != 42 || calls[1].Load() != 1 {
					t.Fatal(value, err, calls[1].Load())
				}
			} else if !errors.Is(err, ErrNoQuorum) || calls[1].Load() != 0 {
				t.Fatalf("结果未知的写被改投: value=%d err=%v second=%d", value, err, calls[1].Load())
			}
		})
	}
}

func TestUnsentProposalRefreshesPlacementAfterLocalRetirement(t *testing.T) {
	for _, ambiguous := range []bool{false, true} {
		t.Run(map[bool]string{false: "dropped", true: "timeout"}[ambiguous], func(t *testing.T) {
			transport := &TLSGroup{id: "access", peers: map[NodeID]string{"b": "b-address", "c": "c-address"}, reqTO: time.Second}
			defer transport.pool.closeAll()
			shards := &ShardGroup{base: 16, count: 1, transport: transport, applyTO: time.Second}
			route := func(node NodeID, id uint64) *shardRoutingSnapshot {
				state := PlacementState{Version: 1, Generation: 2, Base: 16, Count: 1,
					Current: map[uint64]map[NodeID]PlacementReplica{16: {node: {ID: id, Address: transport.peers[node]}}}, HighWater: map[uint64]uint64{16: 2}}
				view, err := routingSnapshotForState(state, "access", false)
				if err != nil {
					t.Fatal(err)
				}
				return view
			}
			first, next := route("b", 1), route("c", 2)
			shards.routing.Store(first)
			var calls [2]atomic.Int32
			var servers []net.Conn
			var waits []chan struct{}
			for i, node := range []NodeID{"b", "c"} {
				client, server := net.Pipe()
				servers = append(servers, server)
				transport.pool.put(node, &peerConn{c: client, addr: transport.peers[node], enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
				done := make(chan struct{})
				waits = append(waits, done)
				go func() {
					defer close(done)
					defer server.Close()
					var request wireMsg
					if gob.NewDecoder(server).Decode(&request) != nil {
						return
					}
					calls[i].Add(1)
					response := wireResp{OK: true, Value: 42}
					if i == 0 {
						shards.routing.Store(next)
						failure := ErrRequestUnsent
						if ambiguous {
							failure = ErrNoQuorum
						}
						response = wireResp{Err: failure.Error()}
					}
					_ = gob.NewEncoder(server).Encode(response)
				}()
			}
			value, err := shards.proposeAfterLeaderChange(16, 99, []byte("once"))
			for _, c := range servers {
				_ = c.Close()
			}
			for _, done := range waits {
				<-done
			}
			if ambiguous {
				if !errors.Is(err, ErrNoQuorum) || calls[1].Load() != 0 {
					t.Fatal("不确定写被重发", err, calls[1].Load())
				}
			} else if err != nil || value != 42 || calls[0].Load() != 1 || calls[1].Load() != 1 {
				t.Fatal(value, err, calls[0].Load(), calls[1].Load())
			}
		})
	}
}
