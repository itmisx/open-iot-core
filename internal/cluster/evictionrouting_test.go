package cluster

import (
	"encoding/gob"
	"net"
	"testing"
	"time"
)

type noEvictionMembershipRead struct{ replicationGroup }

func (noEvictionMembershipRead) Members() []Member {
	panic("驱逐通知不应读取共识成员表")
}

func TestEvictionUsesKnownAddressWithoutConsensus(t *testing.T) {
	for _, learned := range []bool{false, true} {
		name := "configured"
		if learned {
			name = "authenticated"
		}
		t.Run(name, func(t *testing.T) {
			g := &TLSGroup{id: "a", reqTO: time.Second}
			g.group.Store(&groupRef{g: noEvictionMembershipRead{}})
			if learned {
				g.learned = map[string]NodeID{"known-address": "b"}
			} else {
				g.peers = map[NodeID]string{"b": "known-address"}
			}
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			g.pool.put("b", &peerConn{c: client, addr: "known-address", enc: gob.NewEncoder(client), dec: gob.NewDecoder(client)})
			done := make(chan error, 1)
			go func() {
				var req wireMsg
				if err := gob.NewDecoder(server).Decode(&req); err != nil {
					done <- err
					return
				}
				valid := req.Kind == wireOwnershipKind && req.Ownership != nil && req.Ownership.Eviction != nil && req.Ownership.Eviction.ClientID == "device"
				done <- gob.NewEncoder(server).Encode(wireResp{OK: valid})
			}()
			if err := g.forwardOwnershipEviction("b", Eviction{ClientID: "device"}); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
