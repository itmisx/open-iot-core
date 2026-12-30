package server

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/store"
)

func validateMetadataIdentities(record shardLayoutsRecord) error {
	seen := map[uint64]cluster.NodeID{}
	for id, replica := range record.MetadataIdentities {
		if id == "" || replica == 0 || seen[replica] != "" {
			return errors.New("server: invalid metadata identity bindings")
		}
		seen[replica] = id
	}
	// The original replicated layout remains the upgrade baseline for seed IDs.
	if initial := record.Groups["session"]; initial != nil {
		for id, replica := range initial.Replicas {
			if actual := record.MetadataIdentities[id]; actual != 0 && actual != replica {
				return errors.New("server: initial metadata identity changed")
			}
			if actual := seen[replica]; actual != "" && actual != id {
				return errors.New("server: initial metadata replica reused")
			}
		}
	}
	return nil
}

// ReadMembers already performed a linearizable membership read. These bindings
// were committed before admission and are applied with the same metadata log.
// They never create membership or authorize a caller-supplied address.
func (s *Server) resolveMetadataIdentity(ctx context.Context, replica uint64) (cluster.NodeID, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	raw, err := s.kv.Get(shardLayoutKey)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if _, err := decodeShardLayouts(raw); err != nil {
		return "", err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return "", err
	}
	if err := validateMetadataIdentities(record); err != nil {
		return "", err
	}
	for id, n := range record.MetadataIdentities {
		if n == replica {
			return id, nil
		}
	}
	if initial := record.Groups["session"]; initial != nil {
		for id, n := range initial.Replicas {
			if n == replica {
				return id, nil
			}
		}
	}
	return "", nil
}

func planMetadataIdentityBindings(raw []byte, members []cluster.Member, id cluster.NodeID, replica uint64) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.MetadataIdentities == nil {
		record.MetadataIdentities = map[cluster.NodeID]uint64{}
	}
	bind := func(id cluster.NodeID, replica uint64) error {
		if record.MetadataVoterPolicy != nil && record.MetadataVoterPolicy.Reserved[replica] {
			return errors.New("server: metadata replica identity is reserved for cancellation")
		}
		if id == "" || replica == 0 {
			return errors.New("server: metadata identity requires node and replica")
		}
		if old := record.MetadataIdentities[id]; old != 0 && old != replica {
			return errors.New("server: metadata node identity cannot be reused")
		}
		for node, n := range record.MetadataIdentities {
			if n == replica && node != id {
				return errors.New("server: metadata replica identity cannot be reused")
			}
		}
		record.MetadataIdentities[id] = replica
		return nil
	}
	for node, n := range record.Groups["session"].Replicas {
		if err := bind(node, n); err != nil {
			return nil, err
		}
	}
	for _, member := range members {
		if err := bind(member.ID, member.MetadataReplicaID()); err != nil {
			return nil, err
		}
	}
	if err := bind(id, replica); err != nil {
		return nil, err
	}
	return json.Marshal(record)
}
