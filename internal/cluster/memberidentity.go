package cluster

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
)

const metadataIdentityFile = "metadata-member-identities.json"

type metadataIdentities struct {
	Version int               `json:"version"`
	Members map[uint64]NodeID `json:"members"`
}

// This stores verified identity bindings, not membership or addresses. Each use
// still reads actual Raft membership; retired replica numbers are never reused.
func (g *dragonGroup) restoreMemberIdentities() error {
	if g.identityDir == "" {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(g.identityDir, metadataIdentityFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var record metadataIdentities
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	if record.Version != 1 || len(record.Members) == 0 {
		return errors.New("cluster: invalid persisted metadata identities")
	}
	seen := map[NodeID]uint64{}
	for replica, id := range record.Members {
		if replica == 0 || id == "" || seen[id] != 0 {
			return errors.New("cluster: invalid or duplicate persisted identity")
		}
		if old := g.byReplica[replica]; old != "" && old != id {
			return errors.New("cluster: persisted replica identity conflicts with configuration")
		}
		if old := g.byID[id]; old != 0 && old != replica {
			return errors.New("cluster: persisted node identity conflicts with configuration")
		}
		seen[id] = replica
	}
	for replica, id := range record.Members {
		g.byReplica[replica], g.byID[id] = id, replica
	}
	return nil
}

// Caller holds g.mu. Persist before publishing the new in-memory binding.
func (g *dragonGroup) persistMemberIdentity(replica uint64, id NodeID) error {
	if g.identityDir == "" {
		return nil
	}
	members := make(map[uint64]NodeID, len(g.byReplica)+1)
	for n, node := range g.byReplica {
		members[n] = node
	}
	members[replica] = id
	raw, err := json.Marshal(metadataIdentities{Version: 1, Members: members})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(g.identityDir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(g.identityDir, ".member-identities-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), filepath.Join(g.identityDir, metadataIdentityFile)); err != nil {
		return err
	}
	dir, err := os.Open(g.identityDir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
