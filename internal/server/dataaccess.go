package server

import (
	"encoding/json"
	"errors"
	"maps"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const dataAccessCapability = "data-access-admission-v6"

// 接入资格与当前副本数无关；永久排除/围栏优先，历史授权不允许复活旧身份。
// 资格不替代多数派服务许可和已发布路由的就绪检查。
type dataAccessRecord struct {
	Generation uint64                    `json:"generation"`
	Members    map[cluster.NodeID]uint64 `json:"members"`
}

func dataAccessIdentity(record shardLayoutsRecord, node cluster.NodeID) uint64 {
	if id := record.MetadataIdentities[node]; id != 0 {
		return id
	}
	if initial := record.Groups["session"]; initial != nil {
		return initial.Replicas[node]
	}
	return 0
}

func validateDataAccess(access *dataAccessRecord, record shardLayoutsRecord) error {
	if access == nil || access.Generation == 0 || len(access.Members) == 0 {
		return errors.New("server: missing data access admission")
	}
	seen := map[uint64]bool{}
	for node, id := range access.Members {
		if node == "" || id == 0 || id != dataAccessIdentity(record, node) || seen[id] {
			return errors.New("server: invalid data access identity")
		}
		seen[id] = true
	}
	return nil
}

// 升级只保留初始参与者及当前已发布布局的资格，不从未交接的learner推导授权。
func initialDataAccess(record shardLayoutsRecord) (*dataAccessRecord, error) {
	out := &dataAccessRecord{Generation: 1, Members: map[cluster.NodeID]uint64{}}
	if initial := record.Groups["session"]; initial != nil {
		for node := range initial.Replicas {
			out.Members[node] = dataAccessIdentity(record, node)
		}
	}
	for _, state := range record.States {
		serving := state.Current
		if state.RoutingTarget {
			serving = state.Target
		}
		for _, members := range serving {
			for node := range members {
				out.Members[node] = dataAccessIdentity(record, node)
			}
		}
	}
	return out, validateDataAccess(out, record)
}

// candidates须由调用方从权威成员快照及已校验放置请求生成；此纯规划器不能
// 将身份预留自行当作成员接纳。撤销复用永久围栏/排除，不跟随HRW位置减零。
func planDataAccessAdmission(current *dataAccessRecord, record shardLayoutsRecord, candidates map[cluster.NodeID]uint64) (*dataAccessRecord, bool, error) {
	if len(candidates) == 0 {
		return nil, false, errors.New("server: empty data access candidates")
	}
	var out *dataAccessRecord
	changed := current == nil
	if current == nil {
		var err error
		out, err = initialDataAccess(record)
		if err != nil {
			return nil, false, err
		}
	} else {
		if err := validateDataAccess(current, record); err != nil {
			return nil, false, err
		}
		out = &dataAccessRecord{Generation: current.Generation, Members: maps.Clone(current.Members)}
	}
	for node, id := range candidates {
		if node == "" || id == 0 || id != dataAccessIdentity(record, node) || record.ExcludedNodes[node] || record.FencedNodes[node] != 0 || placementPolicy(record).Draining[node] {
			return nil, false, errors.New("server: ineligible data access candidate")
		}
		if out.Members[node] == 0 {
			out.Members[node] = id
			changed = true
		}
	}
	if changed && current != nil {
		if out.Generation == ^uint64(0) {
			return nil, false, errors.New("server: data access generation exhausted")
		}
		out.Generation++
	}
	return out, changed, validateDataAccess(out, record)
}

func hasDataAccess(access *dataAccessRecord, record shardLayoutsRecord, node cluster.NodeID) bool {
	return access != nil && node != "" && access.Members[node] != 0 && access.Members[node] == dataAccessIdentity(record, node) && !record.ExcludedNodes[node] && record.FencedNodes[node] == 0
}

// 升级和新资格必须随目标规划一次CAS提交；本函数不做能力协商，调用者须
// 先准备所有参与者的守卫。首次升级即使HRW位置不变也必须保存新记录。
func planDataAccessPlacement(raw []byte, members map[cluster.NodeID]string) ([]byte, error) {
	if _, err := decodeShardLayouts(raw); err != nil {
		return nil, err
	}
	var record shardLayoutsRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	if record.Version < 2 {
		return nil, errInvalidPlacement
	}
	upgraded := record.Version < 6
	if upgraded {
		access, err := initialDataAccess(record)
		if err != nil {
			return nil, err
		}
		record.Version, record.DataAccess = 6, access
		if record.PlacementPolicy == nil {
			record.PlacementPolicy = &placementPolicyRecord{Generation: 1, Mode: placementModeManual}
		}
		raw, err = json.Marshal(record)
		if err != nil {
			return nil, err
		}
	}
	next, err := planPlacementRecord(raw, members)
	if upgraded && errors.Is(err, cluster.ErrPlacementUnchanged) {
		return raw, nil
	}
	return next, err
}

// authorized仅描述复制资格；不代表节点在线、路由就绪或持有多数派服务许可。
type dataAccessMemberStatus struct {
	ReplicaID  uint64 `json:"replicaId"`
	Authorized bool   `json:"authorized"`
}
type dataAccessStatus struct {
	Generation uint64                                    `json:"generation"`
	Members    map[cluster.NodeID]dataAccessMemberStatus `json:"members"`
}

func dataAccessStatusFor(record shardLayoutsRecord) *dataAccessStatus {
	if record.DataAccess == nil {
		return nil
	}
	out := &dataAccessStatus{Generation: record.DataAccess.Generation, Members: map[cluster.NodeID]dataAccessMemberStatus{}}
	for node, id := range record.DataAccess.Members {
		out.Members[node] = dataAccessMemberStatus{ReplicaID: id, Authorized: hasDataAccess(record.DataAccess, record, node)}
	}
	return out
}

// 显式资格不能掩盖分配给本节点的learner未完成交接；纯零副本候选没有
// 本地Target，仍可直接使用Current。迁移期间已服务的节点保持既有路由判据。
func remoteAccessAdmission(record shardLayoutsRecord, node cluster.NodeID, replica uint64) bool {
	if !hasDataAccess(record.DataAccess, record, node) || record.DataAccess.Members[node] != replica {
		return false
	}
	for _, state := range record.States {
		if state.RoutingTarget {
			continue
		}
		for _, members := range state.Target {
			if members[node].ID != 0 {
				return false
			}
		}
	}
	return true
}
