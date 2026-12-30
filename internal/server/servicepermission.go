package server

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
	"github.com/itmisx/open-iot-core/internal/shadow"
)

// 期限是集群协议约束，不能由单个节点自由延长；围栏不替代协调升级。
const productionServiceLeaseTTL = 30 * time.Second

// clusterServiceLeaseTTL 在产品代码里恒等于上面的常量，没有配置项能改它。它是变量
// 只为一件事：测试进程在起节点之前统一换成较短的值（TST-394）。
var clusterServiceLeaseTTL = productionServiceLeaseTTL

func (s *Server) deviceServiceAllowed() bool {
	return s.servicePermit == nil || s.servicePermit.allowed()
}

// 与既有元数据确认共用一次读屏障。失败不会延长期限，管理与复制通道
// 始终保留；临时失联后可以重新获得许可，已排除身份则永久撤销。
func (s *Server) renewServicePermission(timeout time.Duration) error {
	var attempt serviceLeaseAttempt
	if s.servicePermit != nil {
		attempt = s.servicePermit.begin()
	}
	err := s.repl.Barrier(timeout)
	if err == nil && s.servicePermit != nil {
		raw, readErr := s.kv.Get(shardLayoutKey)
		err = readErr
		if err == nil {
			_, err = decodeShardLayouts(raw)
		}
		if err == nil {
			var record shardLayoutsRecord
			err = json.Unmarshal(raw, &record)
			if err == nil {
				node := cluster.NodeID(s.mf.NodeID)
				s.dataAccessAllowed.Store(remoteAccessAdmission(record, node, s.cfg.Cluster.Replication.Replicas[s.mf.NodeID]))
				if s.meshFence != nil {
					s.installMeshFence(record)
				}
				if record.FencedNodes[node] != 0 {
					s.servicePermit.revoke()
				} else if !s.servicePermit.confirm(attempt) && !record.ExcludedNodes[node] {
					// 计划退役的节点**不在这里撤销**，由排空那一步停完设备面
					// 再撤（CLU-315）：在这里撤，写出检查会把
					// 随后的 DISCONNECT 一起拦掉，设备只看到连接被掐断。它在
					// 排空应答之前不会被移出成员，所以推迟撤销不放松互斥；
					// 失联时续不上，照样按期限失效。排空之后 confirm 必然
					// 失败，那是预期终态而不是错误。
					err = errors.New("server: 多数派服务许可确认已过期或撤销")
				}
			}
		}
	}
	allowed := s.deviceServiceAllowed()
	detail := ""
	if !allowed {
		detail = "多数派服务许可无效"
	}
	s.ready.Set(compService, allowed, detail)
	return err
}

var errShadowServiceUnavailable = &shadow.Error{Code: 503, Message: "数据面服务许可无效"}

// 只包装服务入口，复制状态机的恢复与追赶必须继续应用日志。
type permittedShadowStore struct {
	shadow.Store
	allowed func() bool
}

func (s permittedShadowStore) Apply(ctx context.Context, cmd shadow.Command) (*shadow.Result, error) {
	if !s.allowed() {
		return nil, errShadowServiceUnavailable
	}
	return s.Store.Apply(ctx, cmd)
}

// 这些能力描述有限保证，不能把“许可过期后拒绝新的入口检查”推断成
// 所有已经进入系统调用的在途操作都已排空。后者没有能力声明。
const serviceLeaseCapability = "majority-service-lease-30s-v1"
const serviceFenceCapability = "persistent-service-fence-v3"

// 仅会话持久数据，不承诺内存 Claim 或 socket 在途操作排空。
const sessionSourceFenceCapability = "session-data-source-fence-log-v1"

// 仅影子日志及认证来源，不承诺会话或 socket 在途操作排空。
const shadowSourceFenceCapability = "shadow-source-fence-log-v1"

func (s *Server) placementServiceCapabilities() []string {
	if s.servicePermit == nil {
		return nil
	}
	return []string{serviceLeaseCapability, serviceFenceCapability, shadowSourceFenceCapability, sessionSourceFenceCapability, cluster.SourceFencePreparationCapability, cluster.MigrationSourceFenceCapability, cluster.FencedPlacementRecoveryCapability, fencedRetirementCapability, automaticPlacementCapability, metadataVoterCapability, dataAccessCapability}
}
