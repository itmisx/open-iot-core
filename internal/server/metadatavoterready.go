package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/itmisx/open-iot-core/internal/cluster"
)

const metadataCandidateProbeTimeout = time.Second

// fss ADR0028在生成晋升意图前筛掉链路未就绪的候选。这里进一步要求
// 候选自身完成读屏障；一个失联的低ID learner不能阻塞其他可达候选补位。
// 已有voter始终保留，探测失败不是移除成员或减少真实票数的依据。
func preparedMetadataVoterCandidate(ctx context.Context, record shardLayoutsRecord, members []cluster.Member, prepare func(context.Context, cluster.Member) error) (cluster.Member, bool, error) {
	if prepare == nil {
		return cluster.Member{}, false, errors.New("server: candidate preparation unavailable")
	}
	remaining := slices.Clone(members)
	var failures []error
	for {
		if err := ctx.Err(); err != nil {
			return cluster.Member{}, false, err
		}
		candidate, found, err := metadataVoterCandidate(record, remaining)
		if err != nil {
			return cluster.Member{}, false, err
		}
		if !found {
			return cluster.Member{}, false, errors.Join(failures...)
		}
		probe, cancel := context.WithTimeout(ctx, metadataCandidateProbeTimeout)
		err = prepare(probe, candidate)
		cancel()
		if err == nil {
			if err := ctx.Err(); err != nil {
				return cluster.Member{}, false, err
			}
			return candidate, true, nil
		} else {
			failures = append(failures, fmt.Errorf("candidate %s: %w", candidate.ID, err))
		}
		remaining = slices.DeleteFunc(remaining, func(m cluster.Member) bool { return m.ID == candidate.ID })
	}
}
