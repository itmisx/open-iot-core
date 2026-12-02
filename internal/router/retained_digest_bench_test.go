package router

import (
	"strconv"
	"testing"

	"github.com/itmisx/open-iot-core/internal/mqtt/topic"
)

// 摘要是**全表扫描且持读锁**的，而发布保留消息要写锁——所以它的代价直接
// 变成保留消息发布路径上的周期性停顿（MQTT-163、§6.19 的同一类关切）。
//
// 量它是因为上限不小：`retained_count` 配额默认 50 万条（QTA-040），
// 而对账每个通告周期算一次。两档分别对应"常见规模"与"大集合"；50 万那
// 一档不放进 make bench（光装配就上百 MB），实测数记在 docs/TODO.md 里。
func benchRetainedDigest(b *testing.B, n int) {
	now := int64(1000)
	s := NewRetainedStore(topic.DefaultLimits(), func() int64 { return now })
	for i := 0; i < n; i++ {
		name := "devices/site-" + strconv.Itoa(i%1000) +
			"/sensor-" + strconv.Itoa(i) + "/state"
		s.Set(name, &Message{Payload: []byte("payload-value-here")},
			Version{Counter: uint64(i + 1), Node: "node-a"})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if d := s.Digest(); d.Entries == 0 {
			b.Fatal("摘要为空，装配没生效")
		}
	}
}

func BenchmarkRetainedDigest1k(b *testing.B)   { benchRetainedDigest(b, 1_000) }
func BenchmarkRetainedDigest100k(b *testing.B) { benchRetainedDigest(b, 100_000) }
