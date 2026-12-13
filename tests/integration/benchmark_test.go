//go:build integration

package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/JoelShajan/kaflag/internal/config"
)

func BenchmarkKafkaSnapshot(b *testing.B) {
	for _, groups := range []int{10, 100} {
		b.Run(fmt.Sprintf("groups=%d/partitions=12", groups), func(b *testing.B) {
			ctx, producer, adm, cfg := setup(b)
			name := topic(b, ctx, adm, 12)
			for p := int32(0); p < 12; p++ {
				produce(b, ctx, producer, name, p, 100)
			}
			ids := make([]string, groups)
			for i := range ids {
				ids[i] = fmt.Sprintf("%s-group-%d", name, i)
				for p := int32(0); p < 12; p++ {
					commit(b, ctx, adm, ids[i], name, p, 50)
				}
			}
			b.Cleanup(func() { _, _ = adm.DeleteGroups(context.Background(), ids...) })
			cfg.TopicWhitelist, cfg.GroupWhitelist = "^"+name+"$", "^"+name+"-group-"
			validation := config.DefaultConfig()
			validation.Clusters = []config.ClusterConfig{*cfg}
			if err := validation.ValidateAndCompile(); err != nil {
				b.Fatal(err)
			}
			client := monitor(b, &validation.Clusters[0], true)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				snapshot, err := client.FetchClusterSnapshot(ctx)
				if err != nil {
					b.Fatal(err)
				}
				if len(snapshot.GroupOffsets) != groups*12 {
					b.Fatalf("incomplete snapshot: %d", len(snapshot.GroupOffsets))
				}
			}
		})
	}
}
