//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
)

func setup(t testing.TB) (context.Context, *kgo.Client, *kadm.Client, *config.ClusterConfig) {
	t.Helper()
	brokers := os.Getenv("KAFLAG_TEST_BROKERS")
	if brokers == "" {
		t.Fatal("set KAFLAG_TEST_BROKERS to a real Kafka broker; see make integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	if err := client.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	cfg.Clusters = []config.ClusterConfig{{Name: "integration", BootstrapBrokers: strings.Split(brokers, ",")}}
	if err := cfg.ValidateAndCompile(); err != nil {
		t.Fatal(err)
	}
	return ctx, client, kadm.NewClient(client), &cfg.Clusters[0]
}

func topic(t testing.TB, ctx context.Context, adm *kadm.Client, partitions int32) string {
	t.Helper()
	name := fmt.Sprintf("kaflag-test-%d", time.Now().UnixNano())
	if _, err := adm.CreateTopic(ctx, partitions, 1, nil, name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = adm.DeleteTopics(cleanup, name)
	})
	return name
}

func monitor(t testing.TB, cfg *config.ClusterConfig, kip bool) *kafka.Client {
	t.Helper()
	client, err := kafka.NewClient(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), kip)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func commit(t testing.TB, ctx context.Context, adm *kadm.Client, group, topic string, partition int32, offset int64) {
	t.Helper()
	offsets := kadm.Offsets{topic: {partition: {Topic: topic, Partition: partition, At: offset, LeaderEpoch: -1}}}
	if err := adm.CommitAllOffsets(ctx, group, offsets); err != nil {
		t.Fatal(err)
	}
}

func produce(t testing.TB, ctx context.Context, client *kgo.Client, topic string, partition int32, count int) {
	t.Helper()
	records := make([]*kgo.Record, count)
	for i := range records {
		records[i] = &kgo.Record{Topic: topic, Partition: partition, Value: []byte("test")}
	}
	if err := client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func TestKnownBacklogResetCatchupAndDeletion(t *testing.T) {
	ctx, producer, adm, cfg := setup(t)
	name := topic(t, ctx, adm, 3)
	group := name + "-idle"
	for partition := int32(0); partition < 3; partition++ {
		produce(t, ctx, producer, name, partition, 100)
		commit(t, ctx, adm, group, name, partition, 30)
	}
	t.Cleanup(func() { _, _ = adm.DeleteGroups(context.Background(), group) })
	client := monitor(t, cfg, true)
	assertLag := func(want int64) {
		t.Helper()
		snapshot, err := client.FetchClusterSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := snapshot.GroupSummaries[group]; got.TotalLag != want || got.MemberCount != 0 {
			t.Fatalf("idle group=%+v, want total lag %d", got, want)
		}
	}
	assertLag(210)
	for partition := int32(0); partition < 3; partition++ {
		commit(t, ctx, adm, group, name, partition, 100)
	}
	assertLag(0)
	for partition := int32(0); partition < 3; partition++ {
		commit(t, ctx, adm, group, name, partition, 10)
	}
	assertLag(270)
	if _, err := adm.DeleteGroups(ctx, group); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.FetchClusterSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := snapshot.GroupSummaries[group]; ok {
		t.Fatal("deleted group still exported")
	}
}

func requireGroupType(t *testing.T, ctx context.Context, client *kgo.Client, group, want string) {
	t.Helper()
	// Check the broker response independently of the exporter's kadm mapping.
	for _, shard := range client.RequestSharded(ctx, kmsg.NewPtrListGroupsRequest()) {
		if shard.Err != nil {
			t.Fatal(shard.Err)
		}
		resp := shard.Resp.(*kmsg.ListGroupsResponse)
		if err := kerr.ErrorForCode(resp.ErrorCode); err != nil {
			t.Fatal(err)
		}
		for _, g := range resp.Groups {
			if g.Group != group {
				continue
			}
			if g.GroupType != want {
				t.Fatalf("broker reported group type %q, want %q (ListGroups v%d)", g.GroupType, want, resp.Version)
			}
			t.Logf("broker confirmed group type %q", g.GroupType)
			return
		}
	}
	t.Fatalf("broker did not list active group %q", group)
}

func TestActiveClassicAndConsumerGroups(t *testing.T) {
	for _, modern := range []bool{false, true} {
		t.Run(fmt.Sprintf("kip848=%v", modern), func(t *testing.T) {
			ctx, producer, adm, cfg := setup(t)
			if modern && os.Getenv("KAFLAG_TEST_KIP848") != "true" {
				t.Skip("set KAFLAG_TEST_KIP848=true on Kafka 4.x to test the consumer protocol")
			}
			name := topic(t, ctx, adm, 2)
			group := name + "-active"
			assigned := make(chan struct{}, 1)
			opts := []kgo.Opt{
				kgo.SeedBrokers(cfg.BootstrapBrokers...), kgo.ConsumerGroup(group),
				kgo.ConsumeTopics(name), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
				kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
					if len(parts[name]) != 2 {
						return
					}
					select {
					case assigned <- struct{}{}:
					default:
					}
				}),
			}
			wantType := "classic"
			if modern {
				// Opt in to the KIP-848 consumer in the pinned franz-go client.
				opts = append(opts, kgo.WithContext(context.WithValue(ctx, "opt_in_kafka_next_gen_balancer_beta", true)))
				wantType = "consumer"
			} else {
				opts = append(opts, kgo.Balancers(kgo.RoundRobinBalancer()))
			}
			consumer, err := kgo.NewClient(opts...)
			if err != nil {
				t.Fatal(err)
			}
			consumeCtx, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() {
				defer close(done)
				for consumeCtx.Err() == nil {
					consumer.PollFetches(consumeCtx)
				}
			}()
			t.Cleanup(func() { stop(); <-done; consumer.Close(); _, _ = adm.DeleteGroups(context.Background(), group) })
			select {
			case <-assigned:
			case <-ctx.Done():
				t.Fatal("consumer never assigned")
			}
			requireGroupType(t, ctx, producer, group, wantType)
			produce(t, ctx, producer, name, 0, 20)
			// Exercise both APIs in the same poll on a modern broker.
			idle := name + "-idle"
			if modern {
				commit(t, ctx, adm, idle, name, 0, 5)
				t.Cleanup(func() { _, _ = adm.DeleteGroups(ctx, idle) })
				requireGroupType(t, ctx, producer, idle, "classic")
			}
			client := monitor(t, cfg, true)
			snapshot, err := client.FetchClusterSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if modern {
				if got := snapshot.GroupSummaries[idle]; got.TotalLag != 15 || got.MemberCount != 0 {
					t.Fatalf("classic group alongside KIP-848: %+v", got)
				}
			}
			found := 0
			for _, offset := range snapshot.GroupOffsets {
				if offset.GroupID != group {
					continue
				}
				found++
				if offset.CommittedOffset != -1 || offset.Lag != -1 || offset.MemberID == "" {
					t.Errorf("uncommitted active partition=%+v", offset)
				}
			}
			if found != 2 {
				t.Fatalf("found %d assigned partitions, want 2", found)
			}
			consumer.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{
				name: {0: {Epoch: -1, Offset: 7}, 1: {Epoch: -1, Offset: 0}},
			}, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
				if err != nil {
					t.Errorf("commit failed: %v", err)
					return
				}
				for _, topic := range resp.Topics {
					for _, p := range topic.Partitions {
						if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
							t.Errorf("commit %s/%d: %v", topic.Topic, p.Partition, err)
						}
					}
				}
			})
			snapshot, err = client.FetchClusterSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got := snapshot.GroupSummaries[group]; got.TotalLag != 13 || got.MaxLag != 13 || got.MemberCount != 1 {
				t.Errorf("unexpected active group summary: %+v", got)
			}
			want := map[int32]struct{ commit, lag int64 }{0: {7, 13}, 1: {0, 0}}
			for _, offset := range snapshot.GroupOffsets {
				if offset.GroupID != group {
					continue
				}
				expected, ok := want[offset.Partition]
				if !ok || offset.Topic != name || offset.MemberID == "" || offset.CommittedOffset != expected.commit || offset.Lag != expected.lag {
					t.Errorf("unexpected committed partition: %+v", offset)
				}
				delete(want, offset.Partition)
			}
			if len(want) > 0 {
				t.Errorf("missing committed partitions: %v", want)
			}
		})
	}
}

func TestTransactionalIsolation(t *testing.T) {
	ctx, _, adm, cfg := setup(t)
	name := topic(t, ctx, adm, 1)
	tx, err := kgo.NewClient(kgo.SeedBrokers(cfg.BootstrapBrokers...), kgo.TransactionalID(name), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tx.Close)
	if err := tx.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	produce(t, ctx, tx, name, 0, 10)
	group := name + "-group"
	commit(t, ctx, adm, group, name, 0, 0)
	t.Cleanup(func() { _, _ = adm.DeleteGroups(context.Background(), group) })
	uncommitted := monitor(t, cfg, true)
	committedCfg := *cfg
	committedCfg.IsolationLevel = "read_committed"
	committed := monitor(t, &committedCfg, true)
	u, err := uncommitted.FetchClusterSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c, err := committed.FetchClusterSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if u.TopicPartitions[name][0].LatestOffset != 10 || c.TopicPartitions[name][0].LatestOffset != 0 {
		t.Fatalf("unexpected transaction bounds: high=%d stable=%d", u.TopicPartitions[name][0].LatestOffset, c.TopicPartitions[name][0].LatestOffset)
	}
	if err := tx.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	for {
		c, err = committed.FetchClusterSnapshot(waitCtx)
		if err != nil {
			t.Fatal(err)
		}
		if c.TopicPartitions[name][0].LatestOffset == 11 {
			break
		}
		select {
		case <-waitCtx.Done():
			t.Fatalf("stable offset=%d, want 11 after commit marker", c.TopicPartitions[name][0].LatestOffset)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestRetentionAndFilters(t *testing.T) {
	ctx, producer, adm, cfg := setup(t)
	name := topic(t, ctx, adm, 1)
	group := name + "-retention"
	produce(t, ctx, producer, name, 0, 100)
	commit(t, ctx, adm, group, name, 0, 20)
	t.Cleanup(func() { _, _ = adm.DeleteGroups(context.Background(), group) })
	deleted, err := adm.DeleteRecords(ctx, kadm.Offsets{name: {0: {Topic: name, Partition: 0, At: 60}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := deleted.Error(); err != nil {
		t.Fatal(err)
	}
	client := monitor(t, cfg, true)
	snapshot, err := client.FetchClusterSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.TopicPartitions[name][0].EarliestOffset != 60 || snapshot.GroupSummaries[group].TotalLag != 80 {
		t.Fatal("retention hid expired offset distance")
	}
	filteredCfg := config.DefaultConfig()
	filteredCfg.Clusters = []config.ClusterConfig{*cfg}
	filteredCfg.Clusters[0].GroupBlacklist = "^" + group + "$"
	filteredCfg.Clusters[0].TopicBlacklist = "^" + name + "$"
	if err := filteredCfg.ValidateAndCompile(); err != nil {
		t.Fatal(err)
	}
	filtered := monitor(t, &filteredCfg.Clusters[0], true)
	snapshot, err = filtered.FetchClusterSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := snapshot.TopicPartitions[name]; ok {
		t.Fatal("blacklisted topic exported")
	}
	if _, ok := snapshot.GroupSummaries[group]; ok {
		t.Fatal("blacklisted group exported")
	}
}
