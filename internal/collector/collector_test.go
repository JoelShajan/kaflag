package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type fakeClient struct {
	fetch  func(context.Context) (*kafka.ClusterSnapshot, error)
	closed atomic.Int32
}

func (f *fakeClient) FetchClusterSnapshot(ctx context.Context) (*kafka.ClusterSnapshot, error) {
	return f.fetch(ctx)
}
func (f *fakeClient) Close() { f.closed.Add(1) }

func testSnapshot() *kafka.ClusterSnapshot {
	return &kafka.ClusterSnapshot{
		ClusterName: "test", Timestamp: time.Now(), IsUp: true,
		TopicPartitions:      map[string]map[int32]kafka.PartitionOffset{"orders": {0: {LatestOffset: 100}}},
		GroupOffsets:         []kafka.GroupPartitionOffset{{GroupID: "group", Topic: "orders", CommittedOffset: 70, Lag: 30}},
		GroupSummaries:       map[string]kafka.GroupSummary{"group": {GroupID: "group", State: "Empty", TotalLag: 30, MaxLag: 30, IsSimpleConsumer: true}},
		MonitoredGroupsCount: 1, MonitoredTopicsCount: 1,
	}
}

func testCollector(cfg *config.Config, client snapshotClient) *Collector {
	return &Collector{cfg: cfg, logger: slog.New(slog.NewTextHandler(io.Discard, nil)), desc: NewMetricDescriptors(), estimator: NewTimeLagEstimator(10), runners: map[string]*ClusterRunner{"test": {cfg: &config.ClusterConfig{Name: "test"}, client: client}}}
}

func gather(t *testing.T, c *Collector) map[string]*dto.MetricFamily {
	t.Helper()
	registry := prometheus.NewPedanticRegistry()
	if err := registry.Register(c); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]*dto.MetricFamily)
	for _, family := range families {
		result[family.GetName()] = family
	}
	return result
}

func TestFailedPollClearsCachedMetrics(t *testing.T) {
	fake := &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return testSnapshot(), nil }}
	c := testCollector(config.DefaultConfig(), fake)
	c.poll(context.Background(), c.runners["test"])
	families := gather(t, c)
	if got := families["kafka_consumergroup_group_lag"].Metric[0].Gauge.GetValue(); got != 30 {
		t.Fatalf("lag=%v", got)
	}
	if !math.IsNaN(families["kafka_consumergroup_group_lag_seconds"].Metric[0].Gauge.GetValue()) {
		t.Fatal("cold history did not yield NaN")
	}
	fake.fetch = func(context.Context) (*kafka.ClusterSnapshot, error) { return nil, errors.New("broker unavailable") }
	c.poll(context.Background(), c.runners["test"])
	families = gather(t, c)
	if families["kaflag_cluster_up"].Metric[0].Gauge.GetValue() != 0 || families["kaflag_scrape_errors_total"].Metric[0].Counter.GetValue() != 1 {
		t.Fatal("failure not reported")
	}
	for name := range families {
		if name != "kaflag_cluster_up" && name != "kaflag_scrape_errors_total" {
			t.Errorf("failed poll retained %s", name)
		}
	}
}

func TestShutdownKeepsLastSuccessfulPoll(t *testing.T) {
	fake := &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return testSnapshot(), nil }}
	c := testCollector(config.DefaultConfig(), fake)
	runner := c.runners["test"]
	c.poll(t.Context(), runner)
	last := runner.lastSnapshot

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	fake.fetch = func(pollCtx context.Context) (*kafka.ClusterSnapshot, error) {
		stop()
		return nil, fmt.Errorf("fetch offsets: %w", pollCtx.Err())
	}
	c.poll(ctx, runner)
	if runner.lastSnapshot != last || runner.errorCount != 0 || !c.IsHealthy() {
		t.Fatal("shutdown replaced the last successful snapshot or counted a poll error")
	}
	lag := gather(t, c)["kafka_consumergroup_group_lag"]
	if lag == nil || lag.Metric[0].Gauge.GetValue() != 30 {
		t.Fatal("the final scrape lost the previous lag value")
	}
}

func TestPollDeadlineCountsAsFailure(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Collector.ScrapeTimeout = time.Millisecond
	c := testCollector(cfg, &fakeClient{fetch: func(ctx context.Context) (*kafka.ClusterSnapshot, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}})
	runner := c.runners["test"]
	c.poll(t.Context(), runner)
	if runner.errorCount != 1 || runner.lastSnapshot == nil || runner.lastSnapshot.IsUp {
		t.Fatal("a poll that exceeded its own deadline must count as a failure")
	}
}

func TestMissingBoundsDoNotMeanCaughtUp(t *testing.T) {
	s := testSnapshot()
	s.TopicPartitions = nil
	s.GroupOffsets[0].Lag = -1
	s.GroupSummaries["group"] = kafka.GroupSummary{GroupID: "group", MaxLag: -1, TotalLag: -1}
	c := testCollector(config.DefaultConfig(), &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return s, nil }})
	c.poll(context.Background(), c.runners["test"])
	families := gather(t, c)
	for _, suffix := range []string{"lag", "lag_seconds", "max_lag", "max_lag_seconds", "sum_lag", "topic_sum_lag"} {
		f := families["kafka_consumergroup_group_"+suffix]
		if f == nil || len(f.Metric) != 1 || !math.IsNaN(f.Metric[0].Gauge.GetValue()) {
			t.Errorf("expected unknown %s, got %v", suffix, f)
		}
	}
	if got := families["kafka_consumergroup_group_offset"].Metric[0].Gauge.GetValue(); got != 70 {
		t.Errorf("lost known commit: %v", got)
	}
}

func TestReadinessFreshnessAndTimeLagFlag(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Collector.InterpolateTimeLag = false
	fake := &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return testSnapshot(), nil }}
	c := testCollector(cfg, fake)
	if c.IsHealthy() {
		t.Fatal("ready before first poll")
	}
	c.poll(context.Background(), c.runners["test"])
	if !c.IsHealthy() {
		t.Fatal("not ready after successful poll")
	}
	if gather(t, c)["kafka_consumergroup_group_lag_seconds"] != nil || len(c.estimator.timelines) != 0 {
		t.Fatal("disabled time lag still computed")
	}
	c.runners["test"].lastSnapshot.Timestamp = time.Now().Add(-time.Hour)
	if c.IsHealthy() {
		t.Fatal("stale data remained ready")
	}
	if gather(t, c)["kafka_consumergroup_group_lag"] != nil {
		t.Fatal("stale lag still exported")
	}
}

func TestWorkersIndependentAndStopIdempotent(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Collector.PollInterval = 10 * time.Millisecond
	cfg.Collector.ScrapeTimeout = time.Second
	fast := &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return testSnapshot(), nil }}
	slow := &fakeClient{fetch: func(ctx context.Context) (*kafka.ClusterSnapshot, error) { <-ctx.Done(); return nil, ctx.Err() }}
	c := testCollector(cfg, fast)
	t.Cleanup(c.Stop)
	c.runners["slow"] = &ClusterRunner{cfg: &config.ClusterConfig{Name: "slow"}, client: slow}
	c.StartBackgroundPoller(context.Background())
	deadline := time.After(time.Second)
	for {
		c.runners["test"].mu.RLock()
		ready := c.runners["test"].lastSnapshot != nil
		c.runners["test"].mu.RUnlock()
		if ready {
			break
		}
		select {
		case <-deadline:
			t.Fatal("healthy worker blocked by slow cluster")
		case <-time.After(time.Millisecond):
		}
	}
	if c.IsHealthy() {
		t.Fatal("partial success must not make all clusters ready")
	}
	c.Stop()
	c.Stop()
	if fast.closed.Load() != 1 || slow.closed.Load() != 1 {
		t.Fatal("clients closed more than once")
	}
}

func BenchmarkCachedCollect(b *testing.B) {
	for _, partitions := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprint(partitions), func(b *testing.B) {
			c := testCollector(config.DefaultConfig(), &fakeClient{})
			snapshot := testSnapshot()
			snapshot.GroupOffsets = make([]kafka.GroupPartitionOffset, partitions)
			for i := range snapshot.GroupOffsets {
				snapshot.GroupOffsets[i] = kafka.GroupPartitionOffset{GroupID: "group", Topic: "orders", Partition: int32(i), CommittedOffset: 70, Lag: 30}
			}
			r := c.runners["test"]
			r.lastSnapshot, r.metrics = snapshot, c.snapshotMetrics(r, snapshot)
			ch := make(chan prometheus.Metric, len(r.metrics)+2)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.Collect(ch)
				for len(ch) > 0 {
					<-ch
				}
			}
		})
	}
}
