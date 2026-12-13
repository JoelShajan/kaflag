//go:build integration && accuracy

package integration

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func sampleLabels(sample *dto.Metric) map[string]string {
	labels := make(map[string]string, len(sample.Label))
	for _, pair := range sample.Label {
		labels[pair.GetName()] = pair.GetValue()
	}
	return labels
}

// Check each partition. A correct total can hide stale commits or errors of opposite signs.
func checkMetrics(ctx context.Context, topic, group string, commits, ends, lags []int64, active bool) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:8000/metrics", nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("scrape: %s", resp.Status)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return 0, err
	}
	seconds := math.NaN()
	const prefix = "kafka_consumergroup_group_"
	const latest = "kafka_partition_latest_offset"
	for metric, want := range map[string][]int64{
		latest: ends, prefix + "offset": commits, prefix + "lag": lags, prefix + "lag_seconds": nil,
	} {
		seen := make(map[int]bool)
		for _, sample := range families[metric].GetMetric() {
			labels := sampleLabels(sample)
			if labels["cluster_name"] != "local" || labels["topic"] != topic || (metric != latest && labels["group"] != group) {
				continue
			}
			p, err := strconv.Atoi(labels["partition"])
			if err != nil || p < 0 || p >= len(ends) || seen[p] || sample.Gauge == nil {
				return 0, fmt.Errorf("invalid or duplicate %s sample %v", metric, labels)
			}
			seen[p] = true
			if metric != latest && (labels["consumer_id"] != "") != active {
				return 0, fmt.Errorf("%s partition %d: unexpected consumer ID %q", metric, p, labels["consumer_id"])
			}
			got := sample.Gauge.GetValue()
			if metric == prefix+"lag_seconds" {
				if p == 0 {
					seconds = got
				}
				if lags[p] == 0 && got != 0 {
					return 0, fmt.Errorf("partition %d caught up with time lag %v", p, got)
				}
			} else if got != float64(want[p]) {
				return 0, fmt.Errorf("%s partition %d: got %v want %d", metric, p, got, want[p])
			}
		}
		if len(seen) != len(ends) {
			return 0, fmt.Errorf("%s: got %d partitions, want %d", metric, len(seen), len(ends))
		}
	}
	var total int64
	for _, lag := range lags {
		total += lag
	}
	for suffix, expected := range map[string]int64{"sum_lag": total, "topic_sum_lag": total, "max_lag": slices.Max(lags)} {
		name := prefix + suffix
		matches := 0
		for _, sample := range families[name].GetMetric() {
			labels := sampleLabels(sample)
			if labels["cluster_name"] != "local" || labels["group"] != group || (suffix == "topic_sum_lag" && labels["topic"] != topic) {
				continue
			}
			matches++
			if sample.Gauge == nil || sample.Gauge.GetValue() != float64(expected) {
				return 0, fmt.Errorf("%s: got %v want %d", name, sample.Gauge, expected)
			}
		}
		if matches != 1 {
			return 0, fmt.Errorf("%s: got %d samples, want 1", name, matches)
		}
	}
	return seconds, nil
}

func verifyBroker(t *testing.T, ctx context.Context, adm *kadm.Client, topic, group string, commits, ends []int64) {
	t.Helper()
	offsets, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if err := offsets.Error(); err != nil {
		t.Fatal(err)
	}
	bounds, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := bounds.Error(); err != nil {
		t.Fatal(err)
	}
	for i, expected := range commits {
		c, ok := offsets[topic][int32(i)]
		end, found := bounds[topic][int32(i)]
		if !ok || !found || c.At != expected || end.Offset != ends[i] {
			t.Fatalf("broker %s/%d commit=%d end=%d, want %d/%d", topic, i, c.At, end.Offset, expected, ends[i])
		}
	}
}

func verifyStage(t *testing.T, ctx context.Context, adm *kadm.Client, topic, group, stage string, commits, ends []int64, burst time.Time) {
	t.Helper()
	verifyBroker(t, ctx, adm, topic, group, commits, ends)
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	lags := make([]int64, len(ends))
	for i, end := range ends {
		lags[i] = max(0, end-commits[i])
	}
	for {
		scrape, stop := context.WithTimeout(ctx, 4*time.Second)
		seconds, err := checkMetrics(scrape, topic, group, commits, ends, lags, stage == "active")
		stop()
		if err == nil {
			t.Logf("%s commits=%v ends=%v lag=%v partition0_seconds=%.3f", stage, commits, ends, lags, seconds)
			if !burst.IsZero() {
				// Allow half a 3s poll of interpolation error, one cached
				// poll of staleness and 0.5s of scheduling jitter.
				age := time.Since(burst).Seconds()
				if math.IsNaN(seconds) || seconds < age-5 || seconds > age+2 {
					t.Fatalf("burst estimate %.3fs outside [%.3f, %.3f]", seconds, age-5, age+2)
				}
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s failed to converge: %v", stage, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	verifyBroker(t, ctx, adm, topic, group, commits, ends)
}

func TestLagAccuracy(t *testing.T) {
	t.Run("idle", func(t *testing.T) {
		ctx, producer, adm, _ := setup(t)
		name := topic(t, ctx, adm, 3)
		group := name + "-idle"
		t.Cleanup(func() { _, _ = adm.DeleteGroups(ctx, group) })
		ends := []int64{100, 40, 20}
		for p, count := range ends {
			produce(t, ctx, producer, name, int32(p), int(count))
		}
		for _, tc := range []struct {
			stage   string
			commits []int64
		}{
			{"initial", []int64{30, 33, 20}}, {"reset", []int64{10, 0, 15}},
			{"caught", []int64{100, 40, 20}}, {"ahead", []int64{105, 42, 21}},
			{"burst", []int64{150, 40, 20}},
		} {
			var burst time.Time
			if tc.stage == "burst" {
				burst = time.Now()
				produce(t, ctx, producer, name, 0, 100)
				ends[0] += 100
			}
			for p, offset := range tc.commits {
				commit(t, ctx, adm, group, name, int32(p), offset)
			}
			if !burst.IsZero() {
				// Allow two polls to observe the burst before checking its midpoint.
				select {
				case <-time.After(8 * time.Second):
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			verifyStage(t, ctx, adm, name, group, tc.stage, tc.commits, ends, burst)
		}
	})
	t.Run("active", func(t *testing.T) {
		ctx, producer, adm, cfg := setup(t)
		ends := []int64{41167, 41167, 41167, 41167, 41166, 41166}
		commits := []int64{39134, 40000, 38933, 38933, 40000, 40000}
		name := topic(t, ctx, adm, int32(len(ends)))
		group := name + "-active"
		t.Cleanup(func() { _, _ = adm.DeleteGroups(ctx, group) })
		for p, end := range ends {
			produce(t, ctx, producer, name, int32(p), int(end))
			commit(t, ctx, adm, group, name, int32(p), commits[p])
		}
		// Join with the seeded offsets and keep the member assigned without
		// moving the commits while all four exporters take their snapshots.
		consumer, err := kgo.NewClient(kgo.SeedBrokers(cfg.BootstrapBrokers...), kgo.ConsumerGroup(group),
			kgo.Balancers(kgo.RoundRobinBalancer()), kgo.ConsumeTopics(name), kgo.DisableAutoCommit())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(consumer.Close)
		seen := make([]bool, len(ends))
		for slices.Contains(seen, false) {
			fetches := consumer.PollFetches(ctx)
			if err := fetches.Err(); err != nil {
				t.Fatal(err)
			}
			fetches.EachRecord(func(r *kgo.Record) { seen[r.Partition] = true })
		}
		requireGroupType(t, ctx, producer, group, "classic")
		verifyStage(t, ctx, adm, name, group, "active", commits, ends, time.Time{})
	})
}
