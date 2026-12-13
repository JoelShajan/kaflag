package collector

import (
	"context"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"

	dto "github.com/prometheus/client_model/go"
)

func TestPrometheusMetricContract(t *testing.T) {
	now := time.Now()
	s := &kafka.ClusterSnapshot{
		ClusterName: "test", Timestamp: now, IsUp: true, Duration: 125 * time.Millisecond,
		MonitoredGroupsCount: 2, MonitoredTopicsCount: 1,
		TopicPartitions: map[string]map[int32]kafka.PartitionOffset{
			"orders": {
				0: {EarliestOffset: 8, LatestOffset: 80},
				1: {EarliestOffset: 3, LatestOffset: 24},
				2: {EarliestOffset: 0, LatestOffset: 16},
			},
		},
		GroupOffsets: []kafka.GroupPartitionOffset{
			{GroupID: "billing", Topic: "orders", Partition: 0, CommittedOffset: 64, Lag: 16, ClientHost: "worker", MemberID: "m1", ClientID: "c1"},
			{GroupID: "billing", Topic: "orders", Partition: 1, CommittedOffset: 20, Lag: 4, ClientHost: "worker", MemberID: "m1", ClientID: "c1"},
			{GroupID: "billing", Topic: "orders", Partition: 2, CommittedOffset: 16, Lag: 0, ClientHost: "worker", MemberID: "m1", ClientID: "c1"},
			{GroupID: "audit", Topic: "orders", Partition: 2, CommittedOffset: 11, Lag: 5},
		},
		GroupSummaries: map[string]kafka.GroupSummary{
			"billing": {GroupID: "billing", State: "Stable", MemberCount: 1, TotalLag: 20, MaxLag: 16},
			"audit":   {GroupID: "audit", State: "Empty", IsSimpleConsumer: true, TotalLag: 5, MaxLag: 5},
		},
	}
	c := testCollector(config.DefaultConfig(), &fakeClient{
		fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return s, nil },
	})
	// The second partition has less lag in offsets but more lag in seconds.
	// Partition 2 has no history, so only the caught-up group has a known delay.
	c.estimator.RecordLatestOffset("test", "orders", 0, 48, now.Add(-8*time.Second))
	c.estimator.RecordLatestOffset("test", "orders", 1, 16, now.Add(-12*time.Second))
	c.poll(context.Background(), c.runners["test"])
	got := gather(t, c)

	type labels = map[string]string
	type sample struct {
		labels labels
		value  float64
	}
	cluster := labels{"cluster_name": "test"}
	partition := func(p string) labels {
		return labels{"cluster_name": "test", "topic": "orders", "partition": p}
	}
	active := func(p string) labels {
		return labels{"cluster_name": "test", "topic": "orders", "partition": p, "group": "billing",
			"member_host": "worker", "consumer_id": "m1", "client_id": "c1"}
	}
	idle := labels{"cluster_name": "test", "topic": "orders", "partition": "2", "group": "audit",
		"member_host": "", "consumer_id": "", "client_id": ""}
	billingMax := labels{"cluster_name": "test", "group": "billing", "is_simple_consumer": "false"}
	auditMax := labels{"cluster_name": "test", "group": "audit", "is_simple_consumer": "true"}
	want := map[string][]sample{
		"kafka_partition_earliest_offset":           {{partition("0"), 8}, {partition("1"), 3}, {partition("2"), 0}},
		"kafka_partition_latest_offset":             {{partition("0"), 80}, {partition("1"), 24}, {partition("2"), 16}},
		"kafka_consumergroup_group_offset":          {{active("0"), 64}, {active("1"), 20}, {active("2"), 16}, {idle, 11}},
		"kafka_consumergroup_group_lag":             {{active("0"), 16}, {active("1"), 4}, {active("2"), 0}, {idle, 5}},
		"kafka_consumergroup_group_lag_seconds":     {{active("0"), 4}, {active("1"), 6}, {active("2"), 0}, {idle, math.NaN()}},
		"kafka_consumergroup_group_max_lag":         {{billingMax, 16}, {auditMax, 5}},
		"kafka_consumergroup_group_max_lag_seconds": {{billingMax, 6}, {auditMax, math.NaN()}},
		"kafka_consumergroup_group_sum_lag": {
			{labels{"cluster_name": "test", "group": "billing"}, 20},
			{labels{"cluster_name": "test", "group": "audit"}, 5},
		},
		"kafka_consumergroup_group_topic_sum_lag": {
			{labels{"cluster_name": "test", "group": "billing", "topic": "orders"}, 20},
			{labels{"cluster_name": "test", "group": "audit", "topic": "orders"}, 5},
		},
		"kafka_consumergroup_members_count": {
			{labels{"cluster_name": "test", "group": "billing", "state": "Stable"}, 1},
			{labels{"cluster_name": "test", "group": "audit", "state": "Empty"}, 0},
		},
		"kafka_consumergroup_poll_time_ms": {{cluster, 125}},
		"kaflag_scrape_duration_seconds":   {{cluster, 0.125}},
		"kaflag_cluster_up":                {{cluster, 1}},
		"kaflag_scrape_errors_total":       {{cluster, 0}},
		"kaflag_groups_monitored":          {{cluster, 2}},
		"kaflag_topics_monitored":          {{cluster, 1}},
	}
	if len(got) != len(want) {
		t.Errorf("got %d metric families, want %d", len(got), len(want))
	}
	for name, samples := range want {
		t.Run(name, func(t *testing.T) {
			family := got[name]
			kind := dto.MetricType_GAUGE
			if name == "kaflag_scrape_errors_total" {
				kind = dto.MetricType_COUNTER
			}
			if family == nil || family.GetType() != kind || len(family.Metric) != len(samples) {
				t.Fatalf("expected %d %s samples, got %v", len(samples), kind, family)
			}
			for _, metric := range family.Metric {
				keys := labels{}
				for _, pair := range metric.Label {
					keys[pair.GetName()] = pair.GetValue()
				}
				value := metric.GetGauge().GetValue()
				if kind == dto.MetricType_COUNTER {
					value = metric.GetCounter().GetValue()
				}
				matched := false
				for _, expected := range samples {
					if maps.Equal(keys, expected.labels) {
						matched = true
						if value != expected.value && !(math.IsNaN(value) && math.IsNaN(expected.value)) {
							t.Errorf("%v = %v, want %v", keys, value, expected.value)
						}
						break
					}
				}
				if !matched {
					t.Errorf("unexpected labels %v", keys)
				}
			}
		})
	}
}

func TestPartialCommitsProduceUnknownSums(t *testing.T) {
	s := testSnapshot()
	s.TopicPartitions["orders"][1] = kafka.PartitionOffset{LatestOffset: 10}
	s.GroupOffsets = append(s.GroupOffsets, kafka.GroupPartitionOffset{
		GroupID: "group", Topic: "orders", Partition: 1, CommittedOffset: -1, Lag: -1,
	})
	s.GroupSummaries["group"] = kafka.GroupSummary{GroupID: "group", TotalLag: -1, MaxLag: -1}
	c := testCollector(config.DefaultConfig(), &fakeClient{
		fetch: func(context.Context) (*kafka.ClusterSnapshot, error) { return s, nil },
	})
	c.poll(context.Background(), c.runners["test"])
	families := gather(t, c)
	for _, name := range []string{"kafka_consumergroup_group_sum_lag", "kafka_consumergroup_group_topic_sum_lag"} {
		f := families[name]
		if len(f.GetMetric()) != 1 || !math.IsNaN(f.Metric[0].GetGauge().GetValue()) {
			t.Errorf("%s must report NaN when a partition has no commit", name)
		}
	}
}
