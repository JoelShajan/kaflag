package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
	"github.com/JoelShajan/kaflag/internal/scaletest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestSuperscalePipeline(t *testing.T) {
	if os.Getenv("KAFLAG_SCALE_SYNTHETIC") != "true" {
		t.Skip("opt-in full-cardinality test")
	}
	p, err := scaletest.Load("../../tests/scale/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultConfig()
	cfg.Collector.TimeLagWindowSize = 60
	cfg.Collector.PollInterval = time.Minute
	c := testCollector(cfg, nil)
	c.estimator = NewTimeLagEstimator(60)
	c.runners = make(map[string]*ClusterRunner)
	partitions := 0
	for cluster := 1; cluster <= p.Clusters; cluster++ {
		name := fmt.Sprintf("scale-%d", cluster)
		layout := p.Layout(cluster, 40)
		for _, topic := range layout {
			partitions += topic.Partitions
		}
		step := 0
		client := &fakeClient{fetch: func(context.Context) (*kafka.ClusterSnapshot, error) {
			s := &kafka.ClusterSnapshot{ClusterName: name, IsUp: true, Timestamp: time.Now().Add(time.Duration(step-1) * 5 * time.Second), TopicPartitions: make(map[string]map[int32]kafka.PartitionOffset), GroupDescriptions: make(map[string]kafka.GroupDescription), GroupSummaries: make(map[string]kafka.GroupSummary), MonitoredTopicsCount: len(layout), MonitoredGroupsCount: 40}
			end := int64(1000 + step*100)
			step++
			for _, topic := range layout {
				bounds := make(map[int32]kafka.PartitionOffset, topic.Partitions)
				for partition := 0; partition < topic.Partitions; partition++ {
					id := int32(partition)
					bounds[id] = kafka.PartitionOffset{LatestOffset: end}
					s.GroupOffsets = append(s.GroupOffsets, kafka.GroupPartitionOffset{Topic: topic.Name, GroupID: topic.Group, Partition: id, CommittedOffset: end - 30, Lag: 30, MemberID: fmt.Sprintf("member-%d", partition%10), ClientID: "scale", ClientHost: "local"})
				}
				s.TopicPartitions[topic.Name] = bounds
				summary := s.GroupSummaries[topic.Group]
				summary.GroupID, summary.State, summary.MemberCount, summary.MaxLag = topic.Group, "Stable", 10, 30
				summary.TotalLag += int64(30 * topic.Partitions)
				s.GroupSummaries[topic.Group] = summary
			}
			return s, nil
		}}
		c.runners[name] = &ClusterRunner{cfg: &config.ClusterConfig{Name: name}, client: client}
	}
	registry := prometheus.NewRegistry()
	registry.MustRegister(c)
	server := httptest.NewServer(promhttp.HandlerFor(registry, promhttp.HandlerOpts{DisableCompression: true}))
	defer server.Close()
	var builds, scrapes []float64
	var bytes int64
	for round := 0; round < 3; round++ {
		start := time.Now()
		var wg sync.WaitGroup
		for _, runner := range c.runners {
			wg.Add(1)
			go func(r *ClusterRunner) { defer wg.Done(); c.poll(context.Background(), r) }(runner)
		}
		wg.Wait()
		builds = append(builds, float64(time.Since(start).Microseconds())/1000)
		start = time.Now()
		resp, err := server.Client().Get(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		bytes, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("scrape status=%d error=%v", resp.StatusCode, err)
		}
		scrapes = append(scrapes, float64(time.Since(start).Microseconds())/1000)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	samples := 0
	for _, family := range families {
		samples += len(family.Metric)
		if family.GetName() == "kafka_consumergroup_group_lag" {
			if len(family.Metric) != partitions {
				t.Fatalf("missing offsets: %d", len(family.Metric))
			}
			for _, m := range family.Metric {
				if m.Gauge.GetValue() != 30 {
					t.Fatal("incorrect lag")
				}
			}
		}
	}
	want := 5*partitions + 4*200 + p.Topics + 6*p.Clusters
	if samples != want {
		t.Fatalf("samples=%d want=%d", samples, want)
	}
	families = nil
	runtime.GC()
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	runtime.KeepAlive(c)
	stats := map[string]any{"kind": "generated_snapshot_pipeline", "topics": p.Topics, "partitions": partitions, "groups": 200, "represented_consumer_labels": 2000, "samples": samples, "poll_prepare_ms": builds, "http_scrape_ms": scrapes, "http_bytes": bytes, "heap_bytes": memory.HeapAlloc, "total_alloc_bytes": memory.TotalAlloc, "gc_cycles": memory.NumGC}
	if data, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 1 && (fields[0] == "VmRSS:" || fields[0] == "VmHWM:") {
				value, _ := strconv.ParseInt(fields[1], 10, 64)
				stats[fields[0]] = value * 1024
			}
		}
	}
	encoded, _ := json.Marshal(stats)
	t.Log(string(encoded))
}
