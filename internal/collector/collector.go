package collector

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
	"github.com/JoelShajan/kaflag/internal/otel"

	"github.com/prometheus/client_golang/prometheus"
)

type snapshotClient interface {
	FetchClusterSnapshot(context.Context) (*kafka.ClusterSnapshot, error)
	Close()
}

type ClusterRunner struct {
	cfg          *config.ClusterConfig
	client       snapshotClient
	mu           sync.RWMutex
	lastSnapshot *kafka.ClusterSnapshot
	metrics      []prometheus.Metric
	errorCount   float64
	labels       []string
}

type Collector struct {
	cfg        *config.Config
	logger     *slog.Logger
	desc       *MetricDescriptors
	runners    map[string]*ClusterRunner
	estimator  *TimeLagEstimator
	otlpPusher *otel.Pusher
	lifecycle  sync.Mutex
	cancel     context.CancelFunc
	stopped    bool
	wg         sync.WaitGroup
}

func NewCollector(cfg *config.Config, logger *slog.Logger) (*Collector, error) {
	labelSet := make(map[string]bool)
	for _, cluster := range cfg.Clusters {
		for key := range cluster.Labels {
			labelSet[key] = true
		}
	}
	labels := make([]string, 0, len(labelSet))
	for key := range labelSet {
		labels = append(labels, key)
	}
	sort.Strings(labels)
	c := &Collector{cfg: cfg, logger: logger, desc: NewMetricDescriptors(labels...), runners: make(map[string]*ClusterRunner), estimator: NewTimeLagEstimator(cfg.Collector.TimeLagWindowSize)}
	for i := range cfg.Clusters {
		cluster := &cfg.Clusters[i]
		client, err := kafka.NewClient(cluster, logger, cfg.Collector.EnableKIP848)
		if err != nil {
			c.Stop()
			return nil, fmt.Errorf("creating client for %q: %w", cluster.Name, err)
		}
		runner := &ClusterRunner{cfg: cluster, client: client}
		for _, key := range labels {
			runner.labels = append(runner.labels, cluster.Labels[key])
		}
		c.runners[cluster.Name] = runner
	}
	if cfg.OTLP.Enabled {
		pusher, err := otel.NewPusher(&cfg.OTLP, logger)
		if err != nil {
			c.Stop()
			return nil, err
		}
		c.otlpPusher = pusher
	}
	return c, nil
}

func (c *Collector) StartBackgroundPoller(parent context.Context) {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.stopped || c.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel
	for _, runner := range c.runners {
		c.wg.Add(1)
		go func(r *ClusterRunner) {
			defer c.wg.Done()
			ticker := time.NewTicker(c.cfg.Collector.PollInterval)
			defer ticker.Stop()
			for ctx.Err() == nil {
				c.poll(ctx, r)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}(runner)
	}
}

func (c *Collector) Stop() {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.stopped {
		return
	}
	c.stopped = true
	if c.cancel != nil {
		c.cancel()
	}
	c.wg.Wait()
	if c.otlpPusher != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.otlpPusher.Shutdown(ctx); err != nil {
			c.logger.Error("OTLP shutdown failed", "err", err)
		}
	}
	for _, runner := range c.runners {
		runner.client.Close()
	}
}

func (c *Collector) fresh(snapshot *kafka.ClusterSnapshot) bool {
	return snapshot != nil && snapshot.IsUp && time.Since(snapshot.Timestamp) <= 2*c.cfg.Collector.PollInterval+c.cfg.Collector.ScrapeTimeout
}

func (c *Collector) IsHealthy() bool {
	if len(c.runners) == 0 {
		return false
	}
	for _, runner := range c.runners {
		runner.mu.RLock()
		fresh := c.fresh(runner.lastSnapshot)
		runner.mu.RUnlock()
		if !fresh {
			return false
		}
	}
	return true
}

func (c *Collector) poll(ctx context.Context, r *ClusterRunner) {
	pollCtx, cancel := context.WithTimeout(ctx, c.cfg.Collector.ScrapeTimeout)
	defer cancel()
	snapshot, err := r.client.FetchClusterSnapshot(pollCtx)
	// A shutdown cancels the worker. Keep the previous snapshot available
	// to draining scrapes. A timeout on pollCtx alone is still a failed poll.
	if ctx.Err() != nil {
		return
	}
	if snapshot == nil {
		snapshot = &kafka.ClusterSnapshot{ClusterName: r.cfg.Name, Timestamp: time.Now()}
	}
	snapshot.ValidUntil = snapshot.Timestamp.Add(2*c.cfg.Collector.PollInterval + c.cfg.Collector.ScrapeTimeout)
	snapshot.Labels = r.cfg.Labels
	snapshot.TimeLagEnabled = c.cfg.Collector.InterpolateTimeLag
	if err != nil {
		snapshot.IsUp = false
		c.logger.Error("Kafka poll failed", "cluster", r.cfg.Name, "err", err)
	} else if c.cfg.Collector.InterpolateTimeLag {
		c.estimator.Prune(r.cfg.Name, func(topic string, partition int32) bool {
			_, ok := snapshot.TopicPartitions[topic][partition]
			return ok
		})
		for topic, partitions := range snapshot.TopicPartitions {
			for partition, po := range partitions {
				c.estimator.RecordLatestOffset(r.cfg.Name, topic, partition, po.LatestOffset, snapshot.Timestamp)
			}
		}
		for i := range snapshot.GroupOffsets {
			offset := &snapshot.GroupOffsets[i]
			offset.LagSeconds = math.NaN()
			if po, ok := snapshot.TopicPartitions[offset.Topic][offset.Partition]; ok {
				offset.LagSeconds = c.estimator.EstimateLag(r.cfg.Name, offset.Topic, offset.Partition, offset.CommittedOffset, po.LatestOffset, snapshot.Timestamp)
			}
			summary := snapshot.GroupSummaries[offset.GroupID]
			summary.MaxLagSeconds = math.Max(summary.MaxLagSeconds, offset.LagSeconds)
			snapshot.GroupSummaries[offset.GroupID] = summary
		}
	}
	metrics := c.snapshotMetrics(r, snapshot)
	r.mu.Lock()
	if err != nil {
		r.errorCount++
	}
	r.lastSnapshot, r.metrics = snapshot, metrics
	r.mu.Unlock()
	if c.otlpPusher != nil {
		c.otlpPusher.UpdateSnapshot(snapshot)
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) { c.desc.Describe(ch) }

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	for _, r := range c.runners {
		r.mu.RLock()
		snapshot, metrics, errors := r.lastSnapshot, r.metrics, r.errorCount
		r.mu.RUnlock()
		labels := append([]string{r.cfg.Name}, r.labels...)
		ch <- prometheus.MustNewConstMetric(c.desc.ScrapeErrorsTotal, prometheus.CounterValue, errors, labels...)
		up := 0.0
		if c.fresh(snapshot) {
			up = 1
		}
		ch <- prometheus.MustNewConstMetric(c.desc.ClusterUp, prometheus.GaugeValue, up, labels...)
		if up == 0 {
			continue
		}
		for _, m := range metrics {
			ch <- m
		}
	}
}

func (c *Collector) snapshotMetrics(r *ClusterRunner, snapshot *kafka.ClusterSnapshot) []prometheus.Metric {
	if !snapshot.IsUp {
		return nil
	}
	partitionCount := 0
	for _, partitions := range snapshot.TopicPartitions {
		partitionCount += len(partitions)
	}
	metrics := make([]prometheus.Metric, 0, 4+2*partitionCount+4*len(snapshot.GroupSummaries)+4*len(snapshot.GroupOffsets))
	emit := func(desc *prometheus.Desc, value float64, labels ...string) {
		labels = append(labels, r.labels...)
		metrics = append(metrics, prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value, labels...))
	}
	cluster := r.cfg.Name
	d := c.desc
	emit(d.ScrapeDuration, snapshot.Duration.Seconds(), cluster)
	emit(d.PollTimeMs, float64(snapshot.Duration)/float64(time.Millisecond), cluster)
	emit(d.MonitoredGroupsCount, float64(snapshot.MonitoredGroupsCount), cluster)
	emit(d.MonitoredTopicsCount, float64(snapshot.MonitoredTopicsCount), cluster)
	for topic, partitions := range snapshot.TopicPartitions {
		for partition, bound := range partitions {
			part := strconv.FormatInt(int64(partition), 10)
			emit(d.PartitionLatest, kafka.OffsetValue(bound.LatestOffset), cluster, topic, part)
			emit(d.PartitionEarliest, kafka.OffsetValue(bound.EarliestOffset), cluster, topic, part)
		}
	}
	for _, summary := range snapshot.GroupSummaries {
		simple := strconv.FormatBool(summary.IsSimpleConsumer)
		emit(d.GroupMaxLag, kafka.OffsetValue(summary.MaxLag), cluster, summary.GroupID, simple)
		if c.cfg.Collector.InterpolateTimeLag {
			emit(d.GroupMaxLagSeconds, summary.MaxLagSeconds, cluster, summary.GroupID, simple)
		}
		emit(d.GroupSumLag, kafka.OffsetValue(summary.TotalLag), cluster, summary.GroupID)
		emit(d.GroupMembersCount, float64(summary.MemberCount), cluster, summary.GroupID, summary.State)
	}
	topicSums := make(map[struct{ group, topic string }]int64)
	for _, offset := range snapshot.GroupOffsets {
		key := struct{ group, topic string }{offset.GroupID, offset.Topic}
		if offset.Lag < 0 || topicSums[key] < 0 {
			topicSums[key] = -1
		} else {
			topicSums[key] += offset.Lag
		}
		labels := []string{cluster, offset.GroupID, offset.Topic, strconv.FormatInt(int64(offset.Partition), 10), offset.ClientHost, offset.MemberID, offset.ClientID}
		emit(d.GroupOffset, kafka.OffsetValue(offset.CommittedOffset), labels...)
		emit(d.GroupLag, kafka.OffsetValue(offset.Lag), labels...)
		if c.cfg.Collector.InterpolateTimeLag {
			emit(d.GroupLagSeconds, offset.LagSeconds, labels...)
		}
	}
	for key, lag := range topicSums {
		emit(d.GroupTopicSumLag, kafka.OffsetValue(lag), cluster, key.group, key.topic)
	}
	return metrics
}
