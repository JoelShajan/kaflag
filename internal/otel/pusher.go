package otel

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

type Pusher struct {
	logger   *slog.Logger
	meterPrv *sdkmetric.MeterProvider
	mu       sync.RWMutex
	data     map[string]*kafka.ClusterSnapshot
}

func NewPusher(cfg *config.OTLPConfig, logger *slog.Logger) (*Pusher, error) {
	if !cfg.Enabled {
		return nil, nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	// Direct callers may omit the limit. YAML is validated before startup.
	settings := *cfg
	if settings.CardinalityLimit == 0 {
		settings.CardinalityLimit = config.DefaultOTLPCardinalityLimit
	}
	if err := settings.ValidateCardinalityLimit(); err != nil {
		return nil, err
	}
	limit := settings.CardinalityLimit
	ctx := context.Background()
	var exporter sdkmetric.Exporter
	var err error
	if cfg.Protocol == "grpc" {
		opts := []otlpmetricgrpc.Option{otlpmetricgrpc.WithEndpoint(cfg.Endpoint), otlpmetricgrpc.WithHeaders(cfg.Headers)}
		if cfg.Insecure {
			opts = append(opts, otlpmetricgrpc.WithInsecure())
		}
		exporter, err = otlpmetricgrpc.New(ctx, opts...)
	} else {
		opts := []otlpmetrichttp.Option{otlpmetrichttp.WithEndpoint(cfg.Endpoint), otlpmetrichttp.WithHeaders(cfg.Headers)}
		if cfg.Insecure {
			opts = append(opts, otlpmetrichttp.WithInsecure())
		}
		exporter, err = otlpmetrichttp.New(ctx, opts...)
	}
	if err != nil {
		return nil, fmt.Errorf("creating OTLP exporter: %w", err)
	}
	provider := sdkmetric.NewMeterProvider(
		// The SDK reserves one slot for an overflow point. Limit before
		// observing so the last gauge value never loses its identifying labels.
		sdkmetric.WithCardinalityLimit(limit+1),
		sdkmetric.WithResource(resource.NewSchemaless(attribute.String("service.name", "kaflag"))),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(cfg.Interval))),
	)
	p := &Pusher{logger: logger, meterPrv: provider, data: make(map[string]*kafka.ClusterSnapshot)}
	if err := p.registerInstruments(provider.Meter("kaflag"), limit); err != nil {
		_ = provider.Shutdown(ctx)
		return nil, err
	}
	return p, nil
}

func (p *Pusher) UpdateSnapshot(snapshot *kafka.ClusterSnapshot) {
	if p == nil || snapshot == nil {
		return
	}
	p.mu.Lock()
	p.data[snapshot.ClusterName] = snapshot
	p.mu.Unlock()
}

func (p *Pusher) Shutdown(ctx context.Context) error {
	if p == nil || p.meterPrv == nil {
		return nil
	}
	return p.meterPrv.Shutdown(ctx)
}

func (p *Pusher) registerInstruments(meter metric.Meter, limit int) error {
	names := []string{
		"kafka.consumergroup.group_lag", "kafka.consumergroup.group_lag_seconds",
		"kafka.consumergroup.group_offset", "kafka.consumergroup.group_max_lag",
		"kafka.consumergroup.group_max_lag_seconds", "kafka.consumergroup.group_sum_lag",
		"kafka.consumergroup.group_topic_sum_lag", "kafka.partition.latest_offset",
		"kafka.partition.earliest_offset", "kafka.consumergroup.members_count",
		"kaflag.cluster_up",
	}
	instruments := make([]metric.Float64ObservableGauge, len(names))
	observables := make([]metric.Observable, len(names))
	for i, name := range names {
		unit := "1"
		if i == 1 || i == 4 {
			unit = "s"
		}
		gauge, err := meter.Float64ObservableGauge(name, metric.WithUnit(unit))
		if err != nil {
			return err
		}
		instruments[i], observables[i] = gauge, gauge
	}
	dropped, err := meter.Int64ObservableGauge("kaflag.otlp.dropped_points",
		metric.WithDescription("Points omitted across instruments in this collection due to the OTLP cardinality limit"))
	if err != nil {
		return err
	}
	observables = append(observables, dropped)
	_, err = meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		// Snapshots are immutable. Do not stall polling while encoding them.
		p.mu.RLock()
		snapshots := maps.Clone(p.data)
		p.mu.RUnlock()
		counts := make([]int, len(names))
		for _, cluster := range slices.Sorted(maps.Keys(snapshots)) {
			snap := snapshots[cluster]
			base := []attribute.KeyValue{attribute.String("cluster_name", snap.ClusterName)}
			for key, value := range snap.Labels {
				base = append(base, attribute.String(key, value))
			}
			emit := func(index int, value float64, labels ...attribute.KeyValue) {
				counts[index]++
				if counts[index] > limit {
					return
				}
				attrs := make([]attribute.KeyValue, 0, len(base)+len(labels))
				attrs = append(attrs, base...)
				attrs = append(attrs, labels...)
				observer.ObserveFloat64(instruments[index], value, metric.WithAttributes(attrs...))
			}
			if !snap.IsUp || time.Now().After(snap.ValidUntil) {
				emit(10, 0)
				continue
			}
			emit(10, 1)
			// Stable ordering prevents series from changing randomly between
			// exports when several clusters share an instrument's limit.
			for _, topic := range slices.Sorted(maps.Keys(snap.TopicPartitions)) {
				partitions := snap.TopicPartitions[topic]
				for _, partition := range slices.Sorted(maps.Keys(partitions)) {
					po := partitions[partition]
					attrs := []attribute.KeyValue{attribute.String("topic", topic), attribute.String("partition", strconv.FormatInt(int64(partition), 10))}
					emit(7, kafka.OffsetValue(po.LatestOffset), attrs...)
					emit(8, kafka.OffsetValue(po.EarliestOffset), attrs...)
				}
			}
			for _, id := range slices.Sorted(maps.Keys(snap.GroupSummaries)) {
				summary := snap.GroupSummaries[id]
				group := attribute.String("group", summary.GroupID)
				simple := attribute.String("is_simple_consumer", strconv.FormatBool(summary.IsSimpleConsumer))
				emit(3, kafka.OffsetValue(summary.MaxLag), group, simple)
				if snap.TimeLagEnabled {
					emit(4, summary.MaxLagSeconds, group, simple)
				}
				emit(5, kafka.OffsetValue(summary.TotalLag), group)
				emit(9, float64(summary.MemberCount), group, attribute.String("state", summary.State))
			}
			type groupTopic struct{ group, topic string }
			sums := make(map[groupTopic]int64)
			offsets := snap.GroupOffsets
			// Only sort a cluster that straddles a limit. Fully omitted
			// partitions must still contribute to complete topic sums.
			straddlesLimit := func(index int) bool {
				return counts[index] < limit && counts[index]+len(offsets) > limit
			}
			if straddlesLimit(0) || (snap.TimeLagEnabled && straddlesLimit(1)) {
				offsets = slices.Clone(offsets)
				slices.SortFunc(offsets, func(a, b kafka.GroupPartitionOffset) int {
					return cmp.Or(cmp.Compare(a.GroupID, b.GroupID), cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
				})
			}
			for _, offset := range offsets {
				key := groupTopic{offset.GroupID, offset.Topic}
				if offset.Lag < 0 || sums[key] < 0 {
					sums[key] = -1
				} else {
					sums[key] += offset.Lag
				}
				attrs := []attribute.KeyValue{
					attribute.String("group", offset.GroupID), attribute.String("topic", offset.Topic),
					attribute.String("partition", strconv.FormatInt(int64(offset.Partition), 10)),
					attribute.String("member_host", offset.ClientHost), attribute.String("consumer_id", offset.MemberID), attribute.String("client_id", offset.ClientID),
				}
				emit(0, kafka.OffsetValue(offset.Lag), attrs...)
				if snap.TimeLagEnabled {
					emit(1, offset.LagSeconds, attrs...)
				}
				emit(2, kafka.OffsetValue(offset.CommittedOffset), attrs...)
			}
			for _, key := range slices.SortedFunc(maps.Keys(sums), func(a, b groupTopic) int {
				return cmp.Or(cmp.Compare(a.group, b.group), cmp.Compare(a.topic, b.topic))
			}) {
				emit(6, kafka.OffsetValue(sums[key]), attribute.String("group", key.group), attribute.String("topic", key.topic))
			}
		}
		var total int64
		omitted := make(map[string]int)
		for i, n := range counts {
			if n > limit {
				omitted[names[i]] = n - limit
				total += int64(n - limit)
			}
		}
		observer.ObserveInt64(dropped, total)
		if total > 0 {
			p.logger.WarnContext(ctx, "OTLP cardinality limit exceeded", "limit", limit, "dropped_points", total, "by_instrument", omitted)
		}
		return nil
	}, observables...)
	return err
}
