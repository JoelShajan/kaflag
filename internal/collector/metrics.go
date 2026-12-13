package collector

import "github.com/prometheus/client_golang/prometheus"

// MetricDescriptors defines Kaflag's Prometheus metrics and their label sets.
type MetricDescriptors struct {
	// Kafka offsets, lag, membership and poll duration
	GroupOffset        *prometheus.Desc
	GroupLag           *prometheus.Desc
	GroupLagSeconds    *prometheus.Desc
	GroupMaxLag        *prometheus.Desc
	GroupMaxLagSeconds *prometheus.Desc
	GroupSumLag        *prometheus.Desc
	GroupTopicSumLag   *prometheus.Desc
	GroupMembersCount  *prometheus.Desc
	PartitionLatest    *prometheus.Desc
	PartitionEarliest  *prometheus.Desc
	PollTimeMs         *prometheus.Desc

	// Exporter operational & health metrics
	ClusterUp            *prometheus.Desc
	ScrapeDuration       *prometheus.Desc
	ScrapeErrorsTotal    *prometheus.Desc
	MonitoredGroupsCount *prometheus.Desc
	MonitoredTopicsCount *prometheus.Desc
}

// NewMetricDescriptors creates and returns metric descriptors with exact label schemas.
func NewMetricDescriptors(extraLabels ...string) *MetricDescriptors {
	newDesc := func(name, help string, labels []string, constant prometheus.Labels) *prometheus.Desc {
		return prometheus.NewDesc(name, help, append(labels, extraLabels...), constant)
	}
	return &MetricDescriptors{
		GroupOffset: newDesc(
			"kafka_consumergroup_group_offset",
			"The committed next offset for this group topic partition; NaN when no commit exists.",
			[]string{"cluster_name", "group", "topic", "partition", "member_host", "consumer_id", "client_id"},
			nil,
		),
		GroupLag: newDesc(
			"kafka_consumergroup_group_lag",
			"The nonnegative distance from the committed next offset to the selected end offset; NaN when unknown.",
			[]string{"cluster_name", "group", "topic", "partition", "member_host", "consumer_id", "client_id"},
			nil,
		),
		GroupLagSeconds: newDesc(
			"kafka_consumergroup_group_lag_seconds",
			"Estimated progress delay from observed partition end offsets; NaN when history is insufficient.",
			[]string{"cluster_name", "group", "topic", "partition", "member_host", "consumer_id", "client_id"},
			nil,
		),
		GroupMaxLag: newDesc(
			"kafka_consumergroup_group_max_lag",
			"The highest (maximum) lag in offsets across all partitions for a given consumer group.",
			[]string{"cluster_name", "group", "is_simple_consumer"},
			nil,
		),
		GroupMaxLagSeconds: newDesc(
			"kafka_consumergroup_group_max_lag_seconds",
			"The highest (maximum) lag in time (seconds) across all partitions for a given consumer group.",
			[]string{"cluster_name", "group", "is_simple_consumer"},
			nil,
		),
		GroupSumLag: newDesc(
			"kafka_consumergroup_group_sum_lag",
			"The sum of the difference between the last produced offset and the last consumed offset of all partitions for this group.",
			[]string{"cluster_name", "group"},
			nil,
		),
		GroupTopicSumLag: newDesc(
			"kafka_consumergroup_group_topic_sum_lag",
			"The sum of the difference between the last produced offset and the last consumed offset of all partitions in this topic for this group.",
			[]string{"cluster_name", "group", "topic"},
			nil,
		),
		GroupMembersCount: newDesc(
			"kafka_consumergroup_members_count",
			"The number of active consumer members connected to this consumer group.",
			[]string{"cluster_name", "group", "state"},
			nil,
		),
		PartitionLatest: newDesc(
			"kafka_partition_latest_offset",
			"The partition high watermark, or last stable offset when read_committed isolation is configured.",
			[]string{"cluster_name", "topic", "partition"},
			nil,
		),
		PartitionEarliest: newDesc(
			"kafka_partition_earliest_offset",
			"The earliest (start / low watermark) offset available for topic partition.",
			[]string{"cluster_name", "topic", "partition"},
			nil,
		),
		PollTimeMs: newDesc(
			"kafka_consumergroup_poll_time_ms",
			"The time taken to poll (in milliseconds) all the information from Kafka for this cluster.",
			[]string{"cluster_name"},
			nil,
		),
		ClusterUp: newDesc(
			"kaflag_cluster_up",
			"Whether the Kafka cluster is reachable and healthy (1 = up, 0 = down).",
			[]string{"cluster_name"},
			nil,
		),
		ScrapeDuration: newDesc(
			"kaflag_scrape_duration_seconds",
			"Duration of the last Kafka metadata/offset collection scrape in seconds.",
			[]string{"cluster_name"},
			nil,
		),
		ScrapeErrorsTotal: newDesc(
			"kaflag_scrape_errors_total",
			"Total number of collection errors encountered for a cluster.",
			[]string{"cluster_name"},
			nil,
		),
		MonitoredGroupsCount: newDesc(
			"kaflag_groups_monitored",
			"Number of consumer groups monitored in this cluster.",
			[]string{"cluster_name"},
			nil,
		),
		MonitoredTopicsCount: newDesc(
			"kaflag_topics_monitored",
			"Number of topics monitored in this cluster.",
			[]string{"cluster_name"},
			nil,
		),
	}
}

// Describe sends all metric descriptors to the provided channel.
func (d *MetricDescriptors) Describe(ch chan<- *prometheus.Desc) {
	ch <- d.GroupOffset
	ch <- d.GroupLag
	ch <- d.GroupLagSeconds
	ch <- d.GroupMaxLag
	ch <- d.GroupMaxLagSeconds
	ch <- d.GroupSumLag
	ch <- d.GroupTopicSumLag
	ch <- d.GroupMembersCount
	ch <- d.PartitionLatest
	ch <- d.PartitionEarliest
	ch <- d.PollTimeMs
	ch <- d.ClusterUp
	ch <- d.ScrapeDuration
	ch <- d.ScrapeErrorsTotal
	ch <- d.MonitoredGroupsCount
	ch <- d.MonitoredTopicsCount
}
