package kafka

import (
	"math"
	"time"
)

// PartitionOffset represents the bounds of a topic partition.
type PartitionOffset struct {
	Topic           string
	Partition       int32
	EarliestOffset  int64
	LatestOffset    int64
	LatestTimestamp time.Time
}

// GroupMember represents an active consumer member in a group.
type GroupMember struct {
	MemberID    string
	ClientID    string
	ClientHost  string
	Assignments map[string][]int32 // topic -> partitions
}

// GroupDescription represents detailed consumer group metadata.
type GroupDescription struct {
	GroupID      string
	State        string // Stable, Empty, Dead, Rebalance, etc.
	Protocol     string
	ProtocolType string
	Members      []GroupMember
}

// GroupPartitionOffset holds the committed offset and calculated lag for a consumer group on a specific partition.
type GroupPartitionOffset struct {
	GroupID         string
	Topic           string
	Partition       int32
	CommittedOffset int64
	Lag             int64   // LatestOffset - CommittedOffset (if CommittedOffset >= 0)
	LagSeconds      float64 // Estimated time lag in seconds
	MemberID        string
	ClientID        string
	ClientHost      string
}

// GroupSummary aggregates group-level metrics.
type GroupSummary struct {
	GroupID          string
	State            string
	MemberCount      int
	MaxLag           int64
	MaxLagSeconds    float64
	TotalLag         int64
	IsSimpleConsumer bool
}

func OffsetValue(offset int64) float64 {
	if offset < 0 {
		return math.NaN()
	}
	return float64(offset)
}

// ClusterSnapshot is a point-in-time capture of topic and group states for a cluster.
type ClusterSnapshot struct {
	ClusterName          string
	Timestamp            time.Time
	ValidUntil           time.Time
	Labels               map[string]string
	TimeLagEnabled       bool
	Duration             time.Duration
	IsUp                 bool
	Error                error
	TopicPartitions      map[string]map[int32]PartitionOffset // topic -> partition -> PartitionOffset
	GroupDescriptions    map[string]GroupDescription          // group -> GroupDescription
	GroupOffsets         []GroupPartitionOffset
	GroupSummaries       map[string]GroupSummary
	MonitoredGroupsCount int
	MonitoredTopicsCount int
}
