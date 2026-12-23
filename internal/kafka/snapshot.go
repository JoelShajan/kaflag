package kafka

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

type topicPartition struct {
	topic     string
	partition int32
}

func (c *Client) FetchClusterSnapshot(ctx context.Context) (snapshot *ClusterSnapshot, err error) {
	start := time.Now()
	snapshot = &ClusterSnapshot{
		ClusterName:       c.config.Name,
		TopicPartitions:   make(map[string]map[int32]PartitionOffset),
		GroupDescriptions: make(map[string]GroupDescription),
		GroupSummaries:    make(map[string]GroupSummary),
	}
	defer func() {
		snapshot.Duration = time.Since(start)
		snapshot.Error = err
		snapshot.IsUp = err == nil
	}()
	metadata, err := c.adm.ListTopics(ctx)
	if err != nil {
		return snapshot, fmt.Errorf("listing topics: %w", err)
	}
	topics := make([]string, 0, len(metadata))
	for topic, detail := range metadata {
		if !c.config.IsTopicAllowed(topic) {
			continue
		}
		if detail.Err != nil {
			return snapshot, fmt.Errorf("topic %q: %w", topic, detail.Err)
		}
		topics = append(topics, topic)
	}
	sort.Strings(topics)
	snapshot.MonitoredTopicsCount = len(topics)
	listed, err := c.adm.ListGroups(ctx)
	if err != nil {
		return snapshot, fmt.Errorf("listing groups: %w", err)
	}
	groups := make([]string, 0, len(listed))
	for id, group := range listed {
		if c.config.IsGroupAllowed(id) && (group.ProtocolType == "consumer" || group.ProtocolType == "") {
			groups = append(groups, id)
		}
	}
	sort.Strings(groups)
	snapshot.MonitoredGroupsCount = len(groups)
	fetched := make(kadm.FetchOffsetsResponses)
	batchSize := c.config.GroupBatchSize
	if batchSize < 1 {
		batchSize = 100
	}
	for first := 0; first < len(groups); first += batchSize {
		batch := groups[first:min(first+batchSize, len(groups))]
		classic, consumer := splitGroupIDs(batch, listed, c.enableKIP848)
		if err := describeGroups(ctx, c.adm, classic, consumer, snapshot); err != nil {
			return snapshot, err
		}
		responses := c.adm.FetchManyOffsets(ctx, batch...)
		for _, id := range batch {
			response, ok := responses[id]
			if !ok {
				return snapshot, fmt.Errorf("missing offset response for group %q", id)
			}
			if response.Err != nil {
				return snapshot, fmt.Errorf("group %q offsets: %w", id, response.Err)
			}
			if err := response.Fetched.Error(); err != nil {
				return snapshot, fmt.Errorf("group %q partition offsets: %w", id, err)
			}
			fetched[id] = response
		}
	}
	// Read partition bounds after commits to reduce negative lag from observation skew.
	if len(topics) > 0 {
		var starts, ends kadm.ListedOffsets
		var startErr, endErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); starts, startErr = c.adm.ListStartOffsets(ctx, topics...) }()
		go func() {
			defer wg.Done()
			if c.config.IsolationLevel == "read_committed" {
				ends, endErr = c.adm.ListCommittedOffsets(ctx, topics...)
			} else {
				ends, endErr = c.adm.ListEndOffsets(ctx, topics...)
			}
		}()
		wg.Wait()
		if startErr != nil {
			return snapshot, fmt.Errorf("start offsets: %w", startErr)
		}
		if endErr != nil {
			return snapshot, fmt.Errorf("end offsets: %w", endErr)
		}
		if err := starts.Error(); err != nil {
			return snapshot, fmt.Errorf("partition start offsets: %w", err)
		}
		if err := ends.Error(); err != nil {
			return snapshot, fmt.Errorf("partition end offsets: %w", err)
		}
		for _, topic := range topics {
			parts := make(map[int32]PartitionOffset, len(metadata[topic].Partitions))
			for partition := range metadata[topic].Partitions {
				s, sok := starts[topic][partition]
				e, eok := ends[topic][partition]
				if !sok || !eok || s.Offset < 0 || e.Offset < 0 {
					return snapshot, fmt.Errorf("missing bounds for %s/%d", topic, partition)
				}
				parts[partition] = PartitionOffset{Topic: topic, Partition: partition, EarliestOffset: s.Offset, LatestOffset: e.Offset}
			}
			snapshot.TopicPartitions[topic] = parts
		}
	}
	snapshot.Timestamp = time.Now()
	for _, id := range groups {
		c.appendGroup(snapshot, snapshot.GroupDescriptions[id], fetched[id].Fetched)
	}
	return snapshot, nil
}

// ListGroups before v5 omits GroupType. ProtocolType can be "consumer"
// for either group type, so only an explicit consumer group needs KIP-848.
// Reuse homogeneous batches without allocating or changing the offset order.
func splitGroupIDs(ids []string, listed kadm.ListedGroups, enabled bool) (classic, consumer []string) {
	if !enabled {
		return ids, nil
	}
	n := 0
	for _, id := range ids {
		if listed[id].GroupType == "consumer" {
			n++
		}
	}
	switch n {
	case 0:
		return ids, nil
	case len(ids):
		return nil, ids
	}
	classic = make([]string, 0, len(ids)-n)
	consumer = make([]string, 0, n)
	for _, id := range ids {
		if listed[id].GroupType == "consumer" {
			consumer = append(consumer, id)
		} else {
			classic = append(classic, id)
		}
	}
	return classic, consumer
}

type groupDescriber interface {
	DescribeConsumerGroups(context.Context, ...string) (kadm.DescribedConsumerGroups, error)
	DescribeGroups(context.Context, ...string) (kadm.DescribedGroups, error)
}

// A single unsupported coordinator must not hide a failure on another one.
func onlyUnsupportedVersion(err error) bool {
	if shards, ok := errors.AsType[*kadm.ShardErrors](err); ok {
		for _, shard := range shards.Errs {
			if !errors.Is(shard.Err, kerr.UnsupportedVersion) {
				return false
			}
		}
		return len(shards.Errs) > 0
	}
	return errors.Is(err, kerr.UnsupportedVersion)
}

func describeGroups(ctx context.Context, adm groupDescriber, classicIDs, consumerIDs []string, snapshot *ClusterSnapshot) error {
	if len(consumerIDs) > 0 {
		consumer, err := adm.DescribeConsumerGroups(ctx, consumerIDs...)
		if err != nil && !onlyUnsupportedVersion(err) {
			return fmt.Errorf("describing consumer groups: %w", err)
		}
		for _, id := range consumerIDs {
			g, ok := consumer[id]
			if !ok && err != nil {
				// Keep successful shards and retry only the unresolved groups.
				classicIDs = append(classicIDs, id)
				continue
			}
			if !ok {
				return fmt.Errorf("missing consumer group description for %q", id)
			}
			if errors.Is(g.Err, kerr.GroupIDNotFound) || errors.Is(g.Err, kerr.UnsupportedVersion) {
				classicIDs = append(classicIDs, id)
				continue
			}
			if g.Err != nil {
				return fmt.Errorf("consumer group %q: %w", id, g.Err)
			}
			desc := GroupDescription{GroupID: id, State: g.State, Protocol: g.AssignorName, ProtocolType: "consumer"}
			for _, m := range g.Members {
				member := GroupMember{MemberID: m.MemberID, ClientID: m.ClientID, ClientHost: m.ClientHost, Assignments: make(map[string][]int32)}
				for topic, partitions := range m.Assignment {
					for partition := range partitions {
						member.Assignments[topic] = append(member.Assignments[topic], partition)
					}
				}
				desc.Members = append(desc.Members, member)
			}
			snapshot.GroupDescriptions[id] = desc
		}
	}
	if len(classicIDs) == 0 {
		return nil
	}
	classic, err := adm.DescribeGroups(ctx, classicIDs...)
	if err != nil {
		return fmt.Errorf("describing classic groups: %w", err)
	}
	for _, id := range classicIDs {
		g, ok := classic[id]
		if !ok {
			return fmt.Errorf("missing group description for %q", id)
		}
		if g.Err != nil {
			return fmt.Errorf("describing group %q: %w", id, g.Err)
		}
		desc := GroupDescription{GroupID: id, State: g.State, Protocol: g.Protocol, ProtocolType: g.ProtocolType}
		for _, m := range g.Members {
			member := GroupMember{MemberID: m.MemberID, ClientID: m.ClientID, ClientHost: m.ClientHost, Assignments: make(map[string][]int32)}
			if assignment, ok := m.Assigned.AsConsumer(); ok && assignment != nil {
				for _, topic := range assignment.Topics {
					member.Assignments[topic.Topic] = topic.Partitions
				}
			}
			desc.Members = append(desc.Members, member)
		}
		snapshot.GroupDescriptions[id] = desc
	}
	return nil
}
func (c *Client) appendGroup(snapshot *ClusterSnapshot, desc GroupDescription, offsets kadm.OffsetResponses) {
	members := buildMemberMap(desc)
	commits := make(map[topicPartition]int64)
	for key := range members {
		commits[key] = -1
	}
	offsets.Each(func(o kadm.OffsetResponse) { commits[topicPartition{o.Topic, o.Partition}] = o.At })
	summary := GroupSummary{GroupID: desc.GroupID, State: desc.State, MemberCount: len(desc.Members), IsSimpleConsumer: desc.ProtocolType == ""}
	for key, commit := range commits {
		if !c.config.IsTopicAllowed(key.topic) {
			continue
		}
		// An assignment or commit can outlive metadata visibility. Preserve
		// the partition and its identity so affected aggregates stay unknown.
		lag := int64(-1)
		if bound, ok := snapshot.TopicPartitions[key.topic][key.partition]; ok {
			lag = offsetLag(commit, bound.LatestOffset)
		}
		if lag < 0 || summary.TotalLag < 0 {
			summary.TotalLag = -1
		} else {
			summary.TotalLag += lag
		}
		if lag < 0 || summary.MaxLag < 0 {
			summary.MaxLag = -1
		} else {
			summary.MaxLag = max(summary.MaxLag, lag)
		}
		member := members[key]
		snapshot.GroupOffsets = append(snapshot.GroupOffsets, GroupPartitionOffset{
			GroupID: desc.GroupID, Topic: key.topic, Partition: key.partition,
			CommittedOffset: commit, Lag: lag, LagSeconds: math.NaN(),
			MemberID: member.MemberID, ClientID: member.ClientID, ClientHost: member.ClientHost,
		})
	}
	snapshot.GroupSummaries[desc.GroupID] = summary
}

func offsetLag(commit, end int64) int64 {
	if commit < 0 || end < 0 {
		return -1
	}
	return max(0, end-commit)
}

func buildMemberMap(desc GroupDescription) map[topicPartition]GroupMember {
	members := make(map[topicPartition]GroupMember)
	for _, member := range desc.Members {
		for topic, partitions := range member.Assignments {
			for _, partition := range partitions {
				members[topicPartition{topic, partition}] = member
			}
		}
	}
	return members
}
