package kafka

import (
	"math"
	"regexp"
	"testing"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/twmb/franz-go/pkg/kadm"
)

func TestOffsetLag(t *testing.T) {
	for _, test := range []struct{ commit, end, want int64 }{
		{0, 100, 100}, {70, 100, 30}, {100, 100, 0}, {110, 100, 0}, {-1, 100, -1}, {10, -1, -1}, {1 << 54, 1<<54 + 3, 3},
	} {
		if got := offsetLag(test.commit, test.end); got != test.want {
			t.Errorf("lag(%d,%d)=%d, want %d", test.commit, test.end, got, test.want)
		}
	}
	if !math.IsNaN(OffsetValue(-1)) {
		t.Fatal("missing offset must be NaN")
	}
}

func TestAppendGroupMissingCommitAndMember(t *testing.T) {
	c := &Client{config: &config.ClusterConfig{}}
	snapshot := &ClusterSnapshot{TopicPartitions: map[string]map[int32]PartitionOffset{"orders": {0: {LatestOffset: 100}, 1: {LatestOffset: 100}}}, GroupSummaries: make(map[string]GroupSummary)}
	desc := GroupDescription{GroupID: "payments", ProtocolType: "consumer", Members: []GroupMember{{MemberID: "member", ClientID: "client", ClientHost: "host", Assignments: map[string][]int32{"orders": {0, 1}}}}}
	offsets := kadm.OffsetResponses{"orders": {0: {Offset: kadm.Offset{Topic: "orders", Partition: 0, At: 70}}}}
	c.appendGroup(snapshot, desc, offsets)
	if len(snapshot.GroupOffsets) != 2 {
		t.Fatalf("got %d partitions", len(snapshot.GroupOffsets))
	}
	for _, offset := range snapshot.GroupOffsets {
		if offset.MemberID != "member" || offset.ClientHost != "host" {
			t.Errorf("lost member mapping: %+v", offset)
		}
		if offset.Partition == 0 && offset.Lag != 30 {
			t.Errorf("wrong lag: %+v", offset)
		}
		if offset.Partition == 1 && (offset.CommittedOffset != -1 || offset.Lag != -1) {
			t.Errorf("missing commit reported as known: %+v", offset)
		}
	}
	if summary := snapshot.GroupSummaries["payments"]; summary.TotalLag != -1 || summary.MaxLag != -1 || summary.IsSimpleConsumer {
		t.Errorf("invalid aggregate: %+v", summary)
	}
}

func TestMissingMetadataPreservesUnknownLag(t *testing.T) {
	c := &Client{config: &config.ClusterConfig{CompiledTopicBlacklist: regexp.MustCompile("^ignored$")}}
	for _, partial := range []bool{false, true} {
		s := &ClusterSnapshot{TopicPartitions: map[string]map[int32]PartitionOffset{}, GroupSummaries: make(map[string]GroupSummary)}
		if partial {
			s.TopicPartitions["orders"] = map[int32]PartitionOffset{0: {LatestOffset: 100}}
		}
		desc := GroupDescription{GroupID: "g", Members: []GroupMember{{MemberID: "m", Assignments: map[string][]int32{"orders": {0, 2}, "ignored": {0}}}}}
		c.appendGroup(s, desc, kadm.OffsetResponses{"orders": {
			0: {Offset: kadm.Offset{Topic: "orders", Partition: 0, At: 70}},
			1: {Offset: kadm.Offset{Topic: "orders", Partition: 1, At: 42}},
		}})
		sum := s.GroupSummaries["g"]
		if sum.TotalLag != -1 || sum.MaxLag != -1 || len(s.GroupOffsets) != 3 {
			t.Fatalf("partial=%v summary=%+v offsets=%+v", partial, sum, s.GroupOffsets)
		}
		for _, o := range s.GroupOffsets {
			want := int64(-1)
			if partial && o.Partition == 0 {
				want = 30
			}
			if o.Topic != "orders" || o.Lag != want || (o.Partition == 1 && o.CommittedOffset != 42) || (o.Partition == 2 && o.MemberID != "m") {
				t.Errorf("partial=%v offset=%+v", partial, o)
			}
		}
	}
}

func TestAppendIdleSimpleGroup(t *testing.T) {
	c := &Client{config: &config.ClusterConfig{}}
	snapshot := &ClusterSnapshot{TopicPartitions: map[string]map[int32]PartitionOffset{"orders": {0: {EarliestOffset: 50, LatestOffset: 100}}}, GroupSummaries: make(map[string]GroupSummary)}
	c.appendGroup(snapshot, GroupDescription{GroupID: "idle", State: "Empty"}, kadm.OffsetResponses{"orders": {0: {Offset: kadm.Offset{Topic: "orders", Partition: 0, At: 20}}}})
	if summary := snapshot.GroupSummaries["idle"]; summary.TotalLag != 80 || !summary.IsSimpleConsumer || summary.MemberCount != 0 {
		t.Fatalf("invalid idle summary: %+v", summary)
	}
}
