package kafka

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// An empty ID list asks kadm to describe every group. Fail if either API
// gets an empty call, even when the other API produces the expected results.
type recordingDescriber struct {
	t                 *testing.T
	classic, consumer []string
	reply             kadm.DescribedConsumerGroups
	err               error
}

func (a *recordingDescriber) DescribeGroups(_ context.Context, ids ...string) (kadm.DescribedGroups, error) {
	if len(ids) == 0 || a.classic != nil {
		a.t.Fatal("unexpected classic request")
	}
	a.classic = slices.Clone(ids)
	groups := make(kadm.DescribedGroups)
	for _, id := range ids {
		groups[id] = kadm.DescribedGroup{Group: id, Protocol: "range"}
	}
	return groups, nil
}

func (a *recordingDescriber) DescribeConsumerGroups(_ context.Context, ids ...string) (kadm.DescribedConsumerGroups, error) {
	if len(ids) == 0 || a.consumer != nil {
		a.t.Fatal("unexpected consumer request")
	}
	a.consumer = slices.Clone(ids)
	return a.reply, a.err
}

func TestGroupAPIRouting(t *testing.T) {
	listed := kadm.ListedGroups{
		"legacy":  {ProtocolType: "consumer"},
		"simple":  {},
		"classic": {GroupType: "classic", ProtocolType: "consumer"},
		"new":     {GroupType: "consumer", ProtocolType: "consumer"},
	}
	for _, tc := range []struct {
		name                   string
		enabled                bool
		ids, classic, consumer []string
	}{
		{"no groups", true, nil, nil, nil},
		{"old broker", true, []string{"legacy", "simple"}, []string{"legacy", "simple"}, nil},
		{"modern only", true, []string{"new"}, nil, []string{"new"}},
		{"explicit override", false, []string{"classic", "new"}, []string{"classic", "new"}, nil},
		{"mixed", true, []string{"classic", "legacy", "new", "simple"}, []string{"classic", "legacy", "simple"}, []string{"new"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := slices.Clone(tc.ids)
			a := &recordingDescriber{t: t, reply: kadm.DescribedConsumerGroups{"new": {AssignorName: "uniform"}}}
			snap := &ClusterSnapshot{GroupDescriptions: make(map[string]GroupDescription)}
			classic, consumer := splitGroupIDs(tc.ids, listed, tc.enabled)
			if err := describeGroups(t.Context(), a, classic, consumer, snap); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(before, tc.ids) || !slices.Equal(a.classic, tc.classic) || !slices.Equal(a.consumer, tc.consumer) || len(snap.GroupDescriptions) != len(tc.ids) {
				t.Fatalf("ids=%v classic=%v consumer=%v descriptions=%v", tc.ids, a.classic, a.consumer, snap.GroupDescriptions)
			}
		})
	}
}

func TestGroupDescriptionFallback(t *testing.T) {
	unsupported := kadm.ShardError{Err: kerr.UnsupportedVersion}
	for _, tc := range []struct {
		name                            string
		requestErr, groupErr, errorWant error
	}{
		{"group changed protocol", nil, kerr.GroupIDNotFound, nil},
		{"unsupported group", nil, kerr.UnsupportedVersion, nil},
		{"unsupported shard", &kadm.ShardErrors{Errs: []kadm.ShardError{unsupported}}, nil, nil},
		{"denied group", nil, kerr.GroupAuthorizationFailed, kerr.GroupAuthorizationFailed},
		{"denied request", &kadm.AuthError{Err: kerr.GroupAuthorizationFailed}, nil, kerr.GroupAuthorizationFailed},
		{"request canceled", context.Canceled, nil, context.Canceled},
		{"mixed failures", &kadm.ShardErrors{Errs: []kadm.ShardError{unsupported, {Err: context.DeadlineExceeded}}}, nil, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &recordingDescriber{t: t, err: tc.requestErr, reply: kadm.DescribedConsumerGroups{"modern": {AssignorName: "uniform"}}}
			if tc.groupErr != nil {
				a.reply["changed"] = kadm.DescribedConsumerGroup{Err: tc.groupErr}
			}
			snap := &ClusterSnapshot{GroupDescriptions: make(map[string]GroupDescription)}
			err := describeGroups(t.Context(), a, []string{"classic"}, []string{"modern", "changed"}, snap)
			if !errors.Is(err, tc.errorWant) {
				t.Fatalf("got %v, want %v", err, tc.errorWant)
			}
			if err != nil {
				if a.classic != nil {
					t.Fatalf("masked failure by retrying %v", a.classic)
				}
				return
			}
			if !slices.Equal(a.classic, []string{"classic", "changed"}) || snap.GroupDescriptions["modern"].Protocol != "uniform" {
				t.Fatalf("unexpected fallback: %v %v", a.classic, snap.GroupDescriptions)
			}
		})
	}
}

func TestMissingGroupDescriptionFails(t *testing.T) {
	a := &recordingDescriber{t: t}
	if err := describeGroups(t.Context(), a, nil, []string{"missing"}, &ClusterSnapshot{}); err == nil || a.classic != nil {
		t.Fatalf("missing group treated as fallback: %v", err)
	}
}

func TestGroupAPIFollowsUpgrade(t *testing.T) {
	ids := []string{"orders"}
	listed := kadm.ListedGroups{"orders": {ProtocolType: "consumer"}}
	for _, kind := range []string{"", "classic", "consumer", "classic"} {
		listed["orders"] = kadm.ListedGroup{GroupType: kind, ProtocolType: "consumer"}
		classic, modern := splitGroupIDs(ids, listed, true)
		if len(classic)+len(modern) != 1 || (len(modern) == 1) != (kind == "consumer") {
			t.Fatalf("type %q routed to classic=%v modern=%v", kind, classic, modern)
		}
	}
}

func BenchmarkSplitGroupIDs(b *testing.B) {
	for _, size := range []int{10, 100} {
		listed := make(kadm.ListedGroups, size)
		ids := make([]string, size)
		for i := range ids {
			ids[i] = "group-" + strconv.Itoa(i)
			listed[ids[i]] = kadm.ListedGroup{ProtocolType: "consumer"}
		}
		b.Run(fmt.Sprintf("legacy/%d", size), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				splitGroupIDs(ids, listed, true)
			}
		})
	}
}
