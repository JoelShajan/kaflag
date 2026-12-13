package otel

import (
	"log/slog"
	"os"
	"testing"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
)

func TestPusherDisabled(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	cfg := &config.OTLPConfig{
		Enabled: false,
	}

	pusher, err := NewPusher(cfg, logger)
	if err != nil {
		t.Fatalf("expected nil error for disabled pusher, got %v", err)
	}
	if pusher != nil {
		t.Fatalf("expected nil pusher when disabled")
	}
}

func TestPusherUpdateSnapshot(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	pusher := &Pusher{logger: logger, data: make(map[string]*kafka.ClusterSnapshot)}

	snap := &kafka.ClusterSnapshot{
		ClusterName: "test-cluster",
		IsUp:        true,
		GroupOffsets: []kafka.GroupPartitionOffset{
			{
				GroupID:         "grp-1",
				Topic:           "topic-a",
				Partition:       0,
				CommittedOffset: 100,
				Lag:             5,
				LagSeconds:      1.5,
				MemberID:        "m1",
				ClientID:        "c1",
				ClientHost:      "/10.0.0.1",
			},
		},
		GroupSummaries: map[string]kafka.GroupSummary{
			"grp-1": {
				GroupID:       "grp-1",
				MaxLag:        5,
				MaxLagSeconds: 1.5,
			},
		},
	}

	pusher.UpdateSnapshot(snap)

	pusher.mu.RLock()
	stored := pusher.data["test-cluster"]
	pusher.mu.RUnlock()

	if stored == nil || stored.GroupOffsets[0].Lag != 5 {
		t.Errorf("expected stored snapshot with lag 5")
	}
}
