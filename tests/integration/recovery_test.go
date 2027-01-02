//go:build integration

package integration

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/collector"
	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Only stop containers created by this test. Never use KAFLAG_TEST_BROKERS here.
func TestBrokerRecovery(t *testing.T) {
	if os.Getenv("KAFLAG_TEST_RECOVERY") != "true" {
		t.Skip("set KAFLAG_TEST_RECOVERY=true to run a disposable four-broker Compose project")
	}
	project := fmt.Sprintf("kaflag-recovery-%d", time.Now().UnixNano())
	compose := func(args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-p", project, "-f", "../recovery/compose.yaml"}, args...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("compose %v: %w\n%s", args, err, out)
		}
		return nil
	}
	t.Cleanup(func() {
		if err := compose("down", "-v"); err != nil {
			t.Error(err)
		}
	})
	if err := compose("up", "-d", "--wait"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cfg := config.DefaultConfig()
	cfg.Collector.PollInterval = time.Second
	cfg.Collector.ScrapeTimeout = 5 * time.Second
	const topic, group = "orders", "billing"
	seed := func(name string, replicas int16, brokers ...string) *kadm.Client {
		cfg.Clusters = append(cfg.Clusters, config.ClusterConfig{Name: name, BootstrapBrokers: brokers})
		client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		adm := kadm.NewClient(client)
		if _, err := adm.CreateTopic(ctx, 1, replicas, nil, topic); err != nil {
			t.Fatal(err)
		}
		produce(t, ctx, client, topic, 0, 100)
		commit(t, ctx, adm, group, topic, 0, 40)
		return adm
	}
	quorum := seed("quorum", 3, "127.0.0.1:29101", "127.0.0.1:29102", "127.0.0.1:29103")
	solo := seed("solo", 1, "127.0.0.1:29104")
	if err := cfg.ValidateAndCompile(); err != nil {
		t.Fatal(err)
	}
	col, err := collector.NewCollector(cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer col.Stop()
	reg := prometheus.NewRegistry()
	reg.MustRegister(col)
	col.StartBackgroundPoller(ctx)

	// The clusters deliberately share the same group, topic and partition.
	// Advance commits after each fault so cached values cannot pass.
	await := func(stage string, want map[string]float64) {
		t.Helper()
		start := time.Now()
		for {
			families, err := reg.Gather()
			if err != nil {
				t.Fatal(err)
			}
			lag, up := map[string]float64{}, map[string]float64{}
			var failures float64
			for _, family := range families {
				for _, m := range family.Metric {
					var cluster string
					for _, label := range m.Label {
						if label.GetName() == "cluster_name" {
							cluster = label.GetValue()
						}
					}
					switch family.GetName() {
					case "kafka_consumergroup_group_lag":
						lag[cluster] = m.GetGauge().GetValue()
					case "kaflag_cluster_up":
						up[cluster] = m.GetGauge().GetValue()
					case "kaflag_scrape_errors_total":
						if cluster == "solo" {
							failures = m.GetCounter().GetValue()
						}
					}
				}
			}
			_, ready := want["solo"]
			if maps.Equal(lag, want) && col.IsHealthy() == ready && up["quorum"] == 1 && len(up) == 2 &&
				((ready && up["solo"] == 1) || (!ready && up["solo"] == 0 && failures > 0)) {
				t.Logf("%s after %s: lag=%v up=%v", stage, time.Since(start), lag, up)
				return
			}
			if ctx.Err() != nil || time.Since(start) > time.Minute {
				t.Fatalf("%s: lag=%v want=%v up=%v ready=%t failures=%v", stage, lag, want, up, col.IsHealthy(), failures)
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	coordinator := func() int32 {
		groups, err := quorum.DescribeGroups(ctx, group)
		if err != nil {
			t.Fatal(err)
		}
		g := groups[group]
		if g.Err != nil || g.Coordinator.NodeID < 1 || g.Coordinator.NodeID > 3 {
			t.Fatalf("invalid coordinator: %+v", g)
		}
		return g.Coordinator.NodeID
	}
	await("initial", map[string]float64{"quorum": 60, "solo": 60})
	old := coordinator()
	if err := compose("stop", fmt.Sprintf("b%d", old)); err != nil {
		t.Fatal(err)
	}
	commit(t, ctx, quorum, group, topic, 0, 55)
	if next := coordinator(); next == old {
		t.Fatal("coordinator did not change")
	} else {
		t.Logf("coordinator moved from %d to %d", old, next)
	}
	await("failover", map[string]float64{"quorum": 45, "solo": 60})
	if err := compose("stop", "solo"); err != nil {
		t.Fatal(err)
	}
	commit(t, ctx, quorum, group, topic, 0, 80)
	await("outage", map[string]float64{"quorum": 20})
	if err := compose("up", "-d", "--wait", "solo"); err != nil {
		t.Fatal(err)
	}
	commit(t, ctx, solo, group, topic, 0, 95)
	await("recovery", map[string]float64{"quorum": 20, "solo": 5})
}
