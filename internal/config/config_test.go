package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestConfigLoadAndFilter(t *testing.T) {
	yamlContent := `
server:
  host: "127.0.0.1"
  port: 9099
  metrics_path: "/custom_metrics"
log:
  level: "debug"
  format: "json"
collector:
  poll_interval: 5s
  scrape_timeout: 3s
  time_lag_window_size: 20
otlp:
  cardinality_limit: 7500
clusters:
  - name: "prod-cluster"
    bootstrap_brokers:
      - "kafka1:9092"
      - "kafka2:9092"
    group_whitelist: "^(orders-.*|payments-.*)$"
    group_blacklist: ".*-staging$"
    topic_whitelist: "^(topic-a|topic-b)$"
    topic_blacklist: ".*-temp$"
    sasl:
      mechanism: "SCRAM-SHA-512"
      username: "app-user"
      password: "secretpassword"
    tls:
      enabled: true
      insecure_skip_verify: true
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadFromFile(configPath)
	if err != nil {
		t.Fatalf("LoadFromFile failed: %v", err)
	}

	if cfg.Server.Port != 9099 {
		t.Errorf("expected port 9099, got %d", cfg.Server.Port)
	}
	if cfg.Server.MetricsPath != "/custom_metrics" {
		t.Errorf("expected metrics_path /custom_metrics, got %s", cfg.Server.MetricsPath)
	}
	if cfg.Collector.PollInterval != 5*time.Second {
		t.Errorf("expected poll interval 5s, got %v", cfg.Collector.PollInterval)
	}
	if cfg.OTLP.CardinalityLimit != 7500 {
		t.Errorf("expected otlp.cardinality_limit 7500, got %d", cfg.OTLP.CardinalityLimit)
	}
	if len(cfg.Clusters) != 1 {
		t.Fatalf("expected 1 cluster, got %d", len(cfg.Clusters))
	}

	cluster := cfg.Clusters[0]
	if cluster.Name != "prod-cluster" {
		t.Errorf("expected cluster name prod-cluster, got %s", cluster.Name)
	}

	// Test Group filtering
	if !cluster.IsGroupAllowed("orders-service") {
		t.Errorf("expected orders-service to be allowed")
	}
	if !cluster.IsGroupAllowed("payments-consumer") {
		t.Errorf("expected payments-consumer to be allowed")
	}
	if cluster.IsGroupAllowed("orders-staging") {
		t.Errorf("expected orders-staging to be blacklisted")
	}
	if cluster.IsGroupAllowed("inventory-service") {
		t.Errorf("expected inventory-service to be disallowed (not in whitelist)")
	}

	// Test Topic filtering
	if !cluster.IsTopicAllowed("topic-a") {
		t.Errorf("expected topic-a to be allowed")
	}
	if cluster.IsTopicAllowed("topic-a-temp") {
		t.Errorf("expected topic-a-temp to be blacklisted")
	}
	if cluster.IsTopicAllowed("other-topic") {
		t.Errorf("expected other-topic to be disallowed")
	}
}

func TestEnvExpansion(t *testing.T) {
	os.Setenv("TEST_KAFKA_BROKER", "broker.internal:9092")
	defer os.Unsetenv("TEST_KAFKA_BROKER")

	yamlContent := `
clusters:
  - name: "env-cluster"
    bootstrap_brokers:
      - "${TEST_KAFKA_BROKER}"
`
	tmpDir := t.TempDir()
	configPath := filepath.Join(tmpDir, "config.yaml")
	if err := os.WriteFile(configPath, []byte(yamlContent), 0600); err != nil {
		t.Fatalf("failed to write test config: %v", err)
	}

	cfg, err := LoadFromFile(configPath)
	if err != nil {
		t.Fatalf("LoadFromFile failed: %v", err)
	}

	if cfg.Clusters[0].BootstrapBrokers[0] != "broker.internal:9092" {
		t.Errorf("expected env expansion broker.internal:9092, got %s", cfg.Clusters[0].BootstrapBrokers[0])
	}
}
