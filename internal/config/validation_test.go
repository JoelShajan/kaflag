package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func validConfig() *Config {
	cfg := DefaultConfig()
	cfg.Clusters = []ClusterConfig{{Name: "test", BootstrapBrokers: []string{"localhost:9092"}}}
	return cfg
}

func TestRejectInvalidConfig(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"negative OTLP cardinality": func(c *Config) { c.OTLP.CardinalityLimit = -1 },
		"zero OTLP cardinality":     func(c *Config) { c.OTLP.CardinalityLimit = 0 },
		"excess OTLP cardinality":   func(c *Config) { c.OTLP.CardinalityLimit = 1_000_001 },
		"poll interval":             func(c *Config) { c.Collector.PollInterval = 0 },
		"scrape timeout":            func(c *Config) { c.Collector.ScrapeTimeout = -time.Second },
		"history":                   func(c *Config) { c.Collector.TimeLagWindowSize = 1 },
		"path collision":            func(c *Config) { c.Server.ReadyPath = c.Server.MetricsPath },
		"path pattern":              func(c *Config) { c.Server.ReadyPath = "/{oops}" },
		"path query":                func(c *Config) { c.Server.ReadyPath = "/ready?oops" },
		"timeout":                   func(c *Config) { c.Server.ReadTimeout = 0 },
		"log":                       func(c *Config) { c.Log.Level = "trace" },
		"broker":                    func(c *Config) { c.Clusters[0].BootstrapBrokers = []string{""} },
		"isolation":                 func(c *Config) { c.Clusters[0].IsolationLevel = "random" },
		"batch":                     func(c *Config) { c.Clusters[0].GroupBatchSize = -1 },
		"reserved label":            func(c *Config) { c.Clusters[0].Labels = map[string]string{"group": "x"} },
		"TLS pair":                  func(c *Config) { c.Clusters[0].TLS = &TLSConfig{ClientCertFile: "cert.pem"} },
		"SASL credentials":          func(c *Config) { c.Clusters[0].SASL = &SASLConfig{Mechanism: "PLAIN"} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := validConfig()
			change(cfg)
			if err := cfg.ValidateAndCompile(); err == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}

func TestStrictYAMLAndSafeEnvironment(t *testing.T) {
	t.Setenv("TEST_SECRET", "quoted\"\nvalue: safe")
	for _, test := range []struct {
		name, yaml string
		valid      bool
	}{
		{"unknown field", "unknown: true", false},
		{"multiple documents", "clusters: []\n---\nclusters: []", false},
		{"missing environment", "clusters: [{name: '${KAFLAG_UNSET_TEST_VAR}', bootstrap_brokers: ['localhost:9092']}]", false},
		{"safe scalar", "clusters: [{name: '${TEST_SECRET}', bootstrap_brokers: ['localhost:9092']}]", true},
		{"shell default", "clusters: [{name: '${KAFLAG_UNSET_TEST_VAR:-local}', bootstrap_brokers: ['localhost:9092']}]", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(test.yaml), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := LoadFromFile(path)
			if (err == nil) != test.valid {
				t.Fatalf("valid=%v, err=%v", test.valid, err)
			}
			if test.name == "safe scalar" && cfg.Clusters[0].Name != os.Getenv("TEST_SECRET") {
				t.Fatal("environment value changed YAML structure")
			}
		})
	}
}
