package config

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"os"
	pathpkg "path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Config represents the root configuration for kaflag.
type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Log       LogConfig       `yaml:"log"`
	Collector CollectorConfig `yaml:"collector"`
	OTLP      OTLPConfig      `yaml:"otlp"`
	Clusters  []ClusterConfig `yaml:"clusters"`
}

// ServerConfig holds HTTP server configuration.
type ServerConfig struct {
	Host         string        `yaml:"host"`
	Port         int           `yaml:"port"`
	MetricsPath  string        `yaml:"metrics_path"`
	HealthPath   string        `yaml:"health_path"`
	ReadyPath    string        `yaml:"ready_path"`
	ReadTimeout  time.Duration `yaml:"read_timeout"`
	WriteTimeout time.Duration `yaml:"write_timeout"`
}

// LogConfig holds logging configuration.
type LogConfig struct {
	Level  string `yaml:"level"`  // debug, info, warn, error
	Format string `yaml:"format"` // text, json
}

// CollectorConfig holds metric collection settings.
type CollectorConfig struct {
	PollInterval       time.Duration `yaml:"poll_interval"`        // default 15s for async background polling
	ScrapeTimeout      time.Duration `yaml:"scrape_timeout"`       // default 10s
	TimeLagWindowSize  int           `yaml:"time_lag_window_size"` // window size for timestamp interpolation (default 10)
	InterpolateTimeLag bool          `yaml:"interpolate_time_lag"` // whether to calculate time-based lag (seconds)
	EnableKIP848       bool          `yaml:"enable_kip848"`        // whether to query KIP-848 Next-Gen Consumer Group RPCs (default true)
}

const DefaultOTLPCardinalityLimit = 10_000

// OTLPConfig holds OpenTelemetry metric push exporter settings.
type OTLPConfig struct {
	CardinalityLimit int               `yaml:"cardinality_limit"` // Maximum points per instrument per export across all clusters.
	Enabled          bool              `yaml:"enabled"`
	Endpoint         string            `yaml:"endpoint"` // e.g. "localhost:4318" or "localhost:4317"
	Protocol         string            `yaml:"protocol"` // "http" or "grpc" (default: "http")
	Interval         time.Duration     `yaml:"interval"` // Push interval (default: 15s)
	Headers          map[string]string `yaml:"headers"`  // Custom headers (e.g. Authorization, X-Scope-OrgID)
	Insecure         bool              `yaml:"insecure"` // Use HTTP / plaintext gRPC
}

// ValidateCardinalityLimit keeps the SDK in bounded mode even for clients
// that construct a pusher directly instead of loading YAML.
func (c OTLPConfig) ValidateCardinalityLimit() error {
	if c.CardinalityLimit < 1 || c.CardinalityLimit > 1_000_000 {
		return fmt.Errorf("otlp.cardinality_limit must be between 1 and 1000000")
	}
	return nil
}

// SASLConfig holds SASL authentication options.
type SASLConfig struct {
	Mechanism string `yaml:"mechanism"` // PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
	Token     string `yaml:"token"` // For static OAuth token
}

// TLSConfig holds TLS encryption options.
type TLSConfig struct {
	Enabled            bool   `yaml:"enabled"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
	CaCertFile         string `yaml:"ca_cert_file"`
	ClientCertFile     string `yaml:"client_cert_file"`
	ClientKeyFile      string `yaml:"client_key_file"`
	ServerName         string `yaml:"server_name"`
}

// ClusterConfig represents a Kafka cluster to monitor.
type ClusterConfig struct {
	Name             string            `yaml:"name"`
	BootstrapBrokers []string          `yaml:"bootstrap_brokers"`
	ClientID         string            `yaml:"client_id"`
	RequestTimeout   time.Duration     `yaml:"request_timeout"`
	IsolationLevel   string            `yaml:"isolation_level"`
	GroupBatchSize   int               `yaml:"group_batch_size"`
	Labels           map[string]string `yaml:"labels"`

	GroupWhitelist string `yaml:"group_whitelist"`
	GroupBlacklist string `yaml:"group_blacklist"`
	TopicWhitelist string `yaml:"topic_whitelist"`
	TopicBlacklist string `yaml:"topic_blacklist"`

	SASL *SASLConfig `yaml:"sasl"`
	TLS  *TLSConfig  `yaml:"tls"`

	// Compiled regex patterns (not exported to YAML)
	CompiledGroupWhitelist *regexp.Regexp `yaml:"-"`
	CompiledGroupBlacklist *regexp.Regexp `yaml:"-"`
	CompiledTopicWhitelist *regexp.Regexp `yaml:"-"`
	CompiledTopicBlacklist *regexp.Regexp `yaml:"-"`
}

// DefaultConfig returns a sane default configuration.
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			Host:         "0.0.0.0",
			Port:         8000,
			MetricsPath:  "/metrics",
			HealthPath:   "/healthz",
			ReadyPath:    "/readyz",
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
		Collector: CollectorConfig{
			PollInterval:       15 * time.Second,
			ScrapeTimeout:      10 * time.Second,
			TimeLagWindowSize:  10,
			InterpolateTimeLag: true,
			EnableKIP848:       true,
		},
		OTLP: OTLPConfig{
			CardinalityLimit: DefaultOTLPCardinalityLimit,
			Enabled:          false,
			Endpoint:         "localhost:4318",
			Protocol:         "http",
			Interval:         15 * time.Second,
			Insecure:         true,
		},
		Clusters: []ClusterConfig{},
	}
}

// LoadFromFile loads and parses configuration from a YAML file.
func LoadFromFile(filePath string) (*Config, error) {
	cfg := DefaultConfig()

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("reading config file %q: %w", filePath, err)
	}

	var document yaml.Node
	input := yaml.NewDecoder(bytes.NewReader(data))
	if err := input.Decode(&document); err != nil {
		return nil, fmt.Errorf("parsing YAML config: %w", err)
	}
	if err := input.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("configuration must contain one YAML document")
	}
	if err := expandEnvironment(&document); err != nil {
		return nil, err
	}
	expandedData, err := yaml.Marshal(&document)
	if err != nil {
		return nil, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(expandedData))
	decoder.KnownFields(true)
	if err := decoder.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parsing YAML config: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("configuration must contain one YAML document")
	}

	if err := applyEnvOverrides(cfg); err != nil {
		return nil, err
	}

	if err := cfg.ValidateAndCompile(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	return cfg, nil
}

// applyEnvOverrides allows environment variables to override primary settings.
func applyEnvOverrides(cfg *Config) error {
	if v := os.Getenv("SERVER_PORT"); v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid SERVER_PORT: %w", err)
		}
		cfg.Server.Port = p
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		cfg.Log.Level = v
	}
	if v := os.Getenv("LOG_FORMAT"); v != "" {
		cfg.Log.Format = v
	}
	if v := os.Getenv("OTLP_ENABLED"); v != "" {
		enabled, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid OTLP_ENABLED: %w", err)
		}
		cfg.OTLP.Enabled = enabled
	}
	if v := os.Getenv("OTLP_ENDPOINT"); v != "" {
		cfg.OTLP.Endpoint = v
	}
	if v := os.Getenv("KAFKA_BROKERS"); v != "" {
		brokers := strings.Split(v, ",")
		for i := range brokers {
			brokers[i] = strings.TrimSpace(brokers[i])
		}
		if len(cfg.Clusters) == 0 {
			cfg.Clusters = append(cfg.Clusters, ClusterConfig{
				Name:             "default",
				BootstrapBrokers: brokers,
			})
		} else {
			cfg.Clusters[0].BootstrapBrokers = brokers
		}
	}
	return nil
}

func expandEnvironment(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode && node.Tag == "!!str" {
		var missing string
		node.Value = os.Expand(node.Value, func(key string) string {
			parts := strings.SplitN(key, ":-", 2)
			value, ok := os.LookupEnv(parts[0])
			if len(parts) == 2 && value == "" {
				return parts[1]
			}
			if !ok {
				missing = parts[0]
			}
			return value
		})
		if missing != "" {
			return fmt.Errorf("environment variable %q is not set", missing)
		}
	}
	for _, child := range node.Content {
		if err := expandEnvironment(child); err != nil {
			return err
		}
	}
	return nil
}

// ValidateAndCompile validates cluster configs and compiles regular expressions.
func (c *Config) ValidateAndCompile() error {
	if c.Collector.PollInterval <= 0 || c.Collector.ScrapeTimeout <= 0 {
		return fmt.Errorf("collector intervals must be positive")
	}
	if c.Collector.TimeLagWindowSize < 2 {
		return fmt.Errorf("collector.time_lag_window_size must be at least 2")
	}
	if c.Server.ReadTimeout <= 0 || c.Server.WriteTimeout <= 0 {
		return fmt.Errorf("server timeouts must be positive")
	}
	if !oneOf(strings.ToLower(c.Log.Level), "debug", "info", "warn", "error") || !oneOf(strings.ToLower(c.Log.Format), "text", "json") {
		return fmt.Errorf("invalid log level or format")
	}
	c.Log.Level, c.Log.Format = strings.ToLower(c.Log.Level), strings.ToLower(c.Log.Format)
	if c.Server.Port <= 0 || c.Server.Port > 65535 {
		return fmt.Errorf("invalid server port: %d", c.Server.Port)
	}
	if c.Server.MetricsPath == "" {
		c.Server.MetricsPath = "/metrics"
	}
	if c.Server.HealthPath == "" {
		c.Server.HealthPath = "/healthz"
	}
	if c.Server.ReadyPath == "" {
		c.Server.ReadyPath = "/readyz"
	}
	paths := make(map[string]bool)
	for _, path := range []string{c.Server.MetricsPath, c.Server.HealthPath, c.Server.ReadyPath} {
		u, err := url.ParseRequestURI(path)
		if err != nil || u.Path != path || pathpkg.Clean(path) != path || !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "{} \t\r\n") || paths[path] {
			return fmt.Errorf("HTTP paths must be distinct absolute paths: %q", path)
		}
		paths[path] = true
	}

	if err := c.OTLP.ValidateCardinalityLimit(); err != nil {
		return err
	}
	if c.OTLP.Enabled {
		if c.OTLP.Endpoint == "" {
			return fmt.Errorf("otlp.endpoint must be specified when otlp.enabled is true")
		}
		if c.OTLP.Interval <= 0 {
			return fmt.Errorf("otlp.interval must be positive")
		}
		if c.OTLP.Protocol == "" {
			c.OTLP.Protocol = "http"
		}
		c.OTLP.Protocol = strings.ToLower(c.OTLP.Protocol)
		if c.OTLP.Protocol != "http" && c.OTLP.Protocol != "grpc" {
			return fmt.Errorf("unsupported otlp.protocol %q (must be 'http' or 'grpc')", c.OTLP.Protocol)
		}
	}

	if len(c.Clusters) == 0 {
		return fmt.Errorf("no kafka clusters configured")
	}

	clusterNames := make(map[string]bool)
	for i := range c.Clusters {
		cluster := &c.Clusters[i]
		cluster.CompiledGroupWhitelist, cluster.CompiledGroupBlacklist = nil, nil
		cluster.CompiledTopicWhitelist, cluster.CompiledTopicBlacklist = nil, nil
		if cluster.Name == "" {
			cluster.Name = fmt.Sprintf("cluster-%d", i+1)
		}
		if clusterNames[cluster.Name] {
			return fmt.Errorf("duplicate cluster name: %q", cluster.Name)
		}
		clusterNames[cluster.Name] = true

		if len(cluster.BootstrapBrokers) == 0 {
			return fmt.Errorf("cluster %q has no bootstrap brokers defined", cluster.Name)
		}
		for _, broker := range cluster.BootstrapBrokers {
			if strings.TrimSpace(broker) == "" {
				return fmt.Errorf("cluster %q has an empty broker", cluster.Name)
			}
		}
		if cluster.IsolationLevel == "" {
			cluster.IsolationLevel = "read_uncommitted"
		}
		if !oneOf(cluster.IsolationLevel, "read_uncommitted", "read_committed") {
			return fmt.Errorf("invalid isolation_level for cluster %q", cluster.Name)
		}
		if cluster.GroupBatchSize == 0 {
			cluster.GroupBatchSize = 100
		}
		if cluster.GroupBatchSize < 1 || cluster.GroupBatchSize > 10000 {
			return fmt.Errorf("group_batch_size must be between 1 and 10000")
		}
		reserved := map[string]bool{"cluster_name": true, "group": true, "topic": true, "partition": true, "member_host": true, "consumer_id": true, "client_id": true, "state": true, "is_simple_consumer": true}
		for label := range cluster.Labels {
			if !regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`).MatchString(label) || strings.HasPrefix(label, "__") || reserved[label] {
				return fmt.Errorf("invalid or reserved cluster label %q", label)
			}
		}

		if cluster.ClientID == "" {
			cluster.ClientID = "kaflag"
		}
		if cluster.RequestTimeout == 0 {
			cluster.RequestTimeout = 10 * time.Second
		}
		if cluster.RequestTimeout < 0 {
			return fmt.Errorf("request_timeout must be positive")
		}
		if cluster.TLS != nil && (cluster.TLS.ClientCertFile == "") != (cluster.TLS.ClientKeyFile == "") {
			return fmt.Errorf("TLS client certificate and key must be configured together")
		}

		var err error
		if cluster.GroupWhitelist != "" {
			cluster.CompiledGroupWhitelist, err = regexp.Compile(cluster.GroupWhitelist)
			if err != nil {
				return fmt.Errorf("invalid group_whitelist regex for cluster %q: %w", cluster.Name, err)
			}
		}
		if cluster.GroupBlacklist != "" {
			cluster.CompiledGroupBlacklist, err = regexp.Compile(cluster.GroupBlacklist)
			if err != nil {
				return fmt.Errorf("invalid group_blacklist regex for cluster %q: %w", cluster.Name, err)
			}
		}
		if cluster.TopicWhitelist != "" {
			cluster.CompiledTopicWhitelist, err = regexp.Compile(cluster.TopicWhitelist)
			if err != nil {
				return fmt.Errorf("invalid topic_whitelist regex for cluster %q: %w", cluster.Name, err)
			}
		}
		if cluster.TopicBlacklist != "" {
			cluster.CompiledTopicBlacklist, err = regexp.Compile(cluster.TopicBlacklist)
			if err != nil {
				return fmt.Errorf("invalid topic_blacklist regex for cluster %q: %w", cluster.Name, err)
			}
		}

		if cluster.SASL != nil && cluster.SASL.Mechanism != "" {
			cluster.SASL.Mechanism = strings.ToUpper(cluster.SASL.Mechanism)
			switch cluster.SASL.Mechanism {
			case "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "OAUTHBEARER":
			default:
				return fmt.Errorf("unsupported SASL mechanism %q for cluster %q", cluster.SASL.Mechanism, cluster.Name)
			}
			if cluster.SASL.Mechanism == "OAUTHBEARER" {
				if cluster.SASL.Token == "" {
					return fmt.Errorf("OAuth token must not be empty")
				}
			} else if cluster.SASL.Username == "" || cluster.SASL.Password == "" {
				return fmt.Errorf("SASL username and password must not be empty")
			}
		}
	}

	return nil
}

func oneOf(value string, allowed ...string) bool {
	for _, candidate := range allowed {
		if value == candidate {
			return true
		}
	}
	return false
}

// IsGroupAllowed checks if the consumer group matches the filter criteria.
func (c *ClusterConfig) IsGroupAllowed(group string) bool {
	if c.CompiledGroupBlacklist != nil && c.CompiledGroupBlacklist.MatchString(group) {
		return false
	}
	if c.CompiledGroupWhitelist != nil {
		return c.CompiledGroupWhitelist.MatchString(group)
	}
	return true
}

// IsTopicAllowed checks if the topic matches the filter criteria.
func (c *ClusterConfig) IsTopicAllowed(topic string) bool {
	if c.CompiledTopicBlacklist != nil && c.CompiledTopicBlacklist.MatchString(topic) {
		return false
	}
	if c.CompiledTopicWhitelist != nil {
		return c.CompiledTopicWhitelist.MatchString(topic)
	}
	return true
}
