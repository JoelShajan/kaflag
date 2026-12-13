package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"

	"github.com/JoelShajan/kaflag/internal/config"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/oauth"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Client wraps a Franz-Go Kafka client and its administrative counterpart.
type Client struct {
	config       *config.ClusterConfig
	logger       *slog.Logger
	kgo          *kgo.Client
	adm          *kadm.Client
	enableKIP848 bool
}

// NewClient constructs and connects a modern Kafka client for a given cluster config.
func NewClient(cfg *config.ClusterConfig, logger *slog.Logger, enableKIP848 bool) (*Client, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.BootstrapBrokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.RequestTimeoutOverhead(cfg.RequestTimeout),
	}

	// TLS Setup
	if cfg.TLS != nil && cfg.TLS.Enabled {
		tlsConfig := &tls.Config{
			MinVersion:         tls.VersionTLS12,
			ServerName:         cfg.TLS.ServerName,
			InsecureSkipVerify: cfg.TLS.InsecureSkipVerify,
		}
		if tlsConfig.InsecureSkipVerify {
			logger.Warn("Kafka TLS certificate verification disabled", "cluster", cfg.Name)
		}

		if cfg.TLS.CaCertFile != "" {
			caCert, err := os.ReadFile(cfg.TLS.CaCertFile)
			if err != nil {
				return nil, fmt.Errorf("reading CA certificate file %q: %w", cfg.TLS.CaCertFile, err)
			}
			caCertPool := x509.NewCertPool()
			if !caCertPool.AppendCertsFromPEM(caCert) {
				return nil, fmt.Errorf("failed to parse CA certificate from %q", cfg.TLS.CaCertFile)
			}
			tlsConfig.RootCAs = caCertPool
		}

		if cfg.TLS.ClientCertFile != "" && cfg.TLS.ClientKeyFile != "" {
			cert, err := tls.LoadX509KeyPair(cfg.TLS.ClientCertFile, cfg.TLS.ClientKeyFile)
			if err != nil {
				return nil, fmt.Errorf("loading client cert/key pair (%s, %s): %w", cfg.TLS.ClientCertFile, cfg.TLS.ClientKeyFile, err)
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}

		opts = append(opts, kgo.DialTLSConfig(tlsConfig))
	}

	// SASL Setup
	if cfg.SASL != nil && cfg.SASL.Mechanism != "" {
		mech, err := buildSASLMechanism(cfg.SASL)
		if err != nil {
			return nil, fmt.Errorf("building SASL mechanism: %w", err)
		}
		opts = append(opts, kgo.SASL(mech))
	}

	kgoClient, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("initializing Kafka client for %q: %w", cfg.Name, err)
	}

	admClient := kadm.NewClient(kgoClient)

	return &Client{
		config:       cfg,
		logger:       logger.With("cluster", cfg.Name),
		kgo:          kgoClient,
		adm:          admClient,
		enableKIP848: enableKIP848,
	}, nil
}

func buildSASLMechanism(saslCfg *config.SASLConfig) (sasl.Mechanism, error) {
	switch saslCfg.Mechanism {
	case "PLAIN":
		return plain.Auth{
			User: saslCfg.Username,
			Pass: saslCfg.Password,
		}.AsMechanism(), nil
	case "SCRAM-SHA-256":
		return scram.Auth{
			User: saslCfg.Username,
			Pass: saslCfg.Password,
		}.AsSha256Mechanism(), nil
	case "SCRAM-SHA-512":
		return scram.Auth{
			User: saslCfg.Username,
			Pass: saslCfg.Password,
		}.AsSha512Mechanism(), nil
	case "OAUTHBEARER":
		return oauth.Auth{
			Token: saslCfg.Token,
		}.AsMechanism(), nil
	default:
		return nil, fmt.Errorf("unsupported SASL mechanism: %s", saslCfg.Mechanism)
	}
}

// Close terminates connections cleanly.
func (c *Client) Close() {
	if c.kgo != nil {
		c.kgo.Close()
	}
}

// Ping verifies connectivity to the cluster brokers.
func (c *Client) Ping(ctx context.Context) error {
	return c.kgo.Ping(ctx)
}
