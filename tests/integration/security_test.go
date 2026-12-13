//go:build integration

package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
)

func TestSASLAndMutualTLS(t *testing.T) {
	brokers := os.Getenv("KAFLAG_TEST_SECURE_BROKERS")
	if brokers == "" {
		t.Skip("set KAFLAG_TEST_SECURE_BROKERS and start the security Compose profile")
	}
	certs := os.Getenv("KAFLAG_TEST_CERTS")
	if certs == "" {
		t.Fatal("set KAFLAG_TEST_CERTS to the absolute certificate directory")
	}
	cfg := config.DefaultConfig()
	clientBundle := filepath.Join(certs, "client.pem")
	cfg.Clusters = []config.ClusterConfig{{
		Name: "secure", BootstrapBrokers: []string{brokers},
		SASL: &config.SASLConfig{Mechanism: "PLAIN", Username: "kaflag", Password: "test-password"},
		TLS: &config.TLSConfig{
			Enabled: true, CaCertFile: filepath.Join(certs, "ca.pem"),
			ClientCertFile: clientBundle, ClientKeyFile: clientBundle,
		},
	}}
	if err := cfg.ValidateAndCompile(); err != nil {
		t.Fatal(err)
	}
	valid := cfg.Clusters[0]
	requireAuthenticatedPoll := func() {
		t.Helper()
		client := monitor(t, &valid, true)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if snapshot, err := client.FetchClusterSnapshot(ctx); err != nil || !snapshot.IsUp {
			t.Fatalf("authenticated mTLS poll failed: %v", err)
		}
	}
	requireAuthenticatedPoll()
	for _, tc := range []struct {
		name   string
		change func(*config.ClusterConfig)
	}{
		{"missing_client_certificate", func(c *config.ClusterConfig) {
			c.TLS.ClientCertFile, c.TLS.ClientKeyFile = "", ""
		}},
		{"incorrect_password", func(c *config.ClusterConfig) { c.SASL.Password = "incorrect" }},
		{"untrusted_server", func(c *config.ClusterConfig) { c.TLS.CaCertFile = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := valid
			tls, sasl := *valid.TLS, *valid.SASL
			bad.TLS, bad.SASL = &tls, &sasl
			tc.change(&bad)
			client := monitor(t, &bad, true)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := client.FetchClusterSnapshot(ctx); err == nil {
				t.Fatal("expected broker connection to fail")
			}
		})
	}
	requireAuthenticatedPoll()
}
