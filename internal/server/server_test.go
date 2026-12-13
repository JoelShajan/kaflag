package server

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/collector"
	"github.com/JoelShajan/kaflag/internal/config"
)

func TestServerEndpoints(t *testing.T) {
	cfg := &config.Config{
		Server: config.ServerConfig{
			Host:         "127.0.0.1",
			Port:         8000,
			MetricsPath:  "/metrics",
			HealthPath:   "/healthz",
			ReadyPath:    "/readyz",
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 5 * time.Second,
		},
		Collector: config.CollectorConfig{
			TimeLagWindowSize: 10,
		},
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	col, err := collector.NewCollector(cfg, logger)
	if err != nil {
		t.Fatalf("failed to create collector: %v", err)
	}

	srv := NewServer(&cfg.Server, col, logger)
	t.Cleanup(col.Stop)
	metricsRequest := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRequest.Header.Set("Accept", "application/openmetrics-text; version=1.0.0")
	metricsResponse := httptest.NewRecorder()
	srv.httpSrv.Handler.ServeHTTP(metricsResponse, metricsRequest)
	if metricsResponse.Code != http.StatusOK {
		t.Fatalf("metrics router returned %d", metricsResponse.Code)
	}

	// Test /healthz
	reqHealth := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recHealth := httptest.NewRecorder()
	srv.httpSrv.Handler.ServeHTTP(recHealth, reqHealth)

	if recHealth.Code != http.StatusOK {
		t.Errorf("expected /healthz 200, got %d", recHealth.Code)
	}

	// Test /readyz when not ready
	reqReady := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recReady := httptest.NewRecorder()
	srv.httpSrv.Handler.ServeHTTP(recReady, reqReady)

	if recReady.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz 503 when no cluster up, got %d", recReady.Code)
	}
}
