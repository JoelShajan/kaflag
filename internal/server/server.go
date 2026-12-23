package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/JoelShajan/kaflag/internal/collector"
	"github.com/JoelShajan/kaflag/internal/config"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server encapsulates the HTTP server exposing metrics and health checks.
type Server struct {
	cfg       *config.ServerConfig
	logger    *slog.Logger
	collector *collector.Collector
	registry  *prometheus.Registry
	httpSrv   *http.Server
}

// NewServer initializes the HTTP router and metrics registry.
func NewServer(cfg *config.ServerConfig, collector *collector.Collector, logger *slog.Logger) *Server {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collector)
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	mux := http.NewServeMux()
	s := &Server{
		cfg:       cfg,
		logger:    logger,
		collector: collector,
		registry:  reg,
	}

	mux.Handle(cfg.MetricsPath, promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		EnableOpenMetrics: true,
	}))

	mux.HandleFunc(cfg.HealthPath, s.handleHealth)
	mux.HandleFunc(cfg.ReadyPath, s.handleReady)

	addr := net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadTimeout:       cfg.ReadTimeout,
		WriteTimeout:      cfg.WriteTimeout,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return s
}

// Start runs the HTTP listener.
func (s *Server) Start() error {
	s.logger.Info("Starting HTTP server", "addr", s.httpSrv.Addr, "metrics", s.cfg.MetricsPath)
	if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("http server failed: %w", err)
	}
	return nil
}

// Shutdown stops accepting scrapes and waits for active responses to finish.
func (s *Server) Shutdown(ctx context.Context) error {
	// The scale profile allows a 30s write. Give net/http an extra second
	// to notice the last connection closing after its write deadline.
	deadline := time.Now().Add(max(10*time.Second, s.httpSrv.WriteTimeout)).Add(time.Second)
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	s.logger.Info("Shutting down HTTP server", "deadline", deadline)
	if err := s.httpSrv.Shutdown(ctx); err != nil {
		// Release blocked writers before the collector stops. A forced close
		// must still reach the caller as a failed shutdown.
		return errors.Join(err, s.httpSrv.Close())
	}
	return nil
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.collector.IsHealthy() {
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status": "not_ready",
			"error":  "one or more kafka clusters lack a fresh successful poll",
		})
	}
}
