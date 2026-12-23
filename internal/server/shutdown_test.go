package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/collector"
	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/prometheus/client_golang/prometheus"
)

// Return once the response headers arrive, leaving the reader under test control.
func openScrape(t *testing.T, prepare func(*Server)) (*Server, *http.Response) {
	t.Helper()
	cfg := config.DefaultConfig()
	cfg.Server.WriteTimeout = 30 * time.Second
	col, err := collector.NewCollector(cfg, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(col.Stop)
	s := NewServer(&cfg.Server, col, slog.Default())
	prepare(s)
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.httpSrv.Serve(ln) }()
	t.Cleanup(func() {
		s.httpSrv.Close()
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	})
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}, Timeout: 45 * time.Second}
	resp, err := client.Get("http://" + ln.Addr().String() + cfg.Server.MetricsPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape status %s", resp.Status)
	}
	return s, resp
}

func TestShutdownFinishesActiveScrape(t *testing.T) {
	s, resp := openScrape(t, func(s *Server) {
		draining := make(chan struct{})
		s.httpSrv.RegisterOnShutdown(func() { close(draining) })
		s.httpSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.(http.Flusher).Flush()
			select {
			case <-draining:
				io.WriteString(w, "last_sample 1\n")
			case <-r.Context().Done():
			}
		})
	})
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil || string(body) != "last_sample 1\n" {
		t.Fatalf("incomplete response: %q, %v", body, err)
	}
}

func TestShutdownClosesStalledConnection(t *testing.T) {
	exited := make(chan struct{})
	s, _ := openScrape(t, func(s *Server) {
		s.httpSrv.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(exited)
		})
	})
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline, got %v", err)
	}
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		t.Fatal("handler still waiting after forced close")
	}
}

func TestShutdownLargeScrape(t *testing.T) {
	if os.Getenv("KAFLAG_SCALE_SYNTHETIC") != "true" {
		t.Skip("opt-in slow reader test")
	}
	const size = 54 << 20
	s, resp := openScrape(t, func(s *Server) {
		s.registry.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "shutdown_test", Help: "Synthetic scrape data",
			ConstLabels: prometheus.Labels{"padding": strings.Repeat("x", size)},
		}))
	})
	start := time.Now()
	// Hold the response past the former ten-second shutdown deadline.
	done := make(chan error, 1)
	go func() { done <- s.Shutdown(t.Context()) }()
	select {
	case err := <-done:
		t.Fatalf("shutdown returned before reader resumed after %s: %v", time.Since(start), err)
	case <-time.After(11 * time.Second):
	}
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil || n < size {
		t.Fatalf("incomplete response: %d bytes, %v", n, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	t.Logf("drained %d bytes in %s", n, time.Since(start))
}
