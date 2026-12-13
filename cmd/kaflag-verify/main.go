package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

type sample struct {
	Metric map[string]string `json:"metric"`
	Value  []json.RawMessage `json:"value"`
}

type verifier struct {
	client     *http.Client
	prometheus string
	load       string
}

func (v verifier) query(ctx context.Context, expr string) ([]sample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.prometheus+"/api/v1/query?query="+url.QueryEscape(expr), nil)
	if err != nil {
		return nil, err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []sample `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if resp.StatusCode != 200 || result.Status != "success" {
		return nil, fmt.Errorf("Prometheus query failed: %s", result.Error)
	}
	return result.Data.Result, nil
}

func value(s sample) (float64, error) {
	if len(s.Value) != 2 {
		return 0, fmt.Errorf("missing sample value")
	}
	var number string
	if err := json.Unmarshal(s.Value[1], &number); err != nil {
		return 0, err
	}
	parsed, err := strconv.ParseFloat(number, 64)
	if err != nil {
		return 0, err
	}
	if math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, fmt.Errorf("non-finite sample: %s", number)
	}
	return parsed, nil
}

func (v verifier) control(ctx context.Context, action string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.load+"/control/"+action, nil)
	if err != nil {
		return err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("load %s failed: HTTP %d", action, resp.StatusCode)
	}
	return nil
}

func main() {
	prometheus := flag.String("prometheus", "http://localhost:9090", "Prometheus URL")
	load := flag.String("load", "http://localhost:8001", "Workload metrics/control URL")
	duration := flag.Duration("duration", 90*time.Second, "Active workload observation duration")
	flag.Parse()
	if err := verify(verifier{client: &http.Client{Timeout: 15 * time.Second}, prometheus: *prometheus, load: *load}, *duration); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

const demoLag = `kafka_consumergroup_group_sum_lag{group="kaflag-demo-consumer"}`

// Until the first commits reach the exporter, Prometheus can scrape a
// healthy target whose lag is still unknown. Wait for both on startup.
func (v verifier) ready(ctx context.Context) error {
	up, err := v.query(ctx, `up{job="kaflag"}`)
	if err != nil {
		return err
	}
	if len(up) != 1 {
		return fmt.Errorf("expected one Kaflag target, got %d", len(up))
	}
	if n, err := value(up[0]); err != nil || n != 1 {
		return fmt.Errorf("Kaflag target is not up")
	}
	lag, err := v.query(ctx, demoLag)
	if err != nil {
		return err
	}
	if len(lag) != 1 {
		return fmt.Errorf("expected one demo lag sample, got %d", len(lag))
	}
	_, err = value(lag[0])
	return err
}

func verify(v verifier, duration time.Duration) error {
	if duration <= 0 {
		return fmt.Errorf("duration must be positive")
	}
	ctx, cancel := context.WithTimeout(context.Background(), duration+75*time.Second)
	defer cancel()
	startup := time.Now().Add(30 * time.Second)
	for {
		err := v.ready(ctx)
		if err == nil {
			break
		}
		if time.Now().After(startup) {
			return fmt.Errorf("demo metrics never became ready: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	deadline := time.Now().Add(duration)
	sawBacklog := false
	for time.Now().Before(deadline) {
		series, err := v.query(ctx, demoLag)
		if err != nil {
			return err
		}
		for _, point := range series {
			number, err := value(point)
			if err != nil {
				return err
			}
			if number > 0 {
				sawBacklog = true
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	if !sawBacklog {
		return fmt.Errorf("never observed exporter backlog during active traffic")
	}
	if err := v.control(ctx, "pause"); err != nil {
		return err
	}
	defer func() {
		resume, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_ = v.control(resume, "resume")
	}()
	for _, expr := range []string{`sum(kaflag_load_writes_total)`, `sum(kaflag_load_reads_total)`} {
		series, err := v.query(ctx, expr)
		if err != nil {
			return err
		}
		if len(series) != 1 {
			return fmt.Errorf("missing workload truth: %s", expr)
		}
		number, err := value(series[0])
		if err != nil || number <= 0 {
			return fmt.Errorf("workload never processed records: %s", expr)
		}
	}
	expr := `sum by(group,topic) (kafka_consumergroup_group_topic_sum_lag{group="kaflag-demo-consumer",topic="kaflag-demo"}) - on(group,topic) sum by(group,topic) (clamp_min(kaflag_load_produced_offset{topic="kaflag-demo"} - on(topic,partition) group_right kaflag_load_committed_offset{topic="kaflag-demo",group="kaflag-demo-consumer"},0))`
	for {
		series, err := v.query(ctx, expr)
		if err != nil {
			return err
		}
		if len(series) == 1 {
			difference, err := value(series[0])
			if err != nil {
				return err
			}
			if difference == 0 {
				break
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("exported lag never matched quiescent workload offsets: %w", ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	for _, check := range []struct {
		expr string
		want float64
	}{
		{`min(kaflag_cluster_up)`, 1},
		{`sum(kaflag_load_errors_total) or vector(0)`, 0},
	} {
		series, err := v.query(ctx, check.expr)
		if err != nil {
			return err
		}
		if len(series) != 1 {
			return fmt.Errorf("missing verification metric: %s", check.expr)
		}
		number, err := value(series[0])
		if err != nil || number != check.want {
			return fmt.Errorf("verification failed: %s = %v", check.expr, number)
		}
	}
	fmt.Println("PASS: observed real traffic and backlog; exporter lag equals workload offsets after pause; no workload errors")
	return nil
}
