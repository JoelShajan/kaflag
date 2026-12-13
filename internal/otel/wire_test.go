package otel

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
	collectormetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metrics "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type metricReceiver struct {
	collectormetrics.UnimplementedMetricsServiceServer
	requests chan *collectormetrics.ExportMetricsServiceRequest
}

func (r *metricReceiver) Export(ctx context.Context, req *collectormetrics.ExportMetricsServiceRequest) (*collectormetrics.ExportMetricsServiceResponse, error) {
	r.requests <- req
	return &collectormetrics.ExportMetricsServiceResponse{}, nil
}

func wirePusher(t *testing.T, protocol string, limit int, logs io.Writer) (*Pusher, func() map[string][]*metrics.NumberDataPoint) {
	t.Helper()
	requests := make(chan *collectormetrics.ExportMetricsServiceRequest, 5)
	var endpoint string
	if protocol == "http" {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/metrics" || r.Header.Get("X-Test") != "secret" {
				t.Error("OTLP path or header missing")
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(500)
				return
			}
			req := new(collectormetrics.ExportMetricsServiceRequest)
			if err := proto.Unmarshal(body, req); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			requests <- req
			w.Header().Set("Content-Type", "application/x-protobuf")
		}))
		t.Cleanup(srv.Close)
		endpoint = strings.TrimPrefix(srv.URL, "http://")
	} else {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		collectormetrics.RegisterMetricsServiceServer(srv, &metricReceiver{requests: requests})
		go func() { _ = srv.Serve(listener) }()
		t.Cleanup(srv.Stop)
		endpoint = listener.Addr().String()
	}
	cfg := &config.OTLPConfig{Enabled: true, Endpoint: endpoint, Protocol: protocol, Interval: time.Hour, Insecure: true, Headers: map[string]string{"X-Test": "secret"}, CardinalityLimit: limit}
	p, err := NewPusher(cfg, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = p.Shutdown(ctx)
	})
	return p, func() map[string][]*metrics.NumberDataPoint {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := p.meterPrv.ForceFlush(ctx); err != nil {
			t.Fatal(err)
		}
		select {
		case req := <-requests:
			points := make(map[string][]*metrics.NumberDataPoint)
			for _, resource := range req.ResourceMetrics {
				for _, scope := range resource.ScopeMetrics {
					for _, m := range scope.Metrics {
						points[m.Name] = append(points[m.Name], m.GetGauge().DataPoints...)
					}
				}
			}
			return points
		case <-ctx.Done():
			t.Fatal("no OTLP request received")
			return nil
		}
	}
}

func pointLabel(p *metrics.NumberDataPoint, label string) string {
	for _, attr := range p.Attributes {
		if attr.Key == label {
			return attr.Value.GetStringValue()
		}
	}
	return ""
}

func TestOTLPWireProtocols(t *testing.T) {
	for _, protocol := range []string{"http", "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			p, flush := wirePusher(t, protocol, 0, io.Discard)
			p.UpdateSnapshot(&kafka.ClusterSnapshot{ClusterName: "cluster", IsUp: true, ValidUntil: time.Now().Add(time.Hour), TimeLagEnabled: true, Labels: map[string]string{"zone": "east"}, GroupOffsets: []kafka.GroupPartitionOffset{{GroupID: "group", Topic: "orders", CommittedOffset: -1, Lag: -1, LagSeconds: math.NaN()}}})
			points := flush()["kafka.consumergroup.group_lag"]
			if len(points) != 1 || !math.IsNaN(points[0].GetAsDouble()) || pointLabel(points[0], "zone") != "east" {
				t.Fatal("unknown lag or custom label lost in OTLP")
			}
		})
	}
}

func wireSnapshot(cluster string, count int) *kafka.ClusterSnapshot {
	snap := &kafka.ClusterSnapshot{ClusterName: cluster, IsUp: true, ValidUntil: time.Now().Add(time.Hour), TimeLagEnabled: true}
	// Reverse order exercises deterministic selection at a low limit.
	for i := count - 1; i >= 0; i-- {
		snap.GroupOffsets = append(snap.GroupOffsets, kafka.GroupPartitionOffset{
			GroupID: "group", Topic: "orders", Partition: int32(i), Lag: int64(i), CommittedOffset: int64(i), LagSeconds: float64(i),
		})
	}
	return snap
}

func TestOTLPWireCardinality(t *testing.T) {
	// Override the SDK's experimental environment setting in either direction.
	t.Setenv("OTEL_GO_X_CARDINALITY_LIMIT", "5")
	for _, protocol := range []string{"http", "grpc"} {
		t.Run(protocol+"/default", func(t *testing.T) {
			p, flush := wirePusher(t, protocol, 0, io.Discard)
			const count = 2501
			p.UpdateSnapshot(wireSnapshot("east", count))
			wire := flush()
			for _, name := range []string{"kafka.consumergroup.group_lag", "kafka.consumergroup.group_offset", "kafka.consumergroup.group_lag_seconds"} {
				seen := make(map[int]bool)
				for _, point := range wire[name] {
					i, err := strconv.Atoi(pointLabel(point, "partition"))
					if err != nil || i < 0 || i >= count || seen[i] || point.GetAsDouble() != float64(i) || pointLabel(point, "cluster_name") != "east" {
						t.Fatalf("%s lost partition identity or value: %v", name, point)
					}
					seen[i] = true
				}
				if len(seen) != count {
					t.Fatalf("%s sent %d partitions, received %d", name, count, len(seen))
				}
			}
			if points := wire["kaflag.otlp.dropped_points"]; len(points) != 1 || points[0].GetAsInt() != 0 {
				t.Fatalf("unexpected drop count: %v", points)
			}
		})
		t.Run(protocol+"/overflow", func(t *testing.T) {
			var logs bytes.Buffer
			p, flush := wirePusher(t, protocol, 3, &logs)
			p.UpdateSnapshot(wireSnapshot("west", 3))
			p.UpdateSnapshot(wireSnapshot("east", 2))
			for range 2 {
				wire := flush()
				want := map[string]bool{"east:0": true, "east:1": true, "west:0": true}
				for _, point := range wire["kafka.consumergroup.group_lag"] {
					key := pointLabel(point, "cluster_name") + ":" + pointLabel(point, "partition")
					if !want[key] {
						t.Fatalf("unexpected series %q", key)
					}
					delete(want, key)
				}
				if len(want) != 0 {
					t.Fatalf("missing series %v", want)
				}
				// Two omitted partitions each contribute lag, offset, and seconds.
				if points := wire["kaflag.otlp.dropped_points"]; len(points) != 1 || points[0].GetAsInt() != 6 {
					t.Fatalf("wrong drop count: %v", points)
				}
			}
			if !strings.Contains(logs.String(), "kafka.consumergroup.group_lag") {
				t.Fatal("missing overflow warning")
			}
			p.UpdateSnapshot(wireSnapshot("west", 1))
			wire := flush()
			if points := wire["kaflag.otlp.dropped_points"]; len(points) != 1 || points[0].GetAsInt() != 0 {
				t.Fatalf("overflow did not clear: %v", points)
			}
			if len(wire["kafka.consumergroup.group_lag"]) != 3 {
				t.Fatal("exactly-at-limit points lost")
			}
		})
	}
}
