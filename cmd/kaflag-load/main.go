package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { os.Exit(run()) }

func run() int {
	brokers := flag.String("brokers", "localhost:9092", "Comma-separated bootstrap brokers")
	topic := flag.String("topic", "kaflag-demo", "Load topic")
	group := flag.String("group", "kaflag-demo-consumer", "Consumer group")
	partitions := flag.Int("partitions", 6, "Topic partitions")
	writeRate := flag.Int("write-rate", 2000, "Acknowledged write target per second")
	readRate := flag.Int("read-rate", 1000, "Processed read target per second")
	cycle := flag.Bool("cycle", true, "Alternate backlog and catch-up every 30 seconds")
	listen := flag.String("listen", ":8001", "Metrics listen address")
	duration := flag.Duration("duration", 0, "Run duration; zero runs until stopped")
	flag.Parse()
	if *partitions < 1 || *partitions > math.MaxInt32 {
		slog.Error("Partition count must fit a positive Kafka int32")
		return 2
	}
	partitionCount := int32(*partitions)
	if *writeRate < 1 || *readRate < 1 || *duration < 0 {
		slog.Error("Rates must be positive and duration must be nonnegative")
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *duration > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, *duration)
		defer stop()
	}
	producer, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.MaxBufferedRecords(10000))
	if err != nil {
		slog.Error("Producer setup", "err", err)
		return 1
	}
	defer producer.Close()
	admin := kadm.NewClient(producer)
	setup, stop := context.WithTimeout(ctx, 30*time.Second)
	_, err = admin.CreateTopic(setup, partitionCount, 1, nil, *topic)
	stop()
	if err != nil && err != kerr.TopicAlreadyExists {
		slog.Error("Create load topic", "err", err)
		return 1
	}
	metadata, err := admin.ListTopics(ctx, *topic)
	if err != nil {
		slog.Error("Read topic metadata", "err", err)
		return 1
	}
	if actual := len(metadata[*topic].Partitions); actual != *partitions {
		slog.Error("Existing topic has different partition count", "actual", actual, "requested", *partitions)
		return 1
	}
	consumer, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...), kgo.ConsumerGroup(*group), kgo.ConsumeTopics(*topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll())
	if err != nil {
		slog.Error("Consumer setup", "err", err)
		return 1
	}
	defer consumer.Close()
	registry := prometheus.NewRegistry()
	writes := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kaflag_load_writes_total", Help: "Broker-acknowledged records written by the load process."}, []string{"topic", "partition"})
	reads := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kaflag_load_reads_total", Help: "Records processed and successfully committed by the load process."}, []string{"topic", "partition", "group"})
	produced := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "kaflag_load_produced_offset", Help: "Next offset after the latest acknowledged write."}, []string{"topic", "partition"})
	committed := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "kaflag_load_committed_offset", Help: "Latest successfully committed next offset."}, []string{"topic", "partition", "group"})
	errors := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "kaflag_load_errors_total", Help: "Load generator errors by operation."}, []string{"operation"})
	registry.MustRegister(writes, reads, produced, committed, errors)
	written := make([]prometheus.Counter, *partitions)
	ends := make([]prometheus.Gauge, *partitions)
	for p := 0; p < *partitions; p++ {
		part := fmt.Sprint(p)
		written[p], ends[p] = writes.WithLabelValues(*topic, part), produced.WithLabelValues(*topic, part)
		reads.WithLabelValues(*topic, part, *group)
		committed.WithLabelValues(*topic, part, *group)
	}
	var activity sync.RWMutex
	var paused, failed atomic.Bool
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("POST /control/pause", func(w http.ResponseWriter, r *http.Request) {
		paused.Store(true)
		activity.Lock()
		defer activity.Unlock()
		flush, stop := context.WithTimeout(r.Context(), 10*time.Second)
		defer stop()
		if err := producer.Flush(flush); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /control/resume", func(w http.ResponseWriter, r *http.Request) { paused.Store(false); w.WriteHeader(http.StatusNoContent) })
	server := &http.Server{Addr: *listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()
	var workers sync.WaitGroup
	workers.Add(2)
	start := time.Now()
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		var nextPartition int32
		quota := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			activity.RLock()
			if paused.Load() {
				activity.RUnlock()
				continue
			}
			quota += *writeRate
			count := quota / 10
			quota %= 10
			for i := 0; i < count; i++ {
				p := nextPartition
				nextPartition = (p + 1) % partitionCount
				producer.Produce(ctx, &kgo.Record{Topic: *topic, Partition: p, Value: make([]byte, 128)}, func(record *kgo.Record, err error) {
					if err != nil {
						errors.WithLabelValues("produce").Inc()
						return
					}
					written[record.Partition].Inc()
					ends[record.Partition].Set(float64(record.Offset + 1))
				})
			}
			activity.RUnlock()
		}
	}()
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		quota := 0
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			activity.RLock()
			if paused.Load() {
				activity.RUnlock()
				continue
			}
			rate := *readRate
			if *cycle && int(time.Since(start).Seconds()/30)%2 == 1 {
				rate = 2 * *writeRate
			}
			quota += rate
			count := quota / 10
			quota %= 10
			if count == 0 {
				activity.RUnlock()
				continue
			}
			pollCtx, stop := context.WithTimeout(ctx, 500*time.Millisecond)
			batch := consumer.PollRecords(pollCtx, count)
			stop()
			for _, fetchErr := range batch.Errors() {
				if fetchErr.Err != context.DeadlineExceeded && fetchErr.Err != context.Canceled && ctx.Err() == nil {
					errors.WithLabelValues("fetch").Inc()
				}
			}
			records := batch.Records()
			if len(records) > 0 {
				if err := consumer.CommitRecords(ctx, records...); err != nil {
					if ctx.Err() == nil {
						errors.WithLabelValues("commit").Inc()
						slog.Error("Load commit failed", "err", err)
						cancel()
						failed.Store(true)
					}
				} else {
					for _, record := range records {
						part := fmt.Sprint(record.Partition)
						reads.WithLabelValues(*topic, part, *group).Inc()
						committed.WithLabelValues(*topic, part, *group).Set(float64(record.Offset + 1))
					}
				}
			}
			consumer.AllowRebalance()
			activity.RUnlock()
		}
	}()
	slog.Info("Load started", "topic", *topic, "group", *group, "write_rate", *writeRate, "read_rate", *readRate, "metrics", *listen)
	code := 0
	select {
	case <-ctx.Done():
	case err := <-serverErrors:
		if err != http.ErrServerClosed {
			slog.Error("Load metrics server", "err", err)
			code = 1
		}
		cancel()
	}
	workers.Wait()
	if failed.Load() {
		code = 1
	}
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := producer.Flush(shutdown); err != nil {
		slog.Error("Load flush", "err", err)
		code = 1
	}
	_ = server.Shutdown(shutdown)
	return code
}
