package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/JoelShajan/kaflag/internal/config"
	"github.com/JoelShajan/kaflag/internal/kafka"
	"github.com/JoelShajan/kaflag/internal/scaletest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type settings struct {
	mode, profile, prefix, listen, load, exporter string
	cluster, topics, groups, members, rate        int
	duration                                      time.Duration
}

type position struct {
	Produced  int64 `json:"produced"`
	Committed int64 `json:"committed"`
}
type state struct {
	id                    int
	topics                []scaletest.Topic
	producer              *kgo.Client
	mu                    sync.Mutex
	positions             map[string]map[int32]position
	writes, reads, errors atomic.Int64
	assigned              atomic.Int64
	started               atomic.Int64
}

func main() {
	var s settings
	flag.StringVar(&s.mode, "mode", "provision", "provision, load or verify")
	flag.StringVar(&s.profile, "profile", "tests/scale/profile.json", "Scale profile")
	flag.StringVar(&s.prefix, "broker-prefix", "kafka", "Broker DNS prefix")
	flag.StringVar(&s.listen, "listen", ":8001", "Workload HTTP address")
	flag.StringVar(&s.load, "load", "http://load:8001", "Workload HTTP URL")
	flag.StringVar(&s.exporter, "exporter", "http://exporter:8000", "Exporter HTTP URL")
	flag.IntVar(&s.cluster, "cluster", 0, "Cluster index; zero means all")
	flag.IntVar(&s.topics, "topics", 5000, "Total topics across all clusters")
	flag.IntVar(&s.groups, "groups-per-cluster", 40, "Disjoint topic subscription groups")
	flag.IntVar(&s.members, "members-per-group", 10, "Real consumer clients per group")
	flag.IntVar(&s.rate, "rate", 2000, "Total acknowledged write target per second")
	flag.DurationVar(&s.duration, "duration", 10*time.Minute, "Maximum operation duration")
	flag.Parse()
	if err := run(s); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(s settings) error {
	p, err := scaletest.Load(s.profile)
	if err != nil {
		return err
	}
	if s.groups < 1 || s.members < 1 || s.rate < p.Clusters || s.duration <= 0 || s.cluster < 0 || s.cluster > p.Clusters {
		return fmt.Errorf("invalid workload settings")
	}
	parent, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(parent, s.duration)
	defer cancel()
	if s.mode == "sample" {
		return sample(ctx, s.exporter)
	}
	if s.mode == "verify" {
		return verify(ctx, s, p)
	}
	if s.mode == "load" {
		return load(ctx, s, p)
	}
	if s.mode != "provision" {
		return fmt.Errorf("unknown mode %q", s.mode)
	}
	ctx, abort := context.WithCancel(ctx)
	defer abort()
	var workers sync.WaitGroup
	errors := make(chan error, p.Clusters)
	slots := make(chan struct{}, 2)
	for cluster := 1; cluster <= p.Clusters; cluster++ {
		if s.cluster != 0 && cluster != s.cluster {
			continue
		}
		workers.Add(1)
		go func(cluster int) {
			defer workers.Done()
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-slots }()
			if err := provision(ctx, s, p, cluster); err != nil {
				errors <- fmt.Errorf("cluster %d: %w", cluster, err)
				abort()
			}
		}(cluster)
	}
	workers.Wait()
	close(errors)
	for err := range errors {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func broker(s settings, cluster int) string { return fmt.Sprintf("%s%d:9092", s.prefix, cluster) }

func provision(ctx context.Context, s settings, p scaletest.Profile, cluster int) error {
	topics, err := p.Stage(cluster, s.groups, s.topics)
	if err != nil {
		return err
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(broker(s, cluster)), kgo.RequestTimeoutOverhead(10*time.Second))
	if err != nil {
		return err
	}
	defer client.Close()
	adm := kadm.NewClient(client)
	metadata, err := adm.ListTopics(ctx)
	if err != nil {
		return err
	}
	created := make(map[string]bool)
	partitions := 0
	for first := 0; first < len(topics); first += 32 {
		request := kmsg.NewPtrCreateTopicsRequest()
		request.TimeoutMillis = 180000
		for _, topic := range topics[first:min(first+32, len(topics))] {
			if topic.Partitions < 1 || topic.Partitions > math.MaxInt32 {
				return fmt.Errorf("invalid Kafka partition count for %s", topic.Name)
			}
			partitions += topic.Partitions
			if existing, ok := metadata[topic.Name]; ok {
				if existing.Err != nil || len(existing.Partitions) != topic.Partitions {
					return fmt.Errorf("existing topic differs: %s", topic.Name)
				}
				continue
			}
			t := kmsg.NewCreateTopicsRequestTopic()
			t.Topic, t.NumPartitions, t.ReplicationFactor = topic.Name, int32(topic.Partitions), 1
			request.Topics = append(request.Topics, t)
			created[topic.Name] = true
		}
		if len(request.Topics) == 0 {
			continue
		}
		response, err := request.RequestWith(ctx, client)
		if err != nil {
			return err
		}
		for _, topic := range response.Topics {
			if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
				return fmt.Errorf("create %s: %w", topic.Topic, err)
			}
		}
		fmt.Printf("cluster=%d topics_checked=%d/%d partitions_checked=%d\n", cluster, min(first+32, len(topics)), len(topics), partitions)
	}
	names := make([]string, len(topics))
	for i, topic := range topics {
		names[i] = topic.Name
	}
	for {
		ends, err := adm.ListEndOffsets(ctx, names...)
		if err == nil {
			err = ends.Error()
		}
		ready := 0
		for _, topic := range topics {
			for part := 0; part < topic.Partitions; part++ {
				offset, ok := ends[topic.Name][int32(part)]
				if ok && offset.Err == nil && offset.Offset >= 0 {
					ready++
				}
			}
		}
		fmt.Printf("cluster=%d broker_partitions_ready=%d/%d\n", cluster, ready, partitions)
		if err == nil && ready == partitions {
			break
		}
		if err != nil && !kerr.IsRetriable(err) {
			return fmt.Errorf("partition readiness: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	byGroup := make(map[string]kadm.Offsets)
	for _, topic := range topics {
		if !created[topic.Name] {
			continue
		}
		if byGroup[topic.Group] == nil {
			byGroup[topic.Group] = make(kadm.Offsets)
		}
		byGroup[topic.Group][topic.Name] = make(map[int32]kadm.Offset)
		for part := 0; part < topic.Partitions; part++ {
			id := int32(part)
			byGroup[topic.Group][topic.Name][id] = kadm.Offset{Topic: topic.Name, Partition: id, At: 0, LeaderEpoch: -1}
		}
	}
	for group, offsets := range byGroup {
		deadline := time.Now().Add(90 * time.Second)
		for {
			err := adm.CommitAllOffsets(ctx, group, offsets)
			if err == nil {
				break
			}
			if !kerr.IsRetriable(err) || time.Now().After(deadline) {
				return fmt.Errorf("seed group %s: %w", group, err)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
		}
	}
	return emit(map[string]any{"kind": "provisioned", "cluster": cluster, "topics": len(topics), "partitions": partitions, "created": len(created)})
}

func snapshot(ctx context.Context, s settings, cluster int) (*kafka.ClusterSnapshot, error) {
	cfg := config.DefaultConfig()
	cfg.Clusters = []config.ClusterConfig{{Name: fmt.Sprintf("scale-%d", cluster), BootstrapBrokers: []string{broker(s, cluster)}, TopicWhitelist: fmt.Sprintf("^kaflag-scale-c%d-", cluster), GroupWhitelist: fmt.Sprintf("^kaflag-scale-c%d-", cluster)}}
	if err := cfg.ValidateAndCompile(); err != nil {
		return nil, err
	}
	client, err := kafka.NewClient(&cfg.Clusters[0], slog.New(slog.NewTextHandler(io.Discard, nil)), true)
	if err != nil {
		return nil, err
	}
	defer client.Close()
	return client.FetchClusterSnapshot(ctx)
}

func load(ctx context.Context, s settings, p scaletest.Profile) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var states []*state
	for cluster := 1; cluster <= p.Clusters; cluster++ {
		topics, err := p.Stage(cluster, s.groups, s.topics)
		if err != nil {
			return err
		}
		initial, err := snapshot(ctx, s, cluster)
		if err != nil {
			return err
		}
		producer, err := kgo.NewClient(kgo.WithContext(ctx), kgo.SeedBrokers(broker(s, cluster)), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.MaxBufferedRecords(2000), kgo.ProducerLinger(20*time.Millisecond))
		if err != nil {
			return err
		}
		defer producer.Close()
		st := &state{id: cluster, topics: topics, producer: producer, positions: make(map[string]map[int32]position)}
		for _, offset := range initial.GroupOffsets {
			if offset.CommittedOffset < 0 {
				return fmt.Errorf("unseeded offset for %s/%d", offset.Topic, offset.Partition)
			}
			if st.positions[offset.Topic] == nil {
				st.positions[offset.Topic] = make(map[int32]position)
			}
			st.positions[offset.Topic][offset.Partition] = position{initial.TopicPartitions[offset.Topic][offset.Partition].LatestOffset, offset.CommittedOffset}
		}
		states = append(states, st)
	}
	var activity sync.RWMutex
	var paused atomic.Bool
	var workers sync.WaitGroup
	registry := prometheus.NewRegistry()
	for _, st := range states {
		labels := prometheus.Labels{"cluster_name": fmt.Sprintf("scale-%d", st.id)}
		for _, counter := range []struct {
			name  string
			value *atomic.Int64
		}{{"kaflag_scale_writes_total", &st.writes}, {"kaflag_scale_reads_total", &st.reads}, {"kaflag_scale_errors_total", &st.errors}} {
			value := counter.value
			registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: counter.name, Help: counter.name, ConstLabels: labels}, func() float64 { return float64(value.Load()) }))
		}
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		var result []map[string]any
		for _, st := range states {
			result = append(result, map[string]any{"cluster": st.id, "started": st.started.Load(), "assigned_clients": st.assigned.Load(), "writes": st.writes.Load(), "reads": st.reads.Load(), "errors": st.errors.Load(), "paused": paused.Load()})
		}
		_ = json.NewEncoder(w).Encode(result)
	})
	mux.HandleFunc("GET /truth", func(w http.ResponseWriter, r *http.Request) {
		if !paused.Load() {
			http.Error(w, "pause workload before reading truth", 409)
			return
		}
		result := make(map[int]map[string]map[int32]position)
		for _, st := range states {
			st.mu.Lock()
			copied := make(map[string]map[int32]position, len(st.positions))
			for topic, parts := range st.positions {
				copied[topic] = make(map[int32]position, len(parts))
				for part, pos := range parts {
					copied[topic][part] = pos
				}
			}
			st.mu.Unlock()
			result[st.id] = copied
		}
		_ = json.NewEncoder(w).Encode(result)
	})
	mux.HandleFunc("POST /control/pause", func(w http.ResponseWriter, r *http.Request) {
		paused.Store(true)
		activity.Lock()
		defer activity.Unlock()
		for _, st := range states {
			if err := st.producer.Flush(r.Context()); err != nil {
				http.Error(w, err.Error(), 500)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /control/resume", func(w http.ResponseWriter, r *http.Request) { paused.Store(false); w.WriteHeader(http.StatusNoContent) })
	server := &http.Server{Addr: s.listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.ListenAndServe() }()
	for _, st := range states {
		workers.Add(1)
		go func(st *state) { defer workers.Done(); produce(ctx, s, st, &activity, &paused, p.Clusters) }(st)
		groups := make(map[string][]string)
		for _, topic := range st.topics {
			groups[topic.Group] = append(groups[topic.Group], topic.Name)
		}
		ids := make([]string, 0, len(groups))
		for id := range groups {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, group := range ids {
			for member := 0; member < s.members; member++ {
				var assigned atomic.Bool
				cl, err := kgo.NewClient(kgo.WithContext(ctx), kgo.SeedBrokers(broker(s, st.id)), kgo.ClientID(fmt.Sprintf("scale-%d-%s-%d", st.id, group, member)), kgo.ConsumerGroup(group), kgo.ConsumeTopics(groups[group]...), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.FetchMaxBytes(64<<10), kgo.FetchMaxPartitionBytes(16<<10), kgo.MaxConcurrentFetches(1), kgo.SessionTimeout(30*time.Second), kgo.RebalanceTimeout(60*time.Second), kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, parts map[string][]int32) {
					n := 0
					for _, ps := range parts {
						n += len(ps)
					}
					if n > 0 && !assigned.Swap(true) {
						st.assigned.Add(1)
					}
				}), kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {
					if assigned.Swap(false) {
						st.assigned.Add(-1)
					}
				}), kgo.OnPartitionsLost(func(context.Context, *kgo.Client, map[string][]int32) {
					if assigned.Swap(false) {
						st.assigned.Add(-1)
					}
				}))
				if err != nil {
					cancel()
					workers.Wait()
					return err
				}
				st.started.Add(1)
				workers.Add(1)
				go func(st *state, cl *kgo.Client) {
					defer workers.Done()
					defer cl.Close()
					consume(ctx, st, cl, &activity, &paused)
				}(st, cl)
			}
		}
	}
	_ = emit(map[string]any{"kind": "load_started", "clusters": p.Clusters, "groups": p.Clusters * s.groups, "consumer_instances": p.Clusters * s.groups * s.members, "target_writes_per_second": s.rate})
	var failure error
	select {
	case <-ctx.Done():
	case failure = <-serverErrors:
		cancel()
	}
	workers.Wait()
	shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	_ = server.Shutdown(shutdown)
	for _, st := range states {
		_ = emit(map[string]any{"kind": "load_finished", "cluster": st.id, "writes": st.writes.Load(), "reads": st.reads.Load(), "errors": st.errors.Load()})
		if st.errors.Load() > 0 {
			failure = fmt.Errorf("workload errors occurred")
		}
	}
	return failure
}

func produce(ctx context.Context, s settings, st *state, activity *sync.RWMutex, paused *atomic.Bool, clusters int) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	sequence, quota := 0, 0
	nextPartition := make(map[string]int32)
	var hot, cold []scaletest.Topic
	for i, topic := range st.topics {
		if i%5 == 0 {
			hot = append(hot, topic)
		} else {
			cold = append(cold, topic)
		}
	}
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
		quota += s.rate
		count := quota / (10 * clusters)
		quota %= 10 * clusters
		for i := 0; i < count; i++ {
			pool := hot
			index := sequence - sequence/5
			if sequence%5 == 0 {
				pool = cold
				index = sequence / 5
			}
			topic := pool[index%len(pool)]
			partition := nextPartition[topic.Name]
			nextPartition[topic.Name] = partition + 1
			if int(nextPartition[topic.Name]) == topic.Partitions {
				nextPartition[topic.Name] = 0
			}
			sequence++
			st.producer.Produce(ctx, &kgo.Record{Topic: topic.Name, Partition: partition, Value: make([]byte, 128)}, func(record *kgo.Record, err error) {
				if err != nil {
					if ctx.Err() == nil {
						st.errors.Add(1)
					}
					return
				}
				st.writes.Add(1)
				st.mu.Lock()
				pos := st.positions[record.Topic][record.Partition]
				pos.Produced = record.Offset + 1
				st.positions[record.Topic][record.Partition] = pos
				st.mu.Unlock()
			})
		}
		activity.RUnlock()
	}
}

func consume(ctx context.Context, st *state, cl *kgo.Client, activity *sync.RWMutex, paused *atomic.Bool) {
	for ctx.Err() == nil {
		activity.RLock()
		if paused.Load() {
			activity.RUnlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
			continue
		}
		poll, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		batch := cl.PollRecords(poll, 1000)
		stop()
		for _, err := range batch.Errors() {
			if ctx.Err() == nil && err.Err != context.Canceled && err.Err != context.DeadlineExceeded {
				st.errors.Add(1)
			}
		}
		records := batch.Records()
		if len(records) > 0 {
			if err := cl.CommitRecords(ctx, records...); err != nil {
				if ctx.Err() == nil {
					st.errors.Add(1)
				}
			} else {
				st.reads.Add(int64(len(records)))
				st.mu.Lock()
				for _, record := range records {
					pos := st.positions[record.Topic][record.Partition]
					pos.Committed = record.Offset + 1
					st.positions[record.Topic][record.Partition] = pos
				}
				st.mu.Unlock()
			}
		}
		cl.AllowRebalance()
		activity.RUnlock()
	}
}

func verify(ctx context.Context, s settings, p scaletest.Profile) error {
	client := &http.Client{Timeout: 90 * time.Second}
	control := func(action string) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.load+"/control/"+action, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 204 {
			return fmt.Errorf("control %s: %d", action, resp.StatusCode)
		}
		return nil
	}
	if err := control("pause"); err != nil {
		return err
	}
	defer control("resume")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.load+"/truth", nil)
	if err != nil {
		return err
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	var truth map[int]map[string]map[int32]position
	if response.StatusCode != 200 {
		return fmt.Errorf("truth: HTTP %d", response.StatusCode)
	}
	if err := json.NewDecoder(response.Body).Decode(&truth); err != nil {
		return err
	}
	for cluster := 1; cluster <= p.Clusters; cluster++ {
		snap, err := snapshot(ctx, s, cluster)
		if err != nil {
			return err
		}
		layout, err := p.Stage(cluster, s.groups, s.topics)
		if err != nil {
			return err
		}
		wantPartitions := 0
		for _, topic := range layout {
			wantPartitions += topic.Partitions
		}
		if snap.MonitoredTopicsCount != len(layout) || len(snap.GroupOffsets) != wantPartitions || len(snap.GroupSummaries) != s.groups {
			return fmt.Errorf("incomplete cluster %d: topics=%d offsets=%d groups=%d", cluster, snap.MonitoredTopicsCount, len(snap.GroupOffsets), len(snap.GroupSummaries))
		}
		members := 0
		for _, group := range snap.GroupSummaries {
			members += group.MemberCount
		}
		if members != s.groups*s.members {
			return fmt.Errorf("cluster %d joined members=%d want=%d", cluster, members, s.groups*s.members)
		}
		for _, offset := range snap.GroupOffsets {
			pos, ok := truth[cluster][offset.Topic][offset.Partition]
			if !ok {
				return fmt.Errorf("missing truth: %s/%d", offset.Topic, offset.Partition)
			}
			if offset.CommittedOffset != pos.Committed || snap.TopicPartitions[offset.Topic][offset.Partition].LatestOffset != pos.Produced || offset.Lag != max(int64(0), pos.Produced-pos.Committed) {
				return fmt.Errorf("offset mismatch: %s/%d", offset.Topic, offset.Partition)
			}
		}
		if err := emit(map[string]any{"kind": "verified_quiescent_offsets", "cluster": cluster, "topics": len(layout), "partitions": wantPartitions, "members": members, "groups": len(snap.GroupSummaries), "snapshot_ms": float64(snap.Duration.Microseconds()) / 1000}); err != nil {
			return err
		}
	}
	for {
		if err := verifyExport(ctx, client, s.exporter, truth); err == nil {
			return nil
		} else {
			fmt.Fprintln(os.Stderr, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func emit(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func verifyExport(ctx context.Context, client *http.Client, url string, truth map[int]map[string]map[int32]position) error {
	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/metrics", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("exporter HTTP %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	count, matched, samples, healthy := 0, 0, 0, 0
	seen := make(map[string]bool)
	var bytes int64
	for scanner.Scan() {
		line := scanner.Text()
		bytes += int64(len(line) + 1)
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}
		samples++
		value, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64)
		if err != nil {
			return err
		}
		if strings.HasPrefix(line, "kaflag_cluster_up{") && value == 1 {
			healthy++
		}
		if strings.HasPrefix(line, "kaflag_scrape_errors_total{") && value != 0 {
			return fmt.Errorf("exporter reported collection errors: %s", line)
		}
		if !strings.HasPrefix(line, "kafka_consumergroup_group_lag{") {
			continue
		}
		cluster, _ := strconv.Atoi(strings.TrimPrefix(textLabel(line, "cluster_name"), "scale-"))
		topic := textLabel(line, "topic")
		part, err := strconv.ParseInt(textLabel(line, "partition"), 10, 32)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("%d/%s/%d", cluster, topic, part)
		if seen[key] {
			return fmt.Errorf("duplicate lag series %s", key)
		}
		seen[key] = true
		pos, ok := truth[cluster][topic][int32(part)]
		count++
		if ok && value == float64(max(int64(0), pos.Produced-pos.Committed)) {
			matched++
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	want := 0
	for _, topics := range truth {
		for _, parts := range topics {
			want += len(parts)
		}
	}
	if count != want || matched != want || healthy != len(truth) {
		return fmt.Errorf("exporter settling: offsets=%d matched=%d want=%d healthy=%d", count, matched, want, healthy)
	}
	return emit(map[string]any{"kind": "verified_exported_lag", "offsets": matched, "samples": samples, "http_bytes": bytes, "http_read_and_verify_ms": float64(time.Since(start).Microseconds()) / 1000})
}

func textLabel(line, key string) string {
	prefix := key + "=\""
	start := strings.Index(line, prefix)
	if start < 0 {
		return ""
	}
	value := line[start+len(prefix):]
	end := strings.IndexByte(value, '"')
	if end < 0 {
		return ""
	}
	return value[:end]
}
