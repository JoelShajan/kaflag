package collector

import (
	"math"
	"sync"
	"testing"
	"time"
)

func TestTimelineUnknownResetAndRing(t *testing.T) {
	now := time.Unix(0, 0)
	tl := NewPartitionTimeline(3)
	if !math.IsNaN(tl.EstimateLagSeconds(1, 10, now)) {
		t.Fatal("empty history must be unknown")
	}
	tl.Record(10, now)
	if !math.IsNaN(tl.EstimateLagSeconds(1, 10, now)) {
		t.Fatal("one point cannot estimate production rate")
	}
	tl.Record(10, now.Add(time.Second))
	if tl.size != 1 {
		t.Fatal("duplicate changed history")
	}
	for i := 2; i <= 5; i++ {
		tl.Record(int64(i*10), now.Add(time.Duration(i)*time.Second))
	}
	if tl.size != 3 || tl.at(0).Offset != 30 {
		t.Fatalf("unbounded ring: %+v", tl)
	}
	if got := tl.EstimateLagSeconds(35, 50, now.Add(5*time.Second)); math.IsNaN(got) || math.Abs(got-1.5) > 1e-9 {
		t.Fatalf("ring interpolation=%v", got)
	}
	tl.Record(2, now.Add(6*time.Second))
	if tl.size != 1 || !math.IsNaN(tl.EstimateLagSeconds(1, 2, now.Add(6*time.Second))) {
		t.Fatal("truncation did not reset history")
	}
	tl.Record(3, now.Add(5*time.Second))
	if tl.size != 1 {
		t.Fatal("out-of-order time accepted")
	}
}

func TestTimelineBurstAfterIdle(t *testing.T) {
	base := time.Unix(0, 0)
	tl := NewPartitionTimeline(3)
	tl.Record(0, base)
	tl.Record(100, base.Add(10*time.Second))
	for i := 11; i <= 3610; i++ {
		tl.Record(100, base.Add(time.Duration(i)*time.Second))
	}
	// Even a regression older than the last duplicate must be ignored.
	tl.Record(1, base.Add(time.Minute))
	burst := base.Add(3615 * time.Second)
	tl.Record(200, burst)
	if tl.size != 3 {
		t.Fatalf("idle polls consumed ring slots or reset history, size=%d", tl.size)
	}
	for _, tc := range []struct {
		commit int64
		want   float64
	}{
		{50, 3610}, {100, 3605}, {150, 2.5}, {200, 0},
	} {
		if got := tl.EstimateLagSeconds(tc.commit, 200, burst); got != tc.want {
			t.Errorf("commit %d: got %v, want %v", tc.commit, got, tc.want)
		}
	}
	// Ring wrap must preserve the plateau, then clear idle durations on reuse.
	tl.Record(300, burst.Add(5*time.Second))
	if got := tl.EstimateLagSeconds(150, 300, burst.Add(5*time.Second)); got != 7.5 {
		t.Fatalf("wrapped interpolation = %v", got)
	}
	tl.Record(400, burst.Add(10*time.Second))
	tl.Record(500, burst.Add(15*time.Second))
	if got := tl.EstimateLagSeconds(450, 500, burst.Add(15*time.Second)); got != 2.5 {
		t.Fatalf("stale idle duration after overwrite = %v", got)
	}
}

func TestLargeOffsetPrecision(t *testing.T) {
	tl := NewPartitionTimeline(3)
	now := time.Unix(0, 0)
	tl.Record(1<<54, now)
	tl.Record(1<<54+4, now.Add(4*time.Second))
	if got := tl.EstimateLagSeconds(1<<54+1, 1<<54+4, now.Add(4*time.Second)); got != 3 {
		t.Fatalf("large-offset lag=%v", got)
	}
}

func TestEstimatorConcurrencyAndEviction(t *testing.T) {
	e := NewTimeLagEstimator(10)
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				e.RecordLatestOffset("cluster", "topic", 0, int64(i), time.Unix(int64(i), 0))
				e.EstimateLag("cluster", "topic", 0, int64(i/2), int64(i), time.Unix(int64(i), 0))
			}
		}()
	}
	wg.Wait()
	e.RecordLatestOffset("other", "topic", 0, 1, time.Now())
	e.Prune("cluster", func(string, int32) bool { return false })
	if len(e.timelines) != 1 {
		t.Fatal("deleted partition retained or other cluster evicted")
	}
}

func BenchmarkTimelineRecord(b *testing.B) {
	tl := NewPartitionTimeline(60)
	now := time.Unix(0, 0)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		tl.Record(int64(i), now.Add(time.Duration(i)*time.Millisecond))
	}
}

func BenchmarkTimelineEstimate(b *testing.B) {
	tl := NewPartitionTimeline(60)
	now := time.Unix(0, 0)
	for i := 0; i < 60; i++ {
		tl.Record(int64(i*100), now.Add(time.Duration(i)*time.Second))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tl.EstimateLagSeconds(2550, 5900, now.Add(time.Minute))
	}
}

func FuzzTimeline(f *testing.F) {
	f.Add(int64(100), int64(50))
	f.Add(int64(1<<54), int64(25))
	f.Fuzz(func(t *testing.T, start, delta int64) {
		if start < 0 || delta <= 1 || delta > 1000000 || start > math.MaxInt64-delta {
			t.Skip()
		}
		tl := NewPartitionTimeline(10)
		now := time.Unix(0, 0)
		tl.Record(start, now)
		tl.Record(start+delta, now.Add(10*time.Second))
		lag := tl.EstimateLagSeconds(start+delta/2, start+delta, now.Add(10*time.Second))
		if math.IsNaN(lag) || lag < 0 || lag > 10 {
			t.Fatalf("invalid interpolation %v", lag)
		}
	})
}
