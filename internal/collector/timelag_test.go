package collector

import (
	"math"
	"testing"
	"time"
)

func TestPartitionTimeline_Interpolation(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tl := NewPartitionTimeline(10)

	// Record observations
	// t = 0s:  offset 1000
	// t = 10s: offset 1100 (rate = 10 msg/s)
	// t = 20s: offset 1200
	tl.Record(1000, baseTime)
	tl.Record(1100, baseTime.Add(10*time.Second))
	tl.Record(1200, baseTime.Add(20*time.Second))

	now := baseTime.Add(25 * time.Second)

	// Test 1: Caught up (committed = latest = 1200) -> 0s lag
	lag := tl.EstimateLagSeconds(1200, 1200, now)
	if lag != 0 {
		t.Errorf("expected 0 lag for caught-up offset, got %f", lag)
	}

	// Test 2: Interpolate at offset 1050 (between 1000 and 1100, halfway -> t = 5s)
	// Now is 25s, so lag should be exactly 20s
	lag = tl.EstimateLagSeconds(1050, 1200, now)
	expected := 20.0
	if math.IsNaN(lag) || math.Abs(lag-expected) > 0.01 {
		t.Errorf("expected lag ~%f, got %f", expected, lag)
	}

	// Test 3: Interpolate at offset 1150 (between 1100 and 1200, halfway -> t = 15s)
	// Now is 25s, lag should be 10s
	lag = tl.EstimateLagSeconds(1150, 1200, now)
	expected = 10.0
	if math.IsNaN(lag) || math.Abs(lag-expected) > 0.01 {
		t.Errorf("expected lag ~%f, got %f", expected, lag)
	}

	// Test 4: Extrapolate before p0 (offset 900 -> 100 offsets before 1000 at 10 msg/s -> -10s before baseTime)
	// Produced at t = -10s, now is 25s, lag should be 35s
	lag = tl.EstimateLagSeconds(900, 1200, now)
	expected = 35.0
	if math.IsNaN(lag) || math.Abs(lag-expected) > 0.01 {
		t.Errorf("expected lag ~%f, got %f", expected, lag)
	}
}

func TestTimeLagEstimator(t *testing.T) {
	estimator := NewTimeLagEstimator(5)
	baseTime := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	estimator.RecordLatestOffset("cluster-1", "topic-test", 0, 500, baseTime)
	estimator.RecordLatestOffset("cluster-1", "topic-test", 0, 600, baseTime.Add(10*time.Second))

	now := baseTime.Add(15 * time.Second)
	lag := estimator.EstimateLag("cluster-1", "topic-test", 0, 550, 600, now)

	// offset 550 was at t=5s, now=15s -> lag = 10s
	if math.IsNaN(lag) || math.Abs(lag-10.0) > 0.01 {
		t.Errorf("expected lag ~10s, got %f", lag)
	}

	// Unknown partition
	unknownLag := estimator.EstimateLag("cluster-1", "unknown-topic", 0, 10, 20, now)
	if !math.IsNaN(unknownLag) {
		t.Errorf("expected unknown lag for unknown topic, got %f", unknownLag)
	}
}
