package collector

import (
	"math"
	"sort"
	"sync"
	"time"
)

type OffsetPoint struct {
	Offset    int64
	Timestamp time.Time     // first observation of this end offset
	idle      time.Duration // time until the last observation at the same offset
}

type PartitionTimeline struct {
	points []OffsetPoint
	head   int
	size   int
}

func NewPartitionTimeline(maxPoints int) *PartitionTimeline {
	if maxPoints < 2 {
		maxPoints = 10
	}
	return &PartitionTimeline{points: make([]OffsetPoint, maxPoints)}
}

func (pt *PartitionTimeline) at(i int) OffsetPoint {
	return pt.points[(pt.head+i)%len(pt.points)]
}

func (pt *PartitionTimeline) Record(offset int64, now time.Time) {
	if offset < 0 {
		return
	}
	if pt.size > 0 {
		last := &pt.points[(pt.head+pt.size-1)%len(pt.points)]
		elapsed := now.Sub(last.Timestamp)
		if elapsed <= last.idle {
			return
		}
		if offset == last.Offset {
			last.idle = elapsed
			return
		}
		if offset < last.Offset {
			pt.head, pt.size = 0, 0
		}
	}
	if pt.size == len(pt.points) {
		pt.points[pt.head] = OffsetPoint{Offset: offset, Timestamp: now}
		pt.head = (pt.head + 1) % len(pt.points)
	} else {
		pt.points[(pt.head+pt.size)%len(pt.points)] = OffsetPoint{Offset: offset, Timestamp: now}
		pt.size++
	}
}

func (pt *PartitionTimeline) EstimateLagSeconds(committedOffset, latestOffset int64, now time.Time) float64 {
	if committedOffset < 0 || latestOffset < 0 {
		return math.NaN()
	}
	if committedOffset >= latestOffset {
		return 0
	}
	if pt.size < 2 {
		return math.NaN()
	}
	idx := sort.Search(pt.size, func(i int) bool { return pt.at(i).Offset >= committedOffset })
	if idx == pt.size {
		return math.NaN()
	}
	if idx == 0 {
		first, last := pt.at(0), pt.at(pt.size-1)
		rate := float64(last.Offset-first.Offset) / last.Timestamp.Sub(first.Timestamp).Seconds()
		return math.Max(0, now.Sub(first.Timestamp).Seconds()+float64(first.Offset-committedOffset)/rate)
	}
	a, b := pt.at(idx-1), pt.at(idx)
	// The commit is strictly above a. It could only have been reached
	// after the last poll still reporting a, even after hours of inactivity.
	start := a.Timestamp.Add(a.idle)
	ratio := float64(committedOffset-a.Offset) / float64(b.Offset-a.Offset)
	return math.Max(0, now.Sub(start).Seconds()-ratio*b.Timestamp.Sub(start).Seconds())
}

type partitionKey struct {
	cluster   string
	topic     string
	partition int32
}

type TimeLagEstimator struct {
	mu        sync.RWMutex
	maxPoints int
	timelines map[partitionKey]*PartitionTimeline
}

func NewTimeLagEstimator(maxPoints int) *TimeLagEstimator {
	return &TimeLagEstimator{maxPoints: maxPoints, timelines: make(map[partitionKey]*PartitionTimeline)}
}

func (e *TimeLagEstimator) RecordLatestOffset(cluster, topic string, partition int32, offset int64, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	key := partitionKey{cluster, topic, partition}
	tl := e.timelines[key]
	if tl == nil {
		tl = NewPartitionTimeline(e.maxPoints)
		e.timelines[key] = tl
	}
	tl.Record(offset, now)
}

func (e *TimeLagEstimator) EstimateLag(cluster, topic string, partition int32, committedOffset, latestOffset int64, now time.Time) float64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if tl := e.timelines[partitionKey{cluster, topic, partition}]; tl != nil {
		return tl.EstimateLagSeconds(committedOffset, latestOffset, now)
	}
	if committedOffset >= 0 && latestOffset >= 0 && committedOffset >= latestOffset {
		return 0
	}
	return math.NaN()
}

func (e *TimeLagEstimator) Prune(cluster string, contains func(string, int32) bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for key := range e.timelines {
		if key.cluster == cluster {
			if !contains(key.topic, key.partition) {
				delete(e.timelines, key)
			}
		}
	}
}
