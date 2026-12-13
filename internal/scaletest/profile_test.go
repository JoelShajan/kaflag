package scaletest

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRejectOversizedPartitionCount(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profile.json")
	data := []byte(`{"clusters":1,"topics_total":1,"partition_bands":[{"topic_fraction":1,"min_partitions":1,"max_partitions":2147483648}]}`)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil {
		t.Fatal("accepted a partition count outside the Kafka int32 range")
	}
}

func TestTargetDistribution(t *testing.T) {
	p, err := Load("../../tests/scale/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	var bands [3]int
	partitions := 0
	for c := 1; c <= p.Clusters; c++ {
		layout := p.Layout(c, 40)
		groups := make(map[string]bool)
		for _, topic := range layout {
			groups[topic.Group] = true
			partitions += topic.Partitions
			switch {
			case topic.Partitions >= 3 && topic.Partitions < 12:
				bands[0]++
			case topic.Partitions < 50:
				bands[1]++
			case topic.Partitions <= 200:
				bands[2]++
			default:
				t.Fatalf("invalid topic: %+v", topic)
			}
		}
		if len(groups) != 40 {
			t.Fatalf("groups=%d", len(groups))
		}
	}
	if bands != [3]int{4000, 500, 500} || partitions != 105750 {
		t.Fatalf("bands=%v partitions=%d", bands, partitions)
	}
}

func TestStagesPreserveTopicsAndCoverGroups(t *testing.T) {
	p, err := Load("../../tests/scale/profile.json")
	if err != nil {
		t.Fatal(err)
	}
	previous := make(map[string]int)
	for _, size := range []int{500, 1000, 2500, 5000} {
		topics, err := p.Stage(1, 40, size)
		if err != nil {
			t.Fatal(err)
		}
		current := make(map[string]int)
		groups := make(map[string]bool)
		for _, topic := range topics {
			current[topic.Name] = topic.Partitions
			groups[topic.Group] = true
		}
		if len(topics) != size/5 || len(groups) != 40 {
			t.Fatalf("size=%d topics=%d groups=%d", size, len(topics), len(groups))
		}
		for topic, partitions := range previous {
			if current[topic] != partitions {
				t.Fatalf("stage changed %s", topic)
			}
		}
		previous = current
	}
}
