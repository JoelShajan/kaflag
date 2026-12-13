package scaletest

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
)

type Band struct {
	Fraction float64 `json:"topic_fraction"`
	Min      int     `json:"min_partitions"`
	Max      int     `json:"max_partitions"`
}

type Profile struct {
	Clusters int    `json:"clusters"`
	Topics   int    `json:"topics_total"`
	Bands    []Band `json:"partition_bands"`
}

type Topic struct {
	Name       string `json:"name"`
	Partitions int    `json:"partitions"`
	Group      string `json:"group"`
}

func Load(path string) (Profile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Profile{}, err
	}
	var p Profile
	if err := json.Unmarshal(data, &p); err != nil {
		return p, err
	}
	if p.Clusters < 1 || p.Topics < 1 || p.Topics%p.Clusters != 0 {
		return p, fmt.Errorf("topics must divide across positive clusters")
	}
	total := 0
	for _, b := range p.Bands {
		count := float64(p.Topics/p.Clusters) * b.Fraction
		if b.Fraction <= 0 || b.Fraction > 1 || b.Min < 1 || b.Max < b.Min || b.Max > math.MaxInt32 || math.Abs(count-math.Round(count)) > 1e-8 {
			return p, fmt.Errorf("invalid or indivisible partition band")
		}
		total += int(math.Round(count))
	}
	if total != p.Topics/p.Clusters {
		return p, fmt.Errorf("partition bands must cover every topic")
	}
	return p, nil
}

func (p Profile) Layout(cluster, groups int) []Topic {
	topics := make([]Topic, 0, p.Topics/p.Clusters)
	for _, b := range p.Bands {
		n := int(math.Round(float64(p.Topics/p.Clusters) * b.Fraction))
		for i := 0; i < n; i++ {
			index := len(topics)
			topics = append(topics, Topic{
				Name:       fmt.Sprintf("kaflag-scale-c%d-t%04d", cluster, index),
				Partitions: b.Min + (2*i+1)*(b.Max-b.Min+1)/(2*n),
				Group:      fmt.Sprintf("kaflag-scale-c%d-g%03d", cluster, index%groups),
			})
		}
	}
	return topics
}

func (p Profile) Stage(cluster, groups, total int) ([]Topic, error) {
	if groups < 1 || total < p.Topics/10 || total > p.Topics || total*10%p.Topics != 0 {
		return nil, fmt.Errorf("stage must be a positive tenth of the full profile")
	}
	cut := total * 10 / p.Topics
	var topics []Topic
	for i, topic := range p.Layout(cluster, groups) {
		if (i%10+i/40)%10 < cut {
			topics = append(topics, topic)
		}
	}
	return topics, nil
}
