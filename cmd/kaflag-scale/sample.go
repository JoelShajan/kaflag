package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func sample(ctx context.Context, url string) error {
	client := &http.Client{Timeout: 30 * time.Second}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		start := time.Now()
		result, err := readMetrics(ctx, client, url)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			_ = emit(map[string]any{"kind": "sample_error", "time": start.UTC(), "error": err.Error()})
		} else {
			result["kind"], result["time"], result["http_ms"] = "streamed_scrape", start.UTC(), float64(time.Since(start).Microseconds())/1000
			if err := emit(result); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func readMetrics(ctx context.Context, client *http.Client, url string) (map[string]any, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("metrics HTTP %d", resp.StatusCode)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 1<<20)
	samples := 0
	var size int64
	values := make(map[string]float64)
	for scanner.Scan() {
		line := scanner.Bytes()
		size += int64(len(line) + 1)
		if len(line) == 0 || line[0] == '#' {
			continue
		}
		samples++
		if !bytes.HasPrefix(line, []byte("process_")) && !bytes.HasPrefix(line, []byte("kaflag_")) {
			continue
		}
		text := string(line)
		split := strings.LastIndexByte(text, ' ')
		if split < 0 {
			return nil, fmt.Errorf("invalid metric line")
		}
		value, err := strconv.ParseFloat(text[split+1:], 64)
		if err != nil {
			return nil, err
		}
		values[text[:split]] = value
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return map[string]any{"samples": samples, "http_bytes": size, "values": values}, nil
}
