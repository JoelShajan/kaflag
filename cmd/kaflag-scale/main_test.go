package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVerifyExportRejectsIncorrectOrIncompleteSamples(t *testing.T) {
	valid := "kaflag_cluster_up{cluster_name=\"scale-1\"} 1\n" +
		"kafka_consumergroup_group_lag{cluster_name=\"scale-1\",group=\"g\",topic=\"t\",partition=\"0\"} 30\n"
	truth := map[int]map[string]map[int32]position{1: {"t": {0: {Produced: 100, Committed: 70}}}}
	for _, tc := range []struct {
		name, body string
		wantError  bool
	}{
		{"correct", valid, false},
		{"wrong", strings.ReplaceAll(valid, " 30", " 29"), true},
		{"unknown", strings.ReplaceAll(valid, " 30", " NaN"), true},
		{"duplicate", valid + strings.Split(valid, "\n")[1] + "\n", true},
		{"down", strings.ReplaceAll(valid, "} 1", "} 0"), true},
		{"missing", "kaflag_cluster_up{cluster_name=\"scale-1\"} 1\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(tc.body)) }))
			defer server.Close()
			err := verifyExport(context.Background(), server.Client(), server.URL, truth)
			if (err != nil) != tc.wantError {
				t.Fatalf("error=%v", err)
			}
		})
	}
}

func TestStreamingSamplerKeepsOnlyOperationalValues(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("# HELP example example\nprocess_resident_memory_bytes 42\nkaflag_cluster_up{cluster_name=\"scale-1\"} 1\nkafka_consumergroup_group_lag_seconds{group=\"g\"} NaN\n"))
	}))
	defer server.Close()
	result, err := readMetrics(context.Background(), server.Client(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if result["samples"] != 3 || len(result["values"].(map[string]float64)) != 2 {
		t.Fatalf("result=%v", result)
	}
}
