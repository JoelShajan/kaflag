package app

import "testing"

func TestCLIExitCodes(t *testing.T) {
	for _, key := range []string{"KAFKA_BROKERS", "SERVER_PORT", "LOG_LEVEL", "LOG_FORMAT", "OTLP_ENABLED", "OTLP_ENDPOINT"} {
		t.Setenv(key, "")
	}
	const example = "../../config.example.yaml"
	for _, tc := range []struct {
		name string
		args []string
		want int
	}{
		{"help", []string{"-h"}, 0},
		{"version without config", []string{"-version"}, 0},
		{"validate offline", []string{"-config", example, "-check-config"}, 0},
		{"invalid override", []string{"-config", example, "-port", "0", "-check-config"}, 1},
		{"missing file", []string{"-config", "does-not-exist.yaml", "-check-config"}, 1},
		{"unknown flag", []string{"-unknown"}, 2},
		{"misplaced path", []string{example, "-check-config"}, 2},
		{"trailing argument", []string{"-version", "unexpected"}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Run(tc.args); got != tc.want {
				t.Fatalf("exit code %d, want %d", got, tc.want)
			}
		})
	}
}
