package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSampleValueRejectsUnknown(t *testing.T) {
	for _, number := range []string{"NaN", "+Inf", "-Inf", "broken"} {
		raw, _ := json.Marshal(number)
		if _, err := value(sample{Value: []json.RawMessage{json.RawMessage("0"), raw}}); err == nil {
			t.Errorf("accepted invalid verification value %s", number)
		}
	}
	if got, err := value(sample{Value: []json.RawMessage{json.RawMessage("0"), json.RawMessage(`"123.5"`)}}); err != nil || got != 123.5 {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestDemoStartup(t *testing.T) {
	for _, tc := range []struct {
		up, lag string
		ready   bool
	}{
		{"0", "1", false},
		{"1", "NaN", false},
		{"1", "+Inf", false},
		{"1", "0", true},
		{"1", "40", true},
	} {
		t.Run(tc.up+"-"+tc.lag, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var n string
				switch r.URL.Query().Get("query") {
				case `up{job="kaflag"}`:
					n = tc.up
				case demoLag:
					n = tc.lag
				default:
					http.Error(w, "unexpected query", 400)
					return
				}
				fmt.Fprintf(w, `{"status":"success","data":{"result":[{"value":[1,%q]}]}}`, n)
			}))
			defer srv.Close()
			v := verifier{client: srv.Client(), prometheus: srv.URL}
			if err := v.ready(t.Context()); (err == nil) != tc.ready {
				t.Fatalf("ready error = %v, want ready %t", err, tc.ready)
			}
		})
	}
}
