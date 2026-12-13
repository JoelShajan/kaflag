package main

import (
	"encoding/json"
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
