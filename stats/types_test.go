package stats_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/apstndb/spannerplan/stats"
)

func TestPeakBufferingMemoryUsageKBytes(t *testing.T) {
	const key = "Peak Buffering Memory Usage (KBytes)"
	var s stats.ExecutionStats
	if err := json.Unmarshal([]byte(`{"Peak Buffering Memory Usage (KBytes)":{"total":"0"}}`), &s); err != nil {
		t.Fatal(err)
	}
	if got := s.PeakBufferingMemoryUsageKBytes().Total; got != "0" {
		t.Errorf("Peak total=%q, want 0", got)
	}
	s.PeekBufferingMemoryUsageKBytes.Total = "64"
	if got := s.PeakBufferingMemoryUsageKBytes().Total; got != "64" {
		t.Errorf("Peak total=%q, want 64", got)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(raw), key) != 1 || strings.Contains(string(raw), "Peek") {
		t.Errorf("expected one canonical wire key for buffering memory: %s", raw)
	}
}
