package impl

import (
	"bytes"
	"strings"
	"testing"
)

func TestPeakBufferingMemoryColumns(t *testing.T) {
	const input = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Sort",
"executionStats":{"Peak Buffering Memory Usage (KBytes)":{"total":"64.25"}}}]}`
	for _, tc := range []struct{ name, flag, want string }{
		{"table", "--disallow-unknown-stats", "Sort|64.25|64.25"},
		{"inline", "--inline-stats", "Sort (Peak=64.25, Peek=64.25)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"--tableless", tc.flag,
				"--custom-column", `{"name":"Operator","template":"{{.Text}}"}`,
				"--custom-column", `{"name":"Peak","template":"{{.ExecutionStats.PeakBufferingMemoryUsageKBytes.Total}}"}`,
				"--custom-column", `{"name":"Peek","template":"{{.ExecutionStats.PeekBufferingMemoryUsageKBytes.Total}}"}`,
			}
			var out, stderr bytes.Buffer
			if err := run(args, strings.NewReader(input), &out, &stderr); err != nil {
				t.Fatal(err)
			}
			if got := strings.TrimSpace(out.String()); got != tc.want || stderr.Len() != 0 {
				t.Fatalf("output=%q, stderr=%q, want %q", got, stderr.String(), tc.want)
			}
		})
	}
}
