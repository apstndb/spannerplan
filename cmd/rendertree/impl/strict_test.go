package impl

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestTemplateErrors(t *testing.T) {
	const input = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Root","childLinks":[{"childIndex":1}]},
        {"kind":"RELATIONAL","displayName":"Scan","index":1}]}`
	for _, tc := range []struct {
		placement               string
		inline, strict, wantErr bool
	}{
		{"NEVER", false, false, true},
		{"NEVER", true, true, true},
		{"ALWAYS", false, false, false},
		{"ALWAYS", false, true, true},
		{"CAN", false, true, true},
		{"CAN", true, true, true},
		{"CAN", true, false, false},
	} {
		t.Run(fmt.Sprintf("%s/inline=%t/strict=%t", tc.placement, tc.inline, tc.strict), func(t *testing.T) {
			args := []string{"--tableless", "--custom-column", `{"name":"Operator","template":"{{.Text}}"}`,
				"--custom-column", `{"name":"Bad","template":"{{if .ID}}{{.NoSuchField}}{{else}}ok{{end}}","inline":"` + tc.placement + `"}`}
			if tc.inline {
				args = append(args, "--inline-stats")
			}
			if tc.strict {
				args = append(args, "--strict-templates")
			}
			var out, stderr bytes.Buffer
			err := run(args, strings.NewReader(input), &out, &stderr)
			if tc.wantErr {
				if err == nil || !strings.Contains(err.Error(), `column "Bad"`) || !strings.Contains(err.Error(), "node 1") || !strings.Contains(err.Error(), "NoSuchField") || out.Len() != 0 {
					t.Fatalf("want column and node error before any output, got err=%v stdout=%q", err, out.String())
				}
				return
			}
			if err != nil || !strings.Contains(out.String(), "Bad=ok") || !strings.Contains(out.String(), "Scan") {
				t.Fatalf("want successful partial inline render, got err=%v stdout=%q", err, out.String())
			}
		})
	}
}

func TestStrictTemplatesMissingMetric(t *testing.T) {
	const input = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Scan"}]}`
	for _, placement := range []string{"NEVER", "ALWAYS"} {
		t.Run(placement, func(t *testing.T) {
			args := []string{"--tableless", "--strict-templates", "--custom-column", `{"name":"Operator","template":"{{.Text}}"}`,
				"--custom-column", `{"name":"Seeks","template":"{{.ExecutionStats.SeekCount.Total}}","inline":"` + placement + `"}`}
			var out, stderr bytes.Buffer
			err := run(args, strings.NewReader(input), &out, &stderr)
			if err != nil || strings.TrimSpace(out.String()) != "Scan" || stderr.Len() != 0 {
				t.Fatalf("missing metric should be blank, got err=%v stdout=%q stderr=%q", err, out.String(), stderr.String())
			}
		})
	}
}
