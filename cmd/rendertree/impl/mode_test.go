package impl

import (
	"bytes"
	"strings"
	"testing"
)

func TestDMLPlanWithRootStats(t *testing.T) {
	const input = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Apply Mutations",
"executionStats":{"execution_summary":{"num_executions":"1"},"rows":{"total":"0","unit":"rows"}}}]}`
	render := func(args ...string) string {
		t.Helper()
		var out, stderr bytes.Buffer
		if err := run(args, strings.NewReader(input), &out, &stderr); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	auto, plan, profile := render("--mode=AUTO"), render("--mode=PLAN"), render("--mode=PROFILE")
	if render() != auto || auto != profile || !strings.Contains(plan, "Apply Mutations") {
		t.Fatalf("auto=%q plan=%q profile=%q", auto, plan, profile)
	}
	for _, column := range []string{"Rows", "Exec.", "Latency"} {
		if strings.Contains(plan, column) || !strings.Contains(profile, column) {
			t.Errorf("column %q: plan=%q profile=%q", column, plan, profile)
		}
	}
	var help bytes.Buffer
	if err := run([]string{"--help"}, strings.NewReader(""), &bytes.Buffer{}, &help); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"first node", "executionStats", "--mode=PLAN", "--mode=PROFILE"} {
		if !strings.Contains(help.String(), s) {
			t.Errorf("missing %q in --help", s)
		}
	}
}
