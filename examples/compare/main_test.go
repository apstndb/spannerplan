package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apstndb/spannerplan/stats"
)

func compareFiles(t *testing.T, a, b string, flags ...string) (string, error) {
	t.Helper()
	dir := t.TempDir()
	for i, text := range []string{a, b} {
		path := filepath.Join(dir, fmt.Sprintf("plan%d.json", i))
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		flags = append(flags, path)
	}
	var out bytes.Buffer
	err := run(flags, &out)
	return out.String(), err
}

func TestCompare(t *testing.T) {
	const plan = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Scan",
      "executionStats":{"scanned_rows":{"total":"512"},"Seek Count":{"total":"1153"},"rows":{"total":"7"}}}]}`
	other := strings.Replace(plan, "1153", "641", 1)
	got, err := compareFiles(t, plan, other)
	if want := "root  Scan\n  scanned_rows  512 -> 512 (+0)\n  Seek Count  1153 -> 641 (-512)\n"; err != nil || got != want {
		t.Fatalf("output=%q err=%v", got, err)
	}
	got, err = compareFiles(t, plan, other, "--counter", "rows", "--counter", "Seek Count")
	if want := "root  Scan\n  rows  7 -> 7 (+0)\n  Seek Count  1153 -> 641 (-512)\n"; err != nil || got != want {
		t.Fatalf("explicit counters: output=%q err=%v", got, err)
	}
	got, err = compareFiles(t, plan, strings.Replace(other, "Scan", "Aggregate", 1))
	if got != "" || err == nil || !strings.Contains(err.Error(), "structure") {
		t.Fatalf("incompatible plans: output=%q err=%v", got, err)
	}
}

func TestCompareMissing(t *testing.T) {
	const missing = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Scan"}]}`
	const zero = `{"planNodes":[{"kind":"RELATIONAL","displayName":"Scan","executionStats":{"Seek Count":{"total":"0"}}}]}`
	for _, tc := range []struct{ a, b, want string }{
		{missing, zero, "root  Scan\n  Seek Count  missing -> 0\n"},
		{zero, missing, "root  Scan\n  Seek Count  0 -> missing\n"},
		{missing, missing, "No selected counters were reported.\n"},
	} {
		if got, err := compareFiles(t, tc.a, tc.b); err != nil || got != tc.want {
			t.Errorf("output=%q err=%v want=%q", got, err, tc.want)
		}
	}
}

func TestCompareSharedChild(t *testing.T) {
	const before = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Cross Apply","childLinks":[{"childIndex":1},{"childIndex":1,"type":"Map"}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"3"}}}]}`
	const after = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Cross Apply","childLinks":[{"childIndex":2},{"childIndex":2,"type":"Map"}]},
        {"index":1,"kind":"SCALAR","displayName":"Constant"},
        {"index":2,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"5"}}}]}`
	got, err := compareFiles(t, before, after, "--counter", "rows")
	if err != nil || !strings.Contains(got, "root/0  [Input] Scan") || !strings.Contains(got, "root/1  [Map] Scan") || strings.Count(got, "3 -> 5 (+2)") != 2 {
		t.Fatalf("renumbered occurrences: output=%q err=%v", got, err)
	}
	// The same structural signature can also represent two independent
	// scans. Their stats cannot be compared with a single shared counter.
	separate := strings.Replace(before, `"childIndex":1,"type"`, `"childIndex":2,"type"`, 1)
	separate = strings.TrimSuffix(separate, "]}") + `,{"index":2,"kind":"RELATIONAL","displayName":"Scan"}]}`
	got, err = compareFiles(t, before, separate, "--counter", "rows")
	if got != "" || err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("different sharing: output=%q err=%v", got, err)
	}
}

func TestCompareAmbiguousSiblings(t *testing.T) {
	const input = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Union All","childLinks":[{"childIndex":1},{"childIndex":2}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"3"}}},
        {"index":2,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"7"}}}]}`
	got, err := compareFiles(t, input, input, "--counter", "rows")
	if err != nil || strings.Count(got, "ambiguous") != 2 || strings.Contains(got, "->") {
		t.Fatalf("output=%q err=%v", got, err)
	}
}

func TestCompareDistinctBranches(t *testing.T) {
	// The two Union Input labels match. Only their descendants identify
	// which scan we are comparing.
	const input = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Union All","childLinks":[{"childIndex":1},{"childIndex":3}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Union Input","childLinks":[{"childIndex":2}]},
        {"index":2,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_type":"IndexScan","scan_target":"ByA"},"executionStats":{"scanned_rows":{"total":"3"}}},
        {"index":3,"kind":"RELATIONAL","displayName":"Union Input","childLinks":[{"childIndex":4}]},
        {"index":4,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_type":"IndexScan","scan_target":"ByB"},"executionStats":{"scanned_rows":{"total":"7"}}}]}`
	after := strings.Replace(input, `"total":"7"`, `"total":"9"`, 1)
	got, err := compareFiles(t, input, after)
	if err != nil || !strings.Contains(got, "root/0/0  Index Scan (Index: ByA)\n  scanned_rows  3 -> 3 (+0)") ||
		!strings.Contains(got, "root/1/0  Index Scan (Index: ByB)\n  scanned_rows  7 -> 9 (+2)") {
		t.Fatalf("distinct scans: output=%q err=%v", got, err)
	}

	// Counts and IDs alone must never break a tie.
	twins := strings.Replace(input, "ByB", "ByA", 1)
	got, err = compareFiles(t, twins, twins)
	if err != nil || strings.Count(got, "ambiguous") != 2 || strings.Contains(got, "->") {
		t.Fatalf("identical subtrees: output=%q err=%v", got, err)
	}
}

func TestCompareSiblingPredicates(t *testing.T) {
	const input = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Union All","childLinks":[{"childIndex":1},{"childIndex":3}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Scan","childLinks":[{"childIndex":2,"type":"Seek Condition"}],"executionStats":{"rows":{"total":"3"}}},
        {"index":2,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"($K = 1)"}},
        {"index":3,"kind":"RELATIONAL","displayName":"Scan","childLinks":[{"childIndex":4,"type":"Seek Condition"}],"executionStats":{"rows":{"total":"7"}}},
        {"index":4,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"($K = 2)"}}]}`
	after := strings.Replace(input, `"total":"7"`, `"total":"5"`, 1)
	got, err := compareFiles(t, input, after, "--counter", "rows")
	if err != nil || !strings.Contains(got, "root/0  Scan\n  rows  3 -> 3 (+0)") ||
		!strings.Contains(got, "root/1  Scan\n  rows  7 -> 5 (-2)") {
		t.Fatalf("different predicates: output=%q err=%v", got, err)
	}

	// The predicate nodes still have different IDs after this replacement.
	twins := strings.Replace(input, "($K = 2)", "($K = 1)", 1)
	got, err = compareFiles(t, twins, twins, "--counter", "rows")
	if err != nil || strings.Count(got, "ambiguous") != 2 || strings.Contains(got, "->") {
		t.Fatalf("identical predicates: output=%q err=%v", got, err)
	}
}

func TestCompareFlags(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"--counter", "bad"}, &out); err == nil || !strings.Contains(err.Error(), "unknown counter") || out.Len() != 0 {
		t.Fatalf("invalid selection: output=%q err=%v", out.String(), err)
	}
	if err := run([]string{"--help"}, &out); err != nil || !strings.Contains(out.String(), "Seek Count") {
		t.Fatalf("help: output=%q err=%v", out.String(), err)
	}
}

func TestDelta(t *testing.T) {
	for _, tc := range []struct{ before, after, unit, want string }{
		{"9007199254740992", "9007199254740993", "rows", " (+1)"},
		{"7", "5", "bytes", " (different units)"},
		{"unknown", "0", "rows", ""},
		{"0", "1.5", "rows", ""},
	} {
		a := stats.ExecutionStatsValue{Total: tc.before, Unit: "rows"}
		b := stats.ExecutionStatsValue{Total: tc.after, Unit: tc.unit}
		if got := delta(a, b); got != tc.want {
			t.Errorf("%+v got %q", tc, got)
		}
	}
}
