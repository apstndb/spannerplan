package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/apstndb/protoyaml"
)

const batchPlan = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Create Batch","childLinks":[{"childIndex":1}],
   "executionStats":{"Number of Batches":{"total":"1"}}},
  {"index":1,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"SouthRows","subquery_cluster_node":"1"},
   "childLinks":[{"childIndex":2,"type":"Seek Condition"}],
   "executionStats":{"scanned_rows":{"total":"13600","unit":"rows"}}},
  {"index":2,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"($K = @k)"}}]}`

func facetReport(t *testing.T, a, b string, flags ...string) string {
	t.Helper()
	got, err := compareFiles(t, a, b, append([]string{"--facets"}, flags...)...)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func replaceOnce(t *testing.T, s, old, new string) string {
	t.Helper()
	if strings.Count(s, old) != 1 {
		t.Fatalf("want one %q", old)
	}
	return strings.Replace(s, old, new, 1)
}

func TestFacetsAreIndependent(t *testing.T) {
	advised := `{"queryPlan":` + replaceOnce(t, batchPlan, `{"planNodes"`, `{"queryAdvice":{"indexAdvice":[{"ddl":["CREATE INDEX I ON T(K)"],"improvementFactor":1.5}]},"planNodes"`) + `}`
	for _, tc := range []struct{ name, a, b, want string }{
		{"same", batchPlan, batchPlan, "relational: equal\nscalars: equal\nadvice: not reported\ncounters: equal\n"},
		{"child total", batchPlan, replaceOnce(t, batchPlan, "13600", "726"),
			"relational: equal\nscalars: equal\nadvice: not reported\ncounters: different\n  root/0  scanned_rows.total  \"13600\" -> \"726\"\n"},
		{"missing is not zero", replaceOnce(t, batchPlan, "13600", "0"), replaceOnce(t, batchPlan, `"scanned_rows":{"total":"13600","unit":"rows"}`, ""),
			"relational: equal\nscalars: equal\nadvice: not reported\ncounters: different\n  root/0  scanned_rows.total  \"0\" -> missing\n  root/0  scanned_rows.unit  \"rows\" -> missing\n"},
		{"expression", batchPlan, replaceOnce(t, batchPlan, "= @k", "> @k"),
			"relational: equal\nscalars: different\n  root/0  scalar[0]  [Seek Condition] Function: ($K = @k) -> [Seek Condition] Function: ($K > @k)\nadvice: not reported\ncounters: equal\n  counters below scalar expressions not compared because the expressions differ\n"},
		{"operator", batchPlan, replaceOnce(t, batchPlan, "SouthRows", "NorthRows"),
			"relational: different\n  root/0  Scan {\"scan_target\":\"SouthRows\"} -> Scan {\"scan_target\":\"NorthRows\"}\nscalars: equal\nadvice: not reported\ncounters: not reported\n  operator counters not compared because the relational steps differ\n"},
		{"advice", batchPlan, advised,
			"relational: equal\nscalars: equal\nadvice: different\n  queryAdvice.indexAdvice  missing -> [{\"ddl\":[\"CREATE INDEX I ON T(K)\"],\"improvementFactor\":1.5}]\ncounters: equal\n"},
		{"empty advice", batchPlan, replaceOnce(t, batchPlan, `{"planNodes"`, `{"queryAdvice":{},"planNodes"`),
			"relational: equal\nscalars: equal\nadvice: different\n  queryAdvice  missing -> {}\ncounters: equal\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := facetReport(t, tc.a, tc.b); got != tc.want {
				t.Errorf("got:\n%s\nwant:\n%s", got, tc.want)
			}
		})
	}
	got := facetReport(t, batchPlan, replaceOnce(t, batchPlan, "13600", "726"), "--counter", "rows")
	if !strings.HasSuffix(got, "counters: not reported\n  \"rows\" is not reported in either input\n") {
		t.Errorf("unselected counter:\n%s", got)
	}
}

func TestFacetsKeepUnrecognizedInput(t *testing.T) {
	future := replaceOnce(t, batchPlan, `"displayName":"Create Batch"`, `"displayName":"Create Batch","futureField": {"n": 9007199254740993.0}`)
	future = replaceOnce(t, future, `"index":1,"kind":"RELATIONAL"`, `"index":1,"kind":"FUTURE_KIND"`)
	future = replaceOnce(t, future, `{"planNodes"`, "{\n\t\"futurePlan\" : [ 1 ], \"planNodes\"")
	doc, err := parseDocument([]byte(future))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(doc.Input, []byte(future)) {
		t.Error("changed the original input")
	}
	want := []entry{
		{path: "futurePlan", value: "[1]"},
		{path: "planNodes[0].futureField", value: `{"n":9007199254740993.0}`},
		{path: "planNodes[1].kind", value: `"FUTURE_KIND"`},
	}
	for i, e := range want {
		if i >= len(doc.unrecognized) || doc.unrecognized[i] != e {
			t.Fatalf("got %v, want %v", doc.unrecognized, want)
		}
	}
	got := facetReport(t, batchPlan, future)
	for _, part := range []string{
		"unrecognized input, not part of any facet\n",
		"  planNodes[0].futureField  missing -> {\"n\":9007199254740993.0}\n",
		"  root/0  Scan {\"scan_target\":\"SouthRows\"} -> Scan (kind \"FUTURE_KIND\") {\"scan_target\":\"SouthRows\"}\n",
	} {
		if !strings.Contains(got, part) {
			t.Errorf("output lacks %q:\n%s", part, got)
		}
	}
	if got := facetReport(t, future, future); !strings.Contains(got, "  futurePlan  [1] in both\n") {
		t.Errorf("hid equal unrecognized input:\n%s", got)
	}
}

func TestFacetInputForms(t *testing.T) {
	stats := `{"queryPlan":` + batchPlan + `,"queryStats":{"rows_scanned":"13600","query_text":"SELECT 1"}}`
	snake := strings.NewReplacer("planNodes", "plan_nodes", "queryPlan", "query_plan", "queryStats", "query_stats", "displayName", "display_name",
		"childLinks", "child_links", "childIndex", "child_index", "shortRepresentation", "short_representation", "executionStats", "execution_stats").Replace(stats)
	result := `{"metadata":{"rowType":{"fields":[{"name":"a","type":{"code":"INT64"}}]}},"rows":[["1"]],"stats":` + stats + `}`
	const equal = "relational: equal\nscalars: equal\nadvice: not reported\ncounters: equal\n"
	for name, other := range map[string]string{"snake case": snake, "result set": result, "query text": strings.Replace(stats, "SELECT 1", "SELECT 2", 1)} {
		if got := facetReport(t, stats, other); got != equal {
			t.Errorf("%s:\n%s", name, got)
		}
	}
	if got := facetReport(t, batchPlan, stats); !strings.Contains(got, "query  rows_scanned  missing -> \"13600\"") {
		t.Errorf("bare plan:\n%s", got)
	}
	for name, bad := range map[string]string{
		"YAML":              "planNodes:\n- kind: RELATIONAL\n  displayName: Scan\n",
		"duplicate key":     replaceOnce(t, batchPlan, `"displayName":"Scan"`, `"displayName":"Scan","displayName":"Other"`),
		"both spellings":    replaceOnce(t, batchPlan, `"displayName":"Scan"`, `"displayName":"Scan","display_name":"Scan"`),
		"trailing data":     batchPlan + "{}",
		"mismatched index":  replaceOnce(t, batchPlan, `"index":1`, `"index":2`),
		"cycle":             replaceOnce(t, batchPlan, `"childIndex":2`, `"childIndex":0`),
		"array":             "[]",
		"unrelated wrapper": `{"plan":` + batchPlan + `}`,
	} {
		if got, err := compareFiles(t, bad, bad, "--facets"); err == nil || got != "" {
			t.Errorf("%s: accepted, output %q", name, got)
		}
	}
}

func TestFacetsDoNotPairByIDOrCounter(t *testing.T) {
	const twins = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Union All","childLinks":[{"childIndex":1},{"childIndex":2}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"3"}}},
        {"index":2,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"7"}}}]}`
	got := facetReport(t, twins, strings.Replace(twins, `"7"`, `"9"`, 1))
	if strings.Contains(got, "->") || strings.Count(got, "ambiguous siblings") != 2 {
		t.Errorf("twins:\n%s", got)
	}
	shared := replaceOnce(t, twins, `{"childIndex":2}`, `{"childIndex":1}`)
	if got := facetReport(t, twins, shared); !strings.Contains(got, "root/1  Scan -> Scan, same node as root/0") {
		t.Errorf("shared child:\n%s", got)
	}
}

func TestFacetsOfRealProfile(t *testing.T) {
	yaml, err := os.ReadFile("../../cmd/rendertree/impl/testdata/distributed_cross_apply_profile.yaml")
	if err != nil {
		t.Fatal(err)
	}
	plan, err := protoyaml.YAMLToJSON(yaml)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := parseDocument(plan)
	if err != nil {
		t.Fatal(err)
	}
	f, err := doc.facets()
	if err != nil || len(f.relational) < 10 || len(f.scalars) == 0 || len(f.counters) == 0 || len(doc.unrecognized) != 0 {
		t.Fatalf("facets %d/%d/%d, unrecognized %v, err %v", len(f.relational), len(f.scalars), len(f.counters), doc.unrecognized, err)
	}
	if got := facetReport(t, string(plan), string(plan)); strings.Contains(got, "different") || strings.Contains(got, "->") {
		t.Errorf("same profile:\n%s", got)
	}

	// Change one scan total and leave its batch operator alone.
	var changed map[string]any
	if err := json.Unmarshal(plan, &changed); err != nil {
		t.Fatal(err)
	}
	edited := false
	stats, ok := changed["stats"].(map[string]any)
	if !ok {
		stats = changed
	}
	qp, ok := stats["queryPlan"].(map[string]any)
	if !ok {
		qp = stats
	}
	for _, n := range qp["planNodes"].([]any) {
		counters, _ := n.(map[string]any)["executionStats"].(map[string]any)
		if rows, ok := counters["scanned_rows"].(map[string]any); ok && !edited {
			rows["total"], edited = "123456", true
		}
	}
	after, err := json.Marshal(changed)
	if err != nil || !edited {
		t.Fatalf("no scan to edit: %v", err)
	}
	got := facetReport(t, string(plan), string(after), "--counter", "scanned_rows")
	if !strings.Contains(got, "relational: equal\nscalars: equal\n") || strings.Count(got, "->") != 1 || !strings.Contains(got, `-> "123456"`) {
		t.Errorf("one changed scan:\n%s", got)
	}
}

func TestFacetsOfVisibleScalars(t *testing.T) {
	const plan = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Serialize Result","childLinks":[{"childIndex":1,"type":"Scalar"},{"childIndex":2,"type":"Scalar"},{"childIndex":5}]},
  {"index":1,"kind":"SCALAR","displayName":"Array Subquery","shortRepresentation":{"description":"$sv_1"},"childLinks":[{"childIndex":3}],"executionStats":{"rows":{"total":"3"}}},
  {"index":2,"kind":"SCALAR","displayName":"Array Subquery","shortRepresentation":{"description":"$sv_2"},"childLinks":[{"childIndex":4}],"executionStats":{"rows":{"total":"7"}}},
  {"index":3,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"A"}},
  {"index":4,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"B"}},
  {"index":5,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"$x","subqueries":{"q":1}}}]}`
	got := facetReport(t, plan, replaceOnce(t, plan, `"$sv_1"`, `"$sv_9"`))
	if !strings.HasPrefix(got, "relational: equal\nscalars: different\n  root/0  expression  $sv_1 -> $sv_9\nadvice: not reported\ncounters: equal\n") {
		t.Errorf("description:\n%s", got)
	}
	snake := strings.NewReplacer("shortRepresentation", "short_representation").Replace(plan)
	if got := facetReport(t, plan, snake); strings.Contains(got, "different") {
		t.Errorf("spelling:\n%s", got)
	}
	got = facetReport(t, plan, replaceOnce(t, plan, `{"q":1}`, `{"q":2}`))
	if !strings.Contains(got, "scalars: different\n  root  scalar[0]  subquery \"q\"  root/0 -> root/1\n") {
		t.Errorf("subquery target:\n%s", got)
	}
	got = facetReport(t, plan, replaceOnce(t, plan, `"total":"7"`, `"total":"8"`))
	if !strings.Contains(got, "scalars: equal\n") || !strings.Contains(got, `  root/1  rows.total  "7" -> "8"`) {
		t.Errorf("counter:\n%s", got)
	}

	// The same plan with nodes 1 to 5 numbered in reverse.
	const renumbered = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Serialize Result","childLinks":[{"childIndex":5,"type":"Scalar"},{"childIndex":4,"type":"Scalar"},{"childIndex":1}]},
  {"index":1,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"$x","subqueries":{"q":5}}},
  {"index":2,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"B"}},
  {"index":3,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"A"}},
  {"index":4,"kind":"SCALAR","displayName":"Array Subquery","shortRepresentation":{"description":"$sv_2"},"childLinks":[{"childIndex":2}],"executionStats":{"rows":{"total":"7"}}},
  {"index":5,"kind":"SCALAR","displayName":"Array Subquery","shortRepresentation":{"description":"$sv_1"},"childLinks":[{"childIndex":3}],"executionStats":{"rows":{"total":"3"}}}]}`
	if got := facetReport(t, plan, renumbered); strings.Contains(got, "different") {
		t.Errorf("renumbered nodes:\n%s", got)
	}
}

func TestFacetCounterNames(t *testing.T) {
	plan := replaceOnce(t, batchPlan, `"Number of Batches":{"total":"1"}`,
		`"Number of Batches":{"total":"1"},"a.b":{"total":"1"},"two  spaces":{"total":"1"}`)
	before := `{"queryPlan":` + plan + `,"queryStats":{"rows_scanned":"5","query_text":"SELECT 1"}}`
	after := strings.NewReplacer(`"1"`, `"2"`, `"5"`, `"6"`, "13600", "726", "SELECT 1", "SELECT 2").Replace(before)
	for name, want := range map[string]string{
		"rows_scanned":            "  query  rows_scanned  \"5\" -> \"6\"\n",
		"Number of Batches":       "  root  Number of Batches.total  \"1\" -> \"2\"\n",
		"Number of Batches.total": "  root  Number of Batches.total  \"1\" -> \"2\"\n",
		"a.b":                     "  root  \"a.b\".total  \"1\" -> \"2\"\n",
		"two  spaces":             "  root  two  spaces.total  \"1\" -> \"2\"\n",
		"scanned_rows":            "  root/0  scanned_rows.total  \"13600\" -> \"726\"\n",
	} {
		got := facetReport(t, before, after, "--counter", name)
		if !strings.HasSuffix(got, "counters: different\n"+want) {
			t.Errorf("%s:\n%s", name, got)
		}
	}
	if got := facetReport(t, before, after); strings.Contains(got, "SELECT") {
		t.Errorf("compared the query text:\n%s", got)
	}
	// Neither a typo nor query_text may pass for equal counters.
	got := facetReport(t, before, before, "--counter", "rows_scaned", "--counter", "rows_scanned")
	if !strings.HasSuffix(got, "counters: equal\n  \"rows_scaned\" is not reported in either input\n") {
		t.Errorf("unknown name:\n%s", got)
	}
	for _, name := range []string{"query_text", ""} {
		if _, err := compareFiles(t, before, after, "--facets", "--counter", name); err == nil {
			t.Errorf("accepted %q", name)
		}
	}
	// The default mode still accepts only its own counters, wherever the flag is.
	const wantErr = `invalid value "rows_scanned" for flag -counter: unknown counter "rows_scanned"`
	if _, err := compareFiles(t, before, after, "--counter", "rows_scanned"); err == nil || err.Error() != wantErr {
		t.Errorf("default mode: %v", err)
	}
	if _, err := compareFiles(t, before, after, "--counter", "rows_scanned", "--facets"); err != nil {
		t.Errorf("flag order: %v", err)
	}
}

func TestFacetsOfOperatorsBelowHiddenScalars(t *testing.T) {
	// Synthetic: a hidden Function whose subquery is a relational child.
	const plan = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Filter","childLinks":[{"childIndex":1,"type":"Condition"}]},
  {"index":1,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"f"},"childLinks":[{"childIndex":2}]},
  {"index":2,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"A"},"executionStats":{"rows":{"total":"3"}}}]}`
	got := facetReport(t, plan, replaceOnce(t, plan, `"A"`, `"B"`))
	if !strings.HasPrefix(got, "relational: different\n  root  scalar[0]/0  Scan {\"scan_target\":\"A\"} -> Scan {\"scan_target\":\"B\"}\nscalars: equal\n") {
		t.Errorf("operator:\n%s", got)
	}
	changed := replaceOnce(t, plan, `"3"`, `"4"`)
	if got := facetReport(t, plan, changed); !strings.HasSuffix(got, "counters: different\n  root  scalar[0]/0  rows.total  \"3\" -> \"4\"\n") {
		t.Errorf("counter:\n%s", got)
	}
	got = facetReport(t, plan, replaceOnce(t, changed, `"f"`, `"g"`))
	if !strings.HasPrefix(got, "relational: equal\nscalars: different\n") || strings.Contains(got, `"4"`) {
		t.Errorf("different expression:\n%s", got)
	}
}

func TestFacetsOfRepeatedLinks(t *testing.T) {
	// Both links reach one Scan, so its counters are not ambiguous.
	const shared = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Union All","childLinks":[{"childIndex":1},{"childIndex":1}]},
  {"index":1,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"3"}}}]}`
	got := facetReport(t, shared, replaceOnce(t, shared, `"3"`, `"4"`))
	if want := "counters: different\n  root/0  rows.total  \"3\" -> \"4\"\n  root/1  rows.total  \"3\" -> \"4\"\n"; !strings.HasSuffix(got, want) {
		t.Errorf("shared node:\n%s", got)
	}
	// A third link to an identical but separate Scan makes all three ambiguous.
	mixed := replaceOnce(t, shared, `{"childIndex":1}]`, `{"childIndex":1},{"childIndex":2}]`)
	mixed = replaceOnce(t, mixed, `{"total":"3"}}}`, `{"total":"3"}}},{"index":2,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"rows":{"total":"9"}}}`)
	if got := facetReport(t, mixed, mixed); strings.Count(got, "ambiguous siblings") != 3 {
		t.Errorf("mixed links:\n%s", got)
	}
}
