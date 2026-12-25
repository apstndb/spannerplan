// Command compare shows selected counters from two structurally matching plans.
// Run go run ./examples/compare --counter 'Seek Count' before.json after.json.
// Add --facets to compare relational steps, scalar expressions, query advice
// and counters separately, even when the plan structures differ.
package main

import (
	"flag"
	"fmt"
	"io"
	"math/big"
	"os"
	"slices"
	"strings"

	"github.com/apstndb/spannerplan"
	"github.com/apstndb/spannerplan/plantree"
	"github.com/apstndb/spannerplan/stats"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type counter struct {
	name  string
	value func(*stats.ExecutionStats) stats.ExecutionStatsValue
}

// Select counts, leaving latency distributions and gauges to the caller.
var counters = []counter{
	{"scanned_rows", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.ScannedRows }},
	{"Seek Count", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.SeekCount }},
	{"rows", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.Rows }},
	{"filtered_rows", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.FilteredRows }},
	{"deleted_rows", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.DeletedRows }},
	{"HashJoin Extra Build Passes", func(s *stats.ExecutionStats) stats.ExecutionStatsValue { return s.HashJoinExtraBuildPasses }},
	{"execution_summary.num_executions", func(s *stats.ExecutionStats) stats.ExecutionStatsValue {
		return stats.ExecutionStatsValue{Total: s.ExecutionSummary.NumExecutions}
	}},
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("compare", flag.ContinueOnError)
	// Return invalid selections to main once. Only help belongs on stdout.
	var usage strings.Builder
	fs.SetOutput(&usage)
	var selected []counter
	var names, requested []string
	var unknown error
	for _, c := range counters {
		names = append(names, c.name)
	}
	fs.Func("counter", "Select a counter (repeatable): "+strings.Join(names, ", "), func(name string) error {
		requested = append(requested, name)
		if i := slices.Index(names, name); i >= 0 {
			selected = append(selected, counters[i])
		} else if unknown == nil {
			// Facets accept any name, and --facets can come later.
			unknown = fmt.Errorf("invalid value %q for flag -counter: unknown counter %q", name, name)
		}
		return nil
	})
	byFacet := fs.Bool("facets", false, "Compare relational steps, scalar expressions, advice and counters separately (JSON input only, all counters unless --counter gives exact names, which can be any reported counter)")
	err := fs.Parse(args)
	if unknown != nil && !*byFacet {
		return unknown
	}
	if err != nil {
		if err == flag.ErrHelp {
			_, err = io.WriteString(out, usage.String())
		}
		return err
	}
	if fs.NArg() != 2 {
		return fmt.Errorf("usage: compare [-facets] [-counter name]... before.json after.json")
	}
	if *byFacet {
		if slices.Contains(requested, "") || slices.Contains(requested, queryText) {
			return fmt.Errorf("--counter needs a counter name, and %s is not a counter", queryText)
		}
		return runFacets(fs.Arg(0), fs.Arg(1), requested, out)
	}
	if len(selected) == 0 {
		selected = counters[:2]
	}
	before, err := load(fs.Arg(0))
	if err != nil {
		return fmt.Errorf("%s: %w", fs.Arg(0), err)
	}
	after, err := load(fs.Arg(1))
	if err != nil {
		return fmt.Errorf("%s: %w", fs.Arg(1), err)
	}
	text, err := compare(before, after, selected)
	if err != nil {
		return err
	}
	_, err = io.WriteString(out, text)
	return err
}

func runFacets(before, after string, selected []string, out io.Writer) error {
	a, err := loadDocument(before)
	if err != nil {
		return fmt.Errorf("%s: %w", before, err)
	}
	b, err := loadDocument(after)
	if err != nil {
		return fmt.Errorf("%s: %w", after, err)
	}
	text, err := compareFacets(a, b, selected)
	if err != nil {
		return err
	}
	_, err = io.WriteString(out, text)
	return err
}

func load(path string) (*spannerplan.QueryPlan, error) {
	input, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	st, _, err := spannerplan.ExtractQueryPlan(input)
	if err != nil {
		return nil, err
	}
	return spannerplan.New(st.GetQueryPlan().GetPlanNodes())
}

func compare(left, right *spannerplan.QueryPlan, selected []counter) (string, error) {
	a, err := plantree.StructuralSignature(left)
	if err != nil {
		return "", err
	}
	b, err := plantree.StructuralSignature(right)
	if err != nil {
		return "", err
	}
	if a != b {
		return "", fmt.Errorf("cannot pair operator occurrences across different plan structures")
	}
	before, err := plantree.ProcessPlanTree(left)
	if err != nil {
		return "", err
	}
	after, err := plantree.ProcessPlanTree(right)
	if err != nil {
		return "", err
	}
	if before == nil || after == nil {
		return "", fmt.Errorf("no visible operators")
	}
	if !slices.Equal(sharingPattern(before), sharingPattern(after)) {
		return "", fmt.Errorf("ambiguous comparison because node sharing differs")
	}
	var out strings.Builder
	compareOccurrence(&out, "root", before, after, selected, ambiguousSiblings(before, after))
	if out.Len() == 0 {
		return "No selected counters were reported.\n", nil
	}
	return out.String(), nil
}

// Each entry points to the first occurrence of that node in preorder.
// A shared child has pattern [0, 1, 1], two independent children [0, 1, 2].
// This lets us check sharing without comparing IDs across captures.
func sharingPattern(root *plantree.PlanTreeNode) []int {
	first := make(map[int32]int)
	var pattern []int
	var visit func(*plantree.PlanTreeNode)
	visit = func(n *plantree.PlanTreeNode) {
		if _, seen := first[n.ID]; !seen {
			first[n.ID] = len(pattern)
		}
		pattern = append(pattern, first[n.ID])
		for _, child := range n.Children {
			visit(child)
		}
	}
	visit(root)
	return pattern
}

// Equal signatures guarantee the same ordered visible shape and link types.
func compareOccurrence(out *strings.Builder, path string, left, right *plantree.PlanTreeNode,
	selected []counter, ambiguous map[*plantree.PlanTreeNode]bool,
) {
	heading := false
	for _, c := range selected {
		x, y := c.value(&left.ExecutionStats), c.value(&right.ExecutionStats)
		if x.Total == "" && y.Total == "" {
			continue
		}
		if !heading {
			fmt.Fprintf(out, "%s  %s\n", path, left.Text)
			heading = true
		}
		fmt.Fprintf(out, "  %s  %s -> %s%s\n", c.name, display(x.Total), display(y.Total), delta(x, y))
	}
	for i, l := range left.Children {
		r := right.Children[i]
		childPath := fmt.Sprintf("%s/%d", path, i)
		if ambiguous[l] || ambiguous[r] {
			fmt.Fprintf(out, "%s  %s [ambiguous siblings, subtree skipped]\n", childPath, l.Text)
			continue
		}
		compareOccurrence(out, childPath, l, r, selected, ambiguous)
	}
}

// Classify subtrees bottom up by label (including the incoming role),
// ordered predicates and child classes. Two Union Inputs over different
// scans can be paired.
// IDs and counters cannot break a tie between otherwise identical branches.
func ambiguousSiblings(roots ...*plantree.PlanTreeNode) map[*plantree.PlanTreeNode]bool {
	type shape struct{ label, predicates, children string }
	classes := make(map[shape]int)
	ambiguous := make(map[*plantree.PlanTreeNode]bool)
	var classify func(*plantree.PlanTreeNode) int
	classify = func(n *plantree.PlanTreeNode) int {
		var predicates, children strings.Builder
		for _, p := range n.Predicates {
			// Match the signature fields, excluding the capture-local child ID.
			fmt.Fprintf(&predicates, "%q:%q\n", p.Type, p.Description)
		}
		seen := make(map[int]*plantree.PlanTreeNode)
		for _, child := range n.Children {
			id := classify(child)
			if prior := seen[id]; prior != nil {
				ambiguous[prior], ambiguous[child] = true, true
			}
			seen[id] = child
			fmt.Fprintf(&children, "/%d", id)
		}
		key := shape{n.Text, predicates.String(), children.String()}
		if classes[key] == 0 {
			classes[key] = len(classes) + 1
		}
		return classes[key]
	}
	for _, root := range roots {
		classify(root)
	}
	return ambiguous
}

func display(s string) string {
	if s == "" {
		return "missing"
	}
	return s
}

func delta(left, right stats.ExecutionStatsValue) string {
	a, okA := new(big.Int).SetString(left.Total, 10)
	b, okB := new(big.Int).SetString(right.Total, 10)
	if !okA || !okB {
		return ""
	}
	if left.Unit != right.Unit {
		return " (different units)"
	}
	return fmt.Sprintf(" (%+d)", b.Sub(b, a))
}
