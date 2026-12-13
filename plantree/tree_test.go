package plantree

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/apstndb/spannerplan"
	"github.com/google/go-cmp/cmp"
)

func TestProcessPlanTree(t *testing.T) {
	const input = `{"planNodes":[
        {"kind":"RELATIONAL","displayName":"Cross Apply","childLinks":[{"childIndex":1},{"childIndex":1,"type":"Map"}]},
        {"index":1,"kind":"RELATIONAL","displayName":"Scan","childLinks":[{"childIndex":2,"type":"Seek Condition"},{"childIndex":3,"variable":"v"}],"executionStats":{"Seek Count":{"total":"0"}}},
        {"index":2,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"($K = 7)"}},
        {"index":3,"kind":"SCALAR","displayName":"Reference","shortRepresentation":{"description":"K"}}
    ]}`
	stats, _, err := spannerplan.ExtractQueryPlan([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	qp, err := spannerplan.New(stats.GetQueryPlan().GetPlanNodes())
	if err != nil {
		t.Fatal(err)
	}
	root, err := ProcessPlanTree(qp, WithWrapWidth(1), WithHangingIndent())
	if err != nil {
		t.Fatal(err)
	}
	if root.ID != 0 || root.LinkType != "" || root.Text != "Cross Apply" || len(root.Children) != 2 || root.Children[0] == root.Children[1] {
		t.Fatalf("root=%+v", root)
	}
	for i, role := range []string{"Input", "Map"} {
		n := root.Children[i]
		if n.ID != 1 || n.LinkType != role || n.Text != "["+role+"] Scan" || n.DisplayName != "Scan" || len(n.Children) != 0 || n.ExecutionStats.SeekCount.Total != "0" {
			t.Fatalf("child %d=%+v", i, n)
		}
		want := []ScalarChildLink{
			{ChildIndex: 2, Type: "Seek Condition", DisplayName: "Function", Description: "($K = 7)"},
			{ChildIndex: 3, Variable: "v", DisplayName: "Reference", Description: "K"},
		}
		if diff := cmp.Diff(want, n.ScalarChildLinks); diff != "" {
			t.Errorf("scalar links: %s", diff)
		}
		if diff := cmp.Diff(want[:1], n.Predicates); diff != "" {
			t.Errorf("predicates: %s", diff)
		}
	}
	if _, err := json.Marshal(root); err != nil {
		t.Fatal(err)
	}
	compact, err := ProcessPlanTree(qp, EnableCompact())
	if err != nil {
		t.Fatal(err)
	}
	if got := compact.Children[1].Text; got != "[Map]Scan" {
		t.Errorf("compact label=%q", got)
	}
}

func TestProcessPlanTreeMatchesRows(t *testing.T) {
	qp := decodeDCAPlan(t)
	for _, opts := range [][]Option{nil, currentOptions(), {EnableCompact()}} {
		root, err := ProcessPlanTree(qp, opts...)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := ProcessPlan(qp, opts...)
		if err != nil {
			t.Fatal(err)
		}
		nodes := collectPreorder(root)
		if len(nodes) != len(rows) {
			t.Fatalf("%d nodes, %d rows", len(nodes), len(rows))
		}
		for i, n := range nodes {
			if n.ID != rows[i].ID || n.Text != rows[i].NodeText || !cmp.Equal(n.ExecutionStats, rows[i].ExecutionStats) || !cmp.Equal(n.ScalarChildLinks, rows[i].ScalarChildLinks) || !cmp.Equal(n.predicateText(), rows[i].Predicates) {
				t.Fatalf("inconsistent row %d", i)
			}
		}
	}
}

func TestProcessPlanTreeGuards(t *testing.T) {
	if _, err := ProcessPlanTree(nil); err == nil {
		t.Fatal("expected nil input error")
	}
	if _, err := ProcessPlanTree(&spannerplan.QueryPlan{}); err == nil {
		t.Fatal("expected empty input error")
	}
	nodes := []*sppb.PlanNode{{Kind: sppb.PlanNode_SCALAR, DisplayName: "Hidden"}}
	qp, err := spannerplan.New(nodes)
	if err != nil {
		t.Fatal(err)
	}
	if root, err := ProcessPlanTree(qp); root != nil || err != nil {
		t.Fatalf("hidden root=%v, err=%v", root, err)
	}
	nodes[0].Kind = sppb.PlanNode_RELATIONAL
	nodes[0].ChildLinks = []*sppb.PlanNode_ChildLink{{ChildIndex: 0}}
	qp, err = spannerplan.New(nodes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProcessPlanTree(qp); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Errorf("cycle error=%v", err)
	}
	links := make([]*sppb.PlanNode_ChildLink, MaxPlantreeOccurrences)
	for i := range links {
		links[i] = &sppb.PlanNode_ChildLink{ChildIndex: 1}
	}
	qp, err = spannerplan.New([]*sppb.PlanNode{{Kind: sppb.PlanNode_RELATIONAL, ChildLinks: links}, {Kind: sppb.PlanNode_RELATIONAL, Index: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ProcessPlanTree(qp); !errors.Is(err, ErrTraversalLimitExceeded) {
		t.Errorf("occurrence budget error=%v", err)
	}
}
