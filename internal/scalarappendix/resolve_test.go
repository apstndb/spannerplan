package scalarappendix

import (
	"fmt"
	"strings"
	"testing"

	"github.com/apstndb/spannerplan/plantree"
)

func TestResolveKeyScope(t *testing.T) {
	type link = plantree.ScalarChildLink
	definitions := []plantree.RowWithPredicates{
		{ID: 2, DisplayName: "Sort Limit", ScalarChildLinks: []link{
			{Type: "Key", Variable: "sort_Pid", Description: "$Pid (DESC)", DisplayName: "Reference", ChildIndex: 20},
			{Type: "Key", Variable: "sort_key", Description: "$Pid (ASC NULLS FIRST)", DisplayName: "Reference", ChildIndex: 21},
		}},
		{ID: 3, DisplayName: "Compute", ScalarChildLinks: []link{
			{Variable: "Pid", Description: "Id", ChildIndex: 22},
			{Variable: "Pid'", Description: "OtherId", ChildIndex: 23},
			{Variable: "k_", Description: "WrongPrefix", ChildIndex: 24},
			{Variable: "k_<1>", Description: "$k.N", DisplayName: "Field", ChildIndex: 25},
			{Variable: "k.N", Description: "Unrelated", ChildIndex: 26},
			{Variable: "txt", Description: "CONCAT('$Pid text', $Pid)", DisplayName: "Function", ChildIndex: 27},
			{Variable: "loop", Description: "F($loop)", ChildIndex: 28},
			{Variable: "empty", Description: "  ", ChildIndex: 29},
			{Variable: "pair", Description: "$Pid + $Pid'", ChildIndex: 30},
			{Variable: "pred", Description: "$Pid<5", ChildIndex: 31},
			{Variable: "a", Description: "F($b)", ChildIndex: 32},
			{Variable: "b", Description: "G($a)", ChildIndex: 33},
			{Variable: "unicode_名", Description: "Id", ChildIndex: 34},
		}},
	}
	r := newScalarLinkResolver(definitions)
	for _, tt := range []struct {
		input             link
		direct, recursive string
	}{
		{link{Description: "$sort_Pid (DESC)", DisplayName: "Reference"}, "$Pid DESC", "Id DESC"},
		{link{Description: "$sort_Pid (ASC)"}, "$Pid ASC", "Id ASC"},
		{link{Description: "$sort_Pid"}, "$Pid", "Id"},
		{link{Description: "$sort_key (ASC NULLS FIRST)"}, "$Pid (ASC NULLS FIRST)", "Id (ASC NULLS FIRST)"},
		{link{Description: "$k_<1>", DisplayName: "Reference"}, "$k.N", "$k.N"},
		{link{Description: "$k_<2>"}, "$k_<2>", "$k_<2>"},
		{link{Description: "$k.N", DisplayName: "Field"}, "$k.N", "$k.N"},
		{link{Description: "$k.N", DisplayName: "Reference"}, "Unrelated", "Unrelated"},
		{link{Description: "$Pid'"}, "OtherId", "OtherId"},
		{link{Description: "$txt"}, "CONCAT('$Pid text', $Pid)", "CONCAT('$Pid text', Id)"},
		{link{Description: "CONCAT('$Pid', $Pid)"}, "CONCAT('$Pid', Id)", "CONCAT('$Pid', Id)"},
		{link{Description: "$Pid", DisplayName: "Constant"}, "$Pid", "$Pid"},
		{link{Description: "$empty"}, "$empty", "$empty"},
		{link{Description: "2 * $pair"}, "2 * ($Pid + $Pid')", "2 * (Id + OtherId)"},
		{link{Description: "$loop"}, "F($loop)", "$loop"},
		{link{Description: "F($loop, $Pid)"}, "F(F($loop), Id)", "F($loop, $Pid)"},
		{link{Description: "$Pid + $Pid", DisplayName: "Reference"}, "$Pid + $Pid", "$Pid + $Pid"},
		{link{Description: "$Pid + $Pid"}, "Id + Id", "Id + Id"},
		{link{Description: "F($pair)"}, "F($Pid + $Pid')", "F(Id + OtherId)"},
		{link{Description: "F('''a ' $Pid ' b''', $Pid)"}, "F('''a ' $Pid ' b''', Id)", "F('''a ' $Pid ' b''', Id)"},
		{link{Description: `F(RB"""a " $Pid " b""", $Pid)`}, `F(RB"""a " $Pid " b""", Id)`, `F(RB"""a " $Pid " b""", Id)`},
		{link{Description: "F($Pid, '''x ' $Pid ' y)"}, "F($Pid, '''x ' $Pid ' y)", "F($Pid, '''x ' $Pid ' y)"},
		{link{Description: "$a (DESC)"}, "F($b) DESC", "$a DESC"},
		{link{Description: "$Pid.child"}, "$Pid.child", "$Pid.child"},
		{link{Description: "$Pid", DisplayName: "Parameter"}, "$Pid", "$Pid"},
		{link{Description: "NOT $pred"}, "NOT ($Pid<5)", "NOT (Id<5)"},
		{link{Description: "F($unicode_名, $k_<1>)"}, "F(Id, $k.N)", "F(Id, $k.N)"},
		{link{Description: "F(\"$Pid\", `$Pid`, 'i''m $Pid', $Pid)"}, "F(\"$Pid\", `$Pid`, 'i''m $Pid', Id)", "F(\"$Pid\", `$Pid`, 'i''m $Pid', Id)"},
		{link{Description: "F($Pid, '$Pid)"}, "F($Pid, '$Pid)", "F($Pid, '$Pid)"},
		{link{Description: "IF($Pid, 1, 2).x", DisplayName: "Field"}, "IF(Id, 1, 2).x", "IF(Id, 1, 2).x"},
	} {
		for _, recursive := range []bool{false, true} {
			want := tt.direct
			if recursive {
				want = tt.recursive
			}
			if got := r.formatKeyScalarLink(tt.input, recursive); got != want {
				t.Errorf("%s %q recursive=%v: got %q, want %q", tt.input.DisplayName, tt.input.Description, recursive, got, want)
			}
		}
	}
}

func TestResolveKeyAmbiguity(t *testing.T) {
	key := plantree.ScalarChildLink{Description: "$v2.Batch", DisplayName: "Reference"}
	a := plantree.RowWithPredicates{ID: 1, DisplayName: "Create Batch", ScalarChildLinks: []plantree.ScalarChildLink{{Variable: "v2.Batch", Description: "$v1", ChildIndex: 12}}}
	b := plantree.RowWithPredicates{ID: 4, DisplayName: "Compute", ScalarChildLinks: []plantree.ScalarChildLink{{Variable: "v2.Batch", Description: "Id", ChildIndex: 5}}}
	for _, tc := range []struct {
		rows []plantree.RowWithPredicates
		want string
	}{
		{[]plantree.RowWithPredicates{a, b}, "$v2.Batch"},
		{[]plantree.RowWithPredicates{b, a, b}, "$v2.Batch"},
		{[]plantree.RowWithPredicates{b, b}, "Id"},
	} {
		r := newScalarLinkResolver(tc.rows)
		for _, recursive := range []bool{false, true} {
			if got := r.formatKeyScalarLink(key, recursive); got != tc.want {
				t.Errorf("recursive=%t got %q, want %q", recursive, got, tc.want)
			}
		}
	}
}

func TestResolveKeyBudget(t *testing.T) {
	// An acyclic reference chain can still double its expansion at every step.
	var links []plantree.ScalarChildLink
	for c := 'a'; c < 'q'; c++ {
		next := "$" + string(c+1)
		links = append(links, plantree.ScalarChildLink{Variable: string(c), Description: "F(" + next + ", " + next + ")"})
	}
	r := newScalarLinkResolver([]plantree.RowWithPredicates{{ScalarChildLinks: links}})
	got := r.formatKeyScalarLink(plantree.ScalarChildLink{Description: "$a (DESC)"}, true)
	if got != "$a DESC" {
		t.Errorf("unexpected expansion (%d bytes)", len(got))
	}
	got = r.formatKeyScalarLink(plantree.ScalarChildLink{Description: "$p"}, true)
	if strings.Count(got, "$q") != 2 {
		t.Errorf("lost sibling reference in %s", got)
	}
}

func TestResolveKeyDepth(t *testing.T) {
	var links []plantree.ScalarChildLink
	for i := 0; i < maxScalarDepth+1; i++ {
		links = append(links, plantree.ScalarChildLink{Variable: fmt.Sprintf("x%d", i), Description: fmt.Sprintf("$x%d", i+1), DisplayName: "Reference"})
	}
	r := newScalarLinkResolver([]plantree.RowWithPredicates{{ScalarChildLinks: links}})
	if got := r.formatKeyScalarLink(plantree.ScalarChildLink{Description: "$x0"}, true); got != "$x0" {
		t.Errorf("over limit: %s", got)
	}
	if got := r.formatKeyScalarLink(plantree.ScalarChildLink{Description: "$x1"}, true); got != fmt.Sprintf("$x%d", maxScalarDepth+1) {
		t.Errorf("at limit: %s", got)
	}
}

func TestResolveKeySortChain(t *testing.T) {
	type link = plantree.ScalarChildLink
	rows := []plantree.RowWithPredicates{
		{ID: 0, DisplayName: "Sort", ScalarChildLinks: []link{{Type: "Key", Variable: "outer", Description: "$middle (DESC)", DisplayName: "Reference"}}},
		{ID: 1, DisplayName: "Minor Sort Limit", ScalarChildLinks: []link{{Type: "MajorKey", Variable: "middle", Description: "$inner (DESC)", DisplayName: "Reference"}}},
		{ID: 2, DisplayName: "Minor Sort", ScalarChildLinks: []link{{Type: "MinorKey", Variable: "inner", Description: "$name (DESC)", DisplayName: "Reference"}}},
		{ID: 3, DisplayName: "Scan", ScalarChildLinks: []link{{Variable: "name", Description: "Name"}}},
	}
	sections := Sections{SectionOrdering}
	for _, tc := range []struct {
		direct, recursive bool
		want              string
	}{
		{false, false, "$middle DESC"}, {true, false, "$inner DESC"}, {false, true, "Name DESC"}, {true, true, "Name DESC"},
	} {
		got, err := Render(rows, Options{Sections: &sections, ShowScalarVars: true, ResolveScalarVars: tc.direct, ResolveScalarVarsRecursive: tc.recursive})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, "$outer="+tc.want+"\n") {
			t.Errorf("direct=%t recursive=%t want %s, got %s", tc.direct, tc.recursive, tc.want, got)
		}
	}
}

// The input array has a different type and value from the current element.
// A higher Create Batch can bind the same name for a different purpose.
func TestResolveKeyUnnest(t *testing.T) {
	type link = plantree.ScalarChildLink
	alias := plantree.RowWithPredicates{ID: 1, DisplayName: "Create Batch", ScalarChildLinks: []link{
		{Variable: "v2.Batch", Description: "$v1", ChildIndex: 12},
	}}
	for _, array := range []string{"@ids(array)", "GENERATE_ARRAY(0, 1)", "[0, 1]", "$items"} {
		unnest := plantree.RowWithPredicates{ID: 4, DisplayName: "Array Unnest", ScalarChildLinks: []link{
			{Variable: "v2.Batch", Description: array, ChildIndex: 5},
			{Variable: "pos", Description: "NONE", DisplayName: "Constant", ChildIndex: 8},
		}}
		for _, rows := range [][]plantree.RowWithPredicates{{unnest}, {alias, unnest}, {unnest, alias}} {
			r := newScalarLinkResolver(rows)
			for _, recursive := range []bool{false, true} {
				for _, ref := range []string{"$v2.Batch", "$pos"} {
					got := r.formatKeyScalarLink(link{Description: ref + " (DESC)", DisplayName: "Reference"}, recursive)
					if got != ref+" DESC" {
						t.Errorf("array %q recursive=%t reference %q: got %q", array, recursive, ref, got)
					}
				}
			}
		}
	}
}

func TestAggregateKeyThroughUnnestAlias(t *testing.T) {
	type link = plantree.ScalarChildLink
	r := newScalarLinkResolver([]plantree.RowWithPredicates{
		{ID: 1, DisplayName: "Compute", ScalarChildLinks: []link{
			{Variable: "alias", DisplayName: "Reference", Description: "$k"},
			{Variable: "id", DisplayName: "Column", Description: "Id"},
		}},
		{ID: 4, DisplayName: "Array Unnest", ScalarChildLinks: []link{
			{Variable: "k", Description: "@ids(array)", DisplayName: "Parameter"},
			{Variable: "offset", Description: "NONE", DisplayName: "Constant"},
		}},
	})
	for _, recursive := range []bool{false, true} {
		for _, tc := range []struct{ key, want string }{
			{"$alias", "$k"},
			{"$offset", "$offset"},
			{"$id", "Id"},
		} {
			key := link{Type: "Key", Description: tc.key, DisplayName: "Reference"}
			if got := r.formatAggregateScalarLink(key, recursive); got != tc.want {
				t.Errorf("recursive=%t key %s: got %s, want %s", recursive, tc.key, got, tc.want)
			}
		}
	}
}
