package treerender

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/apstndb/go-tabwrap"
	"github.com/google/go-cmp/cmp"
)

func sampleTree() *Node {
	return &Node{
		Text: "root",
		Children: []*Node{
			{
				Text: "left\ncont",
				Children: []*Node{
					{Text: "leaf-a"},
					{Text: "leaf-b"},
				},
			},
			{
				Text: "right",
			},
		},
	}
}

func defaultStyleSampleExpectedRows() []Row {
	return []Row{
		{TreePart: "", NodeText: "root"},
		{TreePart: "+- \n|  ", NodeText: "left\ncont"},
		{TreePart: "|  +- ", NodeText: "leaf-a"},
		{TreePart: "|  +- ", NodeText: "leaf-b"},
		{TreePart: "+- ", NodeText: "right"},
	}
}

func TestRenderTree_DefaultStyle(t *testing.T) {
	got := RenderTree(sampleTree(), DefaultStyle(), func(n *Node) string { return n.Text }, func(n *Node) []*Node { return n.Children })
	want := defaultStyleSampleExpectedRows()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("RenderTree() mismatch (-want +got):\n%s", diff)
	}
}

func TestRenderTree_NilRoot(t *testing.T) {
	var root *Node
	if got := RenderTree(root, DefaultStyle(), func(n *Node) string { return n.Text }, func(n *Node) []*Node { return n.Children }); got != nil {
		t.Fatalf("RenderTree(nil) = %#v, want nil", got)
	}
}

func TestRenderTree_SkipsNilChildPointers(t *testing.T) {
	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "only"},
			nil,
		},
	}
	want := RenderTree(&Node{
		Text:     "root",
		Children: []*Node{{Text: "only"}},
	}, DefaultStyle(), func(n *Node) string { return n.Text }, func(n *Node) []*Node { return n.Children })
	got := RenderTree(root, DefaultStyle(), func(n *Node) string { return n.Text }, func(n *Node) []*Node { return n.Children })
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("nil child should be ignored (-want +got):\n%s", diff)
	}
}

func TestRender_DefaultStyle(t *testing.T) {
	got := Render(sampleTree(), DefaultStyle())
	want := defaultStyleSampleExpectedRows()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("Render() mismatch (-want +got):\n%s", diff)
	}
}

func TestRender_CompactStyle(t *testing.T) {
	got := Render(sampleTree(), CompactStyle())
	want := []Row{
		{TreePart: "", NodeText: "root"},
		{TreePart: "+\n|", NodeText: "left\ncont"},
		{TreePart: "|+", NodeText: "leaf-a"},
		{TreePart: "|+", NodeText: "leaf-b"},
		{TreePart: "+", NodeText: "right"},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("Render() mismatch (-want +got):\n%s", diff)
	}
}

func TestRender_NegativeIndentDoesNotPanic(t *testing.T) {
	style := DefaultStyle()
	style.IndentSize = -1
	_ = Render(sampleTree(), style)
}

func TestRowText_PreservesMismatchedLines(t *testing.T) {
	tests := []struct {
		name string
		row  Row
		want string
	}{
		{
			name: "extra tree line",
			row:  Row{TreePart: "|  \n+- ", NodeText: "root"},
			want: "|  root\n+- ",
		},
		{
			name: "extra node line",
			row:  Row{TreePart: "+- ", NodeText: "root\ncont"},
			want: "+- root\ncont",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.row.Text(); got != tc.want {
				t.Fatalf("Text() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPrefixMetrics_MaxWidthForDepth_DefaultStyle(t *testing.T) {
	style := DefaultStyle()
	metrics := NewPrefixMetrics(style)
	tests := []struct {
		depth int
		want  int
	}{
		{0, 0},
		{1, 3}, // "+- "
		{2, 6}, // "   +- "
		{3, 9}, // "   |  +- "
	}
	for _, tc := range tests {
		if got := metrics.MaxWidthForDepth(tc.depth); got != tc.want {
			t.Fatalf("MaxWidthForDepth(%d) = %d, want %d", tc.depth, got, tc.want)
		}
	}
}

func TestRender_CustomStyle(t *testing.T) {
	style := Style{
		EdgeLink:      "..",
		EdgeMid:       "=>",
		EdgeEnd:       "--",
		EdgeSeparator: "",
		IndentSize:    1,
	}

	got := Render(sampleTree(), style)
	want := []Row{
		{TreePart: "", NodeText: "root"},
		{TreePart: "=>\n.. ", NodeText: "left\ncont"},
		{TreePart: ".. =>", NodeText: "leaf-a"},
		{TreePart: ".. --", NodeText: "leaf-b"},
		{TreePart: "--", NodeText: "right"},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("Render() mismatch (-want +got):\n%s", diff)
	}
}

func TestRowText(t *testing.T) {
	row := Row{TreePart: "+- \n|  ", NodeText: "left\ncont"}
	if got, want := row.Text(), "+- left\n|  cont"; got != want {
		t.Fatalf("Text() = %q, want %q", got, want)
	}
	if diff := cmp.Diff([]string{"+- ", "|  "}, row.TreePartLines()); diff != "" {
		t.Fatalf("TreePartLines() mismatch (-want +got):\n%s", diff)
	}
}

func TestRenderTreeWithOptions_HangingIndentAnchor(t *testing.T) {
	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "[Input] Batch Scan <Row>"},
			{Text: "tail"},
		},
	}

	got, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			GetContinuationAnchor: func(n *Node) string {
				if strings.HasPrefix(n.Text, "[Input] ") {
					return "[Input] "
				}
				return ""
			},
			WrapWidth:          21,
			WrapCondition:      defaultWrapCondition,
			ContinuationIndent: ContinuationIndentAnchor,
		},
	)
	if err != nil {
		t.Fatalf("RenderTreeWithOptions() error = %v", err)
	}

	want := []Row{
		{TreePart: "", NodeText: "root"},
		{TreePart: "+- \n|          ", NodeText: "[Input] Batch Scan\n <Row>"},
		{TreePart: "+- ", NodeText: "tail"},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("RenderTreeWithOptions() mismatch (-want +got):\n%s", diff)
	}
}

func TestRenderTreeWithOptions_HangingIndentAnchorKeepsChildGuide(t *testing.T) {
	tests := map[string]*Node{
		"non-last": {
			Text: "root",
			Children: []*Node{
				{
					Text: "[Input] Batch Scan <Row>",
					Children: []*Node{
						{Text: "leaf"},
					},
				},
				{Text: "tail"},
			},
		},
		"last": {
			Text: "root",
			Children: []*Node{
				{Text: "head"},
				{
					Text: "[Map] Local Distributed Union <Row>",
					Children: []*Node{
						{Text: "leaf"},
					},
				},
			},
		},
	}

	wants := map[string][]Row{
		"non-last": {
			{TreePart: "", NodeText: "root"},
			{TreePart: "+- \n|  |       ", NodeText: "[Input] Batch Scan\n <Row>"},
			{TreePart: "|  +- ", NodeText: "leaf"},
			{TreePart: "+- ", NodeText: "tail"},
		},
		"last": {
			{TreePart: "", NodeText: "root"},
			{TreePart: "+- ", NodeText: "head"},
			{TreePart: "+- \n   |     \n   |     ", NodeText: "[Map] Local Distri\nbuted Union\n<Row>"},
			{TreePart: "   +- ", NodeText: "leaf"},
		},
	}

	for name, root := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := RenderTreeWithOptions(
				root,
				DefaultStyle(),
				func(n *Node) string { return n.Text },
				func(n *Node) []*Node { return n.Children },
				RenderOptions[Node]{
					GetContinuationAnchor: func(n *Node) string {
						switch {
						case strings.HasPrefix(n.Text, "[Input] "):
							return "[Input] "
						case strings.HasPrefix(n.Text, "[Map] "):
							return "[Map] "
						default:
							return ""
						}
					},
					WrapWidth:          21,
					WrapCondition:      defaultWrapCondition,
					ContinuationIndent: ContinuationIndentAnchor,
				},
			)
			if err != nil {
				t.Fatalf("RenderTreeWithOptions() error = %v", err)
			}
			if diff := cmp.Diff(wants[name], got); diff != "" {
				t.Fatalf("RenderTreeWithOptions() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRenderTreeWithOptions_TinyBudgetKeepsUTF8Valid(t *testing.T) {
	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "あい"},
		},
	}

	got, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			WrapWidth: 4, // child budget becomes 1 after "+- "
		},
	)
	if err != nil {
		t.Fatalf("RenderTreeWithOptions() error = %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("RenderTreeWithOptions() rows = %d, want 2", len(got))
	}
	if !utf8.ValidString(got[1].NodeText) {
		t.Fatalf("wrapped NodeText = %q, want valid UTF-8", got[1].NodeText)
	}
	if diff := cmp.Diff("あ\nい", got[1].NodeText); diff != "" {
		t.Fatalf("wrapped NodeText mismatch (-want +got):\n%s", diff)
	}
}

func TestRenderTreeWithOptions_TabsPreserveNonWhitespace(t *testing.T) {
	cases := []struct {
		name      string
		text      string
		wrapWidth int
		want      string
	}{
		{name: "leading tab", text: "\tX", wrapWidth: 4, want: "X"},
		{name: "tab between letters", text: "a\tbcd", wrapWidth: 4, want: "abcd"},
		{name: "multiple tabs", text: "a\t\tb\tc", wrapWidth: 4, want: "abc"},
		{name: "tab after unicode", text: "你\tZ", wrapWidth: 4, want: "你Z"},
		{name: "tiny budget", text: "\tX", wrapWidth: 1, want: "X"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := RenderTreeWithOptions(
				&Node{Text: tc.text},
				DefaultStyle(),
				func(n *Node) string { return n.Text },
				func(n *Node) []*Node { return n.Children },
				RenderOptions[Node]{WrapWidth: tc.wrapWidth},
			)
			if err != nil {
				t.Fatalf("RenderTreeWithOptions() error = %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("rows = %d, want 1", len(got))
			}
			if !utf8.ValidString(got[0].NodeText) {
				t.Fatalf("NodeText = %q, want valid UTF-8", got[0].NodeText)
			}
			if gotText := strings.Map(dropWrappingSpace, got[0].NodeText); gotText != tc.want {
				t.Fatalf("non-whitespace NodeText = %q, want %q (raw %q)", gotText, tc.want, got[0].NodeText)
			}
		})
	}
}

func TestWrappedNodeLines(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		budget     int
		want       string
	}{
		{"overwide flag", "\U0001f1ef\U0001f1f5!", 1, "\U0001f1ef\U0001f1f5\n!"},
		{"tab spans lines", "ab\tX", 3, "ab\n X"},
		{"natural breaks", "a\r\nb\rc\n", 3, "a\nb\nc\n"},
		{"styled", "\x1b[31mabcd\x1b[0m", 2, "\x1b[31mab\x1b[0m\n\x1b[31mcd\x1b[0m"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := &Node{Text: "r", Children: []*Node{{Text: tc.text}}}
			rows, err := RenderTreeWithOptions(root, DefaultStyle(),
				func(n *Node) string { return n.Text },
				func(n *Node) []*Node { return n.Children },
				RenderOptions[Node]{
					WrapWidth:     3 + tc.budget, // "+- " occupies three columns.
					WrapCondition: &tabwrap.Condition{ControlSequences: true, TrimTrailingSpace: true},
				})
			if err != nil {
				t.Fatal(err)
			}
			want := Row{TreePart: "+- " + strings.Repeat("\n   ", strings.Count(tc.want, "\n")), NodeText: tc.want}
			if diff := cmp.Diff(want, rows[1]); diff != "" {
				t.Errorf("wrapped row (-want +got):\n%s", diff)
			}
		})
	}
}

func dropWrappingSpace(r rune) rune {
	switch r {
	case ' ', '\t', '\n', '\r':
		return -1
	default:
		return r
	}
}

func TestRenderTreeWithOptions_SkipsAnchorCallbackWhenUnused(t *testing.T) {
	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "[Input] child"},
		},
	}

	calls := 0
	getAnchor := func(n *Node) string {
		calls++
		return "[Input] "
	}

	_, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			GetContinuationAnchor: getAnchor,
			ContinuationIndent:    ContinuationIndentAnchor,
		},
	)
	if err != nil {
		t.Fatalf("RenderTreeWithOptions() error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("anchor callback calls = %d, want 0 when wrapping is disabled", calls)
	}

	_, err = RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			GetContinuationAnchor: getAnchor,
			WrapWidth:             20,
			ContinuationIndent:    ContinuationIndentTree,
		},
	)
	if err != nil {
		t.Fatalf("RenderTreeWithOptions() error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("anchor callback calls = %d, want 0 when continuation indent is tree-aligned", calls)
	}
}

func TestRenderTreeWithOptions_InvalidContinuationIndentErrors(t *testing.T) {
	t.Parallel()

	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "child"},
		},
	}

	_, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			ContinuationIndent: ContinuationIndent(99),
		},
	)
	if err == nil {
		t.Fatal("RenderTreeWithOptions() error = nil, want non-nil")
	}
	if got := err.Error(); !strings.Contains(got, "invalid ContinuationIndent") {
		t.Fatalf("RenderTreeWithOptions() error = %q, want invalid ContinuationIndent", got)
	}
}

func TestRenderTreeWithOptions_AnchorIndentRequiresAnchorCallback(t *testing.T) {
	t.Parallel()

	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "[Input] child"},
		},
	}

	_, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			WrapWidth:          20,
			ContinuationIndent: ContinuationIndentAnchor,
		},
	)
	if err == nil {
		t.Fatal("RenderTreeWithOptions() error = nil, want non-nil")
	}
	if got := err.Error(); !strings.Contains(got, "GetContinuationAnchor is required") {
		t.Fatalf("RenderTreeWithOptions() error = %q, want missing anchor callback", got)
	}
}

func TestRenderTreeWithOptions_AnchorIndentWithoutCallbackNoopsWhenWrappingDisabled(t *testing.T) {
	t.Parallel()

	root := &Node{
		Text: "root",
		Children: []*Node{
			{Text: "[Input] child"},
		},
	}

	_, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			ContinuationIndent: ContinuationIndentAnchor,
		},
	)
	if err != nil {
		t.Fatalf("RenderTreeWithOptions() error = %v, want nil when wrapping is disabled", err)
	}
}

func TestRenderTreeWithOptions_NilRootStillValidatesOptions(t *testing.T) {
	t.Parallel()

	var root *Node
	_, err := RenderTreeWithOptions(
		root,
		DefaultStyle(),
		func(n *Node) string { return n.Text },
		func(n *Node) []*Node { return n.Children },
		RenderOptions[Node]{
			ContinuationIndent: ContinuationIndent(99),
		},
	)
	if err == nil {
		t.Fatal("RenderTreeWithOptions(nil) error = nil, want non-nil")
	}
}
