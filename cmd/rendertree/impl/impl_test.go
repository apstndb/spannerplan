package impl

import (
	"bytes"
	_ "embed"
	"errors"
	"regexp"
	"strings"
	"testing"

	heredoc "github.com/MakeNowJust/heredoc/v2"
	"github.com/google/go-cmp/cmp"
	"github.com/olekukonko/tablewriter/tw"
	"github.com/samber/lo"

	"github.com/apstndb/spannerplan"
	"github.com/apstndb/spannerplan/asciitable"
	"github.com/apstndb/spannerplan/plantree"
)

func sliceOf[T any](vs ...T) []T {
	return vs
}

func Test_customFileToTableRenderDef(t *testing.T) {
	yamlContent := `
- name: ID
  template: '{{.FormatID}}'
  alignment: RIGHT
`

	trd, err := customFileToTableRenderDef([]byte(yamlContent))
	if err != nil {
		t.Fatal(err)
	}

	if v := len(trd.Columns); v != 1 {
		t.Fatalf("unexpected value: %v", v)
	}
	if v := trd.Columns[0]; v.Alignment != tw.AlignRight {
		t.Fatalf("unexpected value: %v", v)
	}
}

func Test_customColumnListToTableRenderDef(t *testing.T) {
	trd, err := customColumnListToTableRenderDef([]string{
		`{"name":"CPU,Time","template":"{{printf \"%s:%s,%s\" \"a\" \"b\" \"c\"}}","alignment":"RIGHT","inline":"ALWAYS"}`,
		`{name: Operator, template: "{{.Text}}"}`,
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, want := len(trd.Columns), 2; got != want {
		t.Fatalf("column count = %d, want %d", got, want)
	}
	if got, want := trd.Columns[0].Name, "CPU,Time"; got != want {
		t.Fatalf("name = %q, want %q", got, want)
	}
	if got, want := trd.Columns[0].Alignment, tw.AlignRight; got != want {
		t.Fatalf("alignment = %v, want %v", got, want)
	}
	if got, want := trd.Columns[0].Inline, inlineTypeAlways; got != want {
		t.Fatalf("inline = %q, want %q", got, want)
	}
}

func TestTableAlignmentTreatsDefaultAsLeft(t *testing.T) {
	got, err := tableAlignment(tw.AlignDefault)
	if err != nil {
		t.Fatalf("tableAlignment(tw.AlignDefault) error = %v", err)
	}
	if got != asciitable.AlignLeft {
		t.Fatalf("tableAlignment(tw.AlignDefault) = %v, want %v", got, asciitable.AlignLeft)
	}
}

//go:embed testdata/distributed_cross_apply.yaml
var dcaYAML []byte

//go:embed testdata/distributed_cross_apply_profile.yaml
var dcaProfileYAML []byte

//go:embed testdata/delete.yaml
var deleteYAML []byte

func TestRenderTree(t *testing.T) {
	tests := []struct {
		desc      string
		input     []byte
		renderDef tableRenderDef
		layout    layout
		inline    bool
		opts      []plantree.Option
		want      string
	}{
		{
			desc:      "PLAN",
			input:     dcaYAML,
			renderDef: withStatsToRenderDefMap[false],
			want: heredoc.Doc(`
+-----+-------------------------------------------------------------------------------------------+
| ID  | Operator                                                                                  |
+-----+-------------------------------------------------------------------------------------------+
|   0 | Distributed Union on AlbumsByAlbumTitle <Row>                                             |
|  *1 | +- Distributed Cross Apply <Row>                                                          |
|   2 |    +- [Input] Create Batch <Row>                                                          |
|   3 |    |  +- Local Distributed Union <Row>                                                    |
|   4 |    |     +- Compute Struct <Row>                                                          |
|   5 |    |        +- Index Scan on AlbumsByAlbumTitle <Row> (Full scan, scan_method: Automatic) |
|  11 |    +- [Map] Serialize Result <Row>                                                        |
|  12 |       +- Cross Apply <Row>                                                                |
|  13 |          +- [Input] Batch Scan on $v2 <Row> (scan_method: Row)                            |
|  16 |          +- [Map] Local Distributed Union <Row>                                           |
| *17 |             +- Filter Scan <Row> (seekable_key_size: 0)                                   |
|  18 |                +- Index Scan on SongsBySongGenre <Row> (Full scan, scan_method: Row)      |
+-----+-------------------------------------------------------------------------------------------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "compact PLAN",
			input:     dcaYAML,
			renderDef: withStatsToRenderDefMap[false],
			opts:      sliceOf(plantree.EnableCompact()),
			want: heredoc.Doc(`
+-----+-----------------------------------------------------------------------------+
| ID  | Operator                                                                    |
+-----+-----------------------------------------------------------------------------+
|   0 | Distributed Union on AlbumsByAlbumTitle<Row>                                |
|  *1 | +Distributed Cross Apply<Row>                                               |
|   2 |  +[Input]Create Batch<Row>                                                  |
|   3 |  |+Local Distributed Union<Row>                                             |
|   4 |  | +Compute Struct<Row>                                                     |
|   5 |  |  +Index Scan on AlbumsByAlbumTitle<Row>(Full scan,scan_method:Automatic) |
|  11 |  +[Map]Serialize Result<Row>                                                |
|  12 |   +Cross Apply<Row>                                                         |
|  13 |    +[Input]Batch Scan on $v2<Row>(scan_method:Row)                          |
|  16 |    +[Map]Local Distributed Union<Row>                                       |
| *17 |     +Filter Scan<Row>(seekable_key_size:0)                                  |
|  18 |      +Index Scan on SongsBySongGenre<Row>(Full scan,scan_method:Row)        |
+-----+-----------------------------------------------------------------------------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "wrapped compact PLAN",
			input:     dcaYAML,
			renderDef: withStatsToRenderDefMap[false],
			opts:      sliceOf(plantree.EnableCompact(), plantree.WithWrapWidth(40)),
			want: heredoc.Doc(`
+-----+------------------------------------------+
| ID  | Operator                                 |
+-----+------------------------------------------+
|   0 | Distributed Union on AlbumsByAlbumTitle< |
|     | Row>                                     |
|  *1 | +Distributed Cross Apply<Row>            |
|   2 |  +[Input]Create Batch<Row>               |
|   3 |  |+Local Distributed Union<Row>          |
|   4 |  | +Compute Struct<Row>                  |
|   5 |  |  +Index Scan on AlbumsByAlbumTitle<Ro |
|     |  |   w>(Full scan,scan_method:Automatic) |
|  11 |  +[Map]Serialize Result<Row>             |
|  12 |   +Cross Apply<Row>                      |
|  13 |    +[Input]Batch Scan on $v2<Row>(scan_m |
|     |    |ethod:Row)                           |
|  16 |    +[Map]Local Distributed Union<Row>    |
| *17 |     +Filter Scan<Row>(seekable_key_size: |
|     |      0)                                  |
|  18 |      +Index Scan on SongsBySongGenre<Row |
|     |       >(Full scan,scan_method:Row)       |
+-----+------------------------------------------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "tableless wrapped compact PLAN",
			input:     dcaYAML,
			renderDef: withStatsToRenderDefMap[false],
			layout:    layoutTableless,
			opts:      sliceOf(plantree.EnableCompact(), plantree.WithWrapWidth(40)),
			want: heredoc.Doc(`
  0|Distributed Union on AlbumsByAlbumTitle<
   |Row>
 *1|+Distributed Cross Apply<Row>
  2| +[Input]Create Batch<Row>
  3| |+Local Distributed Union<Row>
  4| | +Compute Struct<Row>
  5| |  +Index Scan on AlbumsByAlbumTitle<Ro
   | |   w>(Full scan,scan_method:Automatic)
 11| +[Map]Serialize Result<Row>
 12|  +Cross Apply<Row>
 13|   +[Input]Batch Scan on $v2<Row>(scan_m
   |   |ethod:Row)
 16|   +[Map]Local Distributed Union<Row>
*17|    +Filter Scan<Row>(seekable_key_size:
   |     0)
 18|     +Index Scan on SongsBySongGenre<Row
   |      >(Full scan,scan_method:Row)

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "wrapped PLAN",
			input:     dcaYAML,
			renderDef: withStatsToRenderDefMap[false],
			opts:      sliceOf(plantree.WithWrapWidth(50)),
			want: heredoc.Doc(`
+-----+----------------------------------------------------+
| ID  | Operator                                           |
+-----+----------------------------------------------------+
|   0 | Distributed Union on AlbumsByAlbumTitle <Row>      |
|  *1 | +- Distributed Cross Apply <Row>                   |
|   2 |    +- [Input] Create Batch <Row>                   |
|   3 |    |  +- Local Distributed Union <Row>             |
|   4 |    |     +- Compute Struct <Row>                   |
|   5 |    |        +- Index Scan on AlbumsByAlbumTitle <R |
|     |    |           ow> (Full scan, scan_method: Automa |
|     |    |           tic)                                |
|  11 |    +- [Map] Serialize Result <Row>                 |
|  12 |       +- Cross Apply <Row>                         |
|  13 |          +- [Input] Batch Scan on $v2 <Row> (scan_ |
|     |          |  method: Row)                           |
|  16 |          +- [Map] Local Distributed Union <Row>    |
| *17 |             +- Filter Scan <Row> (seekable_key_siz |
|     |                e: 0)                               |
|  18 |                +- Index Scan on SongsBySongGenre < |
|     |                   Row> (Full scan, scan_method: Ro |
|     |                   w)                               |
+-----+----------------------------------------------------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "PROFILE",
			input:     dcaProfileYAML,
			renderDef: withStatsToRenderDefMap[true],
			want: heredoc.Doc(`
+-----+-------------------------------------------------------------------------------------------+------+-------+---------+
| ID  | Operator                                                                                  | Rows | Exec. | Latency |
+-----+-------------------------------------------------------------------------------------------+------+-------+---------+
|   0 | Distributed Union on AlbumsByAlbumTitle <Row>                                             |   33 |     1 | 1.92 ms |
|  *1 | +- Distributed Cross Apply <Row>                                                          |   33 |     1 |  1.9 ms |
|   2 |    +- [Input] Create Batch <Row>                                                          |      |       |         |
|   3 |    |  +- Local Distributed Union <Row>                                                    |    7 |     1 | 0.95 ms |
|   4 |    |     +- Compute Struct <Row>                                                          |    7 |     1 | 0.94 ms |
|   5 |    |        +- Index Scan on AlbumsByAlbumTitle <Row> (Full scan, scan_method: Automatic) |    7 |     1 | 0.93 ms |
|  11 |    +- [Map] Serialize Result <Row>                                                        |   33 |     1 | 0.88 ms |
|  12 |       +- Cross Apply <Row>                                                                |   33 |     1 | 0.87 ms |
|  13 |          +- [Input] Batch Scan on $v2 <Row> (scan_method: Row)                            |    7 |     1 | 0.01 ms |
|  16 |          +- [Map] Local Distributed Union <Row>                                           |   33 |     7 | 0.85 ms |
| *17 |             +- Filter Scan <Row> (seekable_key_size: 0)                                   |      |       |         |
|  18 |                +- Index Scan on SongsBySongGenre <Row> (Full scan, scan_method: Row)      |   33 |     7 | 0.84 ms |
+-----+-------------------------------------------------------------------------------------------+------+-------+---------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:  "PROFILE with custom",
			input: dcaProfileYAML,
			renderDef: lo.Must(customFileToTableRenderDef([]byte(
				heredoc.Doc(`
- name: ID
  template: '{{.FormatID}}'
  alignment: RIGHT
- name: Operator
  template: '{{.Text}}'
  alignment: LEFT
- name: Rows
  template: '{{.ExecutionStats.Rows.Total}}'
  alignment: RIGHT
- name: Scanned
  template: '{{.ExecutionStats.ScannedRows.Total}}'
  alignment: RIGHT
- name: Filtered
  template: '{{.ExecutionStats.FilteredRows.Total}}'
  alignment: RIGHT
`)))),
			want: heredoc.Doc(`
+-----+-------------------------------------------------------------------------------------------+------+---------+----------+
| ID  | Operator                                                                                  | Rows | Scanned | Filtered |
+-----+-------------------------------------------------------------------------------------------+------+---------+----------+
|   0 | Distributed Union on AlbumsByAlbumTitle <Row>                                             |   33 |         |          |
|  *1 | +- Distributed Cross Apply <Row>                                                          |   33 |         |          |
|   2 |    +- [Input] Create Batch <Row>                                                          |      |         |          |
|   3 |    |  +- Local Distributed Union <Row>                                                    |    7 |         |          |
|   4 |    |     +- Compute Struct <Row>                                                          |    7 |         |          |
|   5 |    |        +- Index Scan on AlbumsByAlbumTitle <Row> (Full scan, scan_method: Automatic) |    7 |       7 |        0 |
|  11 |    +- [Map] Serialize Result <Row>                                                        |   33 |         |          |
|  12 |       +- Cross Apply <Row>                                                                |   33 |         |          |
|  13 |          +- [Input] Batch Scan on $v2 <Row> (scan_method: Row)                            |    7 |         |          |
|  16 |          +- [Map] Local Distributed Union <Row>                                           |   33 |         |          |
| *17 |             +- Filter Scan <Row> (seekable_key_size: 0)                                   |      |         |          |
|  18 |                +- Index Scan on SongsBySongGenre <Row> (Full scan, scan_method: Row)      |   33 |      63 |       30 |
+-----+-------------------------------------------------------------------------------------------+------+---------+----------+

Predicates(identified by ID):
  1: Split Range: ($AlbumId = $AlbumId_1)
 17: Residual Condition: ($AlbumId = $batched_AlbumId_1)
`),
		},
		{
			desc:      "DELETE PLAN",
			input:     deleteYAML,
			renderDef: withStatsToRenderDefMap[false],
			want: heredoc.Doc(`
+----+----------------------------------------------------------------------------------+
| ID | Operator                                                                         |
+----+----------------------------------------------------------------------------------+
|  0 | Apply Mutations on MutationTest <Row> (operation_type: DELETE)                   |
|  1 | +- Distributed Union on MutationTest <Row>                                       |
|  2 |    +- Local Distributed Union <Row>                                              |
|  3 |       +- Serialize Result <Row>                                                  |
|  4 |          +- Table Scan on MutationTest <Row> (Full scan, scan_method: Automatic) |
+----+----------------------------------------------------------------------------------+
`),
		},
		{
			desc:      "DELETE PLAN traditional",
			input:     deleteYAML,
			renderDef: withStatsToRenderDefMap[false],
			opts: sliceOf(plantree.WithQueryPlanOptions(
				spannerplan.WithKnownFlagFormat(spannerplan.KnownFlagFormatRaw),
				spannerplan.WithExecutionMethodFormat(spannerplan.ExecutionMethodFormatRaw),
				spannerplan.WithTargetMetadataFormat(spannerplan.TargetMetadataFormatRaw),
			)),
			want: heredoc.Doc(`
+----+--------------------------------------------------------------------------------------------------------------+
| ID | Operator                                                                                                     |
+----+--------------------------------------------------------------------------------------------------------------+
|  0 | Apply Mutations (execution_method: Row, operation_type: DELETE, table: MutationTest)                         |
|  1 | +- Distributed Union (distribution_table: MutationTest, execution_method: Row, split_ranges_aligned: false)  |
|  2 |    +- Local Distributed Union (execution_method: Row)                                                        |
|  3 |       +- Serialize Result (execution_method: Row)                                                            |
|  4 |          +- Table Scan (Full scan: true, Table: MutationTest, execution_method: Row, scan_method: Automatic) |
+----+--------------------------------------------------------------------------------------------------------------+
`),
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.desc, func(t *testing.T) {
			stats, _, err := spannerplan.ExtractQueryPlan(tcase.input)
			if err != nil {
				t.Fatalf("invalid input at protoyaml.Unmarshal:\nerror: %v", err)
			}

			opts := []plantree.Option{plantree.WithQueryPlanOptions(
				spannerplan.WithTargetMetadataFormat(spannerplan.TargetMetadataFormatOn),
				spannerplan.WithExecutionMethodFormat(spannerplan.ExecutionMethodFormatAngle),
				spannerplan.WithKnownFlagFormat(spannerplan.KnownFlagFormatLabel),
			)}

			opts = append(opts, tcase.opts...)

			got, err := renderTreeImpl(stats.GetQueryPlan().GetPlanNodes(), renderTreeOptions{
				renderDef:            tcase.renderDef,
				layout:               tcase.layout,
				printSections:        PrintSections{PrintPredicates},
				disallowUnknownStats: true,
				inlineStats:          tcase.inline,
				plantreeOptions:      opts,
			})
			if err != nil {
				t.Fatal(err)
			}

			if diff := cmp.Diff(tcase.want, got); diff != "" {
				t.Errorf("mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPrintResult_PrintSections(t *testing.T) {
	rows := []plantree.RowWithPredicates{
		{
			ID:          0,
			DisplayName: "Sort",
			NodeText:    "Sort",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Key", Variable: "sort_key", Description: "$SongGenre (DESC)"},
				{Type: "Value", Variable: "sort_value", Description: "$SongName"},
			},
		},
		{
			ID:          1,
			DisplayName: "Aggregate",
			NodeText:    "Aggregate",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Key", Variable: "group_key", Description: "$SingerId"},
				{Type: "Agg", Variable: "song_count", Description: "COUNT(*)"},
			},
		},
		{
			ID:          2,
			DisplayName: "Hash Join",
			NodeText:    "Hash Join",
			Predicates:  []string{"Condition: ($SingerId = $SingerId_1)"},
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Condition", Description: "($SingerId = $SingerId_1)"},
				{Type: "Build", Variable: "build_key", Description: "$SingerId_1"},
			},
		},
	}

	got, err := printResult(rows, printResultOptions{
		printSections: PrintSections{PrintPredicates, PrintOrdering, PrintAggregate},
	})
	if err != nil {
		t.Fatalf("printResult() error = %v", err)
	}
	want := heredoc.Doc(`
Predicates(identified by ID):
 2: Condition: ($SingerId = $SingerId_1)

Ordering(identified by ID):
 0: Key: $SongGenre DESC

Aggregates(identified by ID):
 1: Key: $SingerId
    Agg: COUNT(*)
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult() mismatch (-want +got):\n%s", diff)
	}

	got, err = printResult(rows, printResultOptions{
		printSections:  PrintSections{PrintOrdering, PrintAggregate},
		showScalarVars: true,
	})
	if err != nil {
		t.Fatalf("printResult(show vars) error = %v", err)
	}
	want = heredoc.Doc(`
Ordering(identified by ID):
 0: Key: $sort_key=$SongGenre DESC

Aggregates(identified by ID):
 1: Key: $group_key=$SingerId
    Agg: $song_count=COUNT(*)
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult(show vars) mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintResult_ResolveScalarVars(t *testing.T) {
	rows := []plantree.RowWithPredicates{
		{
			ID:          0,
			DisplayName: "Sort",
			NodeText:    "Sort",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Key", Variable: "sort_count", Description: "$SongCount (DESC)"},
				{Type: "Key", Variable: "sort_genre", Description: "$group_SongGenre'"},
				{Type: "Key", Variable: "sort_expression", Description: "$left + $right"},
				{Type: "Key", Variable: "sort_album", Description: "$v1.AlbumId_1"},
			},
		},
		{
			ID:          1,
			DisplayName: "Aggregate",
			NodeText:    "Aggregate",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Key", Variable: "group_SongGenre'", Description: "$group_SongGenre"},
				{Type: "Agg", Variable: "SongCount", Description: "COUNT_FINAL($v1)"},
			},
		},
		{
			ID:          2,
			DisplayName: "Aggregate",
			NodeText:    "Aggregate",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Type: "Key", Variable: "group_SongGenre", Description: "$SongGenre"},
				{Type: "Agg", Variable: "v1", Description: "COUNT()"},
			},
		},
		{
			ID:          3,
			DisplayName: "Scan",
			NodeText:    "Scan",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Variable: "SongGenre", Description: "SongGenre"},
				{Variable: "SingerId", Description: "SingerId"},
				{Variable: "left", Description: "$SongGenre"},
				{Variable: "right", Description: "$SingerId"},
				{Variable: "v1.AlbumId_1", Description: "AlbumId"},
			},
		},
	}

	got, err := printResult(rows, printResultOptions{
		printSections:     PrintSections{PrintOrdering, PrintAggregate},
		resolveScalarVars: true,
	})
	if err != nil {
		t.Fatalf("printResult() error = %v", err)
	}
	want := heredoc.Doc(`
Ordering(identified by ID):
 0: Key: COUNT_FINAL($v1) DESC, $group_SongGenre, $SongGenre + $SingerId, AlbumId

Aggregates(identified by ID):
 1: Key: $SongGenre
    Agg: COUNT_FINAL($v1)
 2: Key: SongGenre
    Agg: COUNT()
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult() mismatch (-want +got):\n%s", diff)
	}

	got, err = printResult(rows, printResultOptions{
		printSections:     PrintSections{PrintOrdering, PrintAggregate},
		showScalarVars:    true,
		resolveScalarVars: true,
	})
	if err != nil {
		t.Fatalf("printResult(show vars and resolve vars) error = %v", err)
	}
	want = heredoc.Doc(`
Ordering(identified by ID):
 0: Key: $sort_count=COUNT_FINAL($v1) DESC, $sort_genre=$group_SongGenre, $sort_expression=$SongGenre + $SingerId, $sort_album=AlbumId

Aggregates(identified by ID):
 1: Key: $group_SongGenre'=$SongGenre
    Agg: $SongCount=COUNT_FINAL($v1)
 2: Key: $group_SongGenre=SongGenre
    Agg: $v1=COUNT()
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult(show vars and resolve vars) mismatch (-want +got):\n%s", diff)
	}

	got, err = printResult(rows, printResultOptions{
		printSections:              PrintSections{PrintOrdering, PrintAggregate},
		resolveScalarVarsRecursive: true,
	})
	if err != nil {
		t.Fatalf("printResult(resolve vars recursively) error = %v", err)
	}
	want = heredoc.Doc(`
Ordering(identified by ID):
 0: Key: COUNT_FINAL(COUNT()) DESC, SongGenre, SongGenre + SingerId, AlbumId

Aggregates(identified by ID):
 1: Key: SongGenre
    Agg: COUNT_FINAL($v1)
 2: Key: SongGenre
    Agg: COUNT()
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult(resolve vars recursively) mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintResult_RawPrintSections(t *testing.T) {
	rows := []plantree.RowWithPredicates{
		{
			ID:          0,
			DisplayName: "Compute",
			NodeText:    "Compute",
			ScalarChildLinks: []plantree.ScalarChildLink{
				{Variable: "value", Description: "$SingerId"},
				{Type: "Agg", Variable: "song_count", Description: "COUNT(*)"},
			},
		},
	}

	got, err := printResult(rows, printResultOptions{
		printSections: PrintSections{PrintTyped},
	})
	if err != nil {
		t.Fatalf("printResult(typed) error = %v", err)
	}
	want := heredoc.Doc(`
Node Parameters(identified by ID):
 0: Agg: $song_count=COUNT(*)
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult(typed) mismatch (-want +got):\n%s", diff)
	}

	got, err = printResult(rows, printResultOptions{
		printSections: PrintSections{PrintFull},
	})
	if err != nil {
		t.Fatalf("printResult(full) error = %v", err)
	}
	want = heredoc.Doc(`
Node Parameters(identified by ID):
 0: $value=$SingerId
    Agg: $song_count=COUNT(*)
`)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("printResult(full) mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintResult_UnsupportedPrintSection(t *testing.T) {
	_, err := printResult(nil, printResultOptions{
		printSections: PrintSections{"broken"},
	})
	if err == nil {
		t.Fatal("printResult() error = nil, want non-nil")
	}
	if got, want := err.Error(), "unsupported print section: broken"; got != want {
		t.Fatalf("printResult() error = %q, want %q", got, want)
	}
}

func TestParsePrintSections(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    PrintSections
		wantErr string
	}{
		{
			name:  "single section",
			input: "predicates",
			want:  PrintSections{PrintPredicates},
		},
		{
			name:  "multiple sections",
			input: "predicates,ordering,aggregate",
			want:  PrintSections{PrintPredicates, PrintOrdering, PrintAggregate},
		},
		{
			name:  "case and space",
			input: " Predicates, Ordering ",
			want:  PrintSections{PrintPredicates, PrintOrdering},
		},
		{
			name:  "basic preset",
			input: "basic",
			want:  PrintSections{PrintPredicates},
		},
		{
			name:  "enhanced preset",
			input: " Enhanced ",
			want:  PrintSections{PrintPredicates, PrintOrdering, PrintAggregate},
		},
		{
			name:  "full preset",
			input: "full",
			want:  PrintSections{PrintFull},
		},
		{
			name:  "none preset",
			input: "none",
			want:  PrintSections{},
		},
		{
			name:  "empty means no sections",
			input: "",
			want:  PrintSections{},
		},
		{
			name:    "unknown",
			input:   "broken",
			wantErr: `unknown print preset or section: "broken"`,
		},
		{
			name:    "preset cannot be combined",
			input:   "basic,ordering",
			wantErr: `print preset "basic" cannot be combined with section list`,
		},
		{
			name:    "duplicate",
			input:   "predicates,predicates",
			wantErr: "duplicate print section: predicates",
		},
		{
			name:    "raw dump cannot be combined",
			input:   "predicates,full",
			wantErr: `print section "full" cannot be combined with other sections`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parsePrintSections(tt.input)
			if tt.wantErr != "" {
				if err == nil {
					t.Fatal("parsePrintSections() error = nil, want non-nil")
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parsePrintSections() error = %q, want substring %q", err.Error(), tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parsePrintSections() error = %v", err)
			}
			if tt.want != nil && got == nil {
				t.Fatal("parsePrintSections() returned nil, want non-nil explicit sections")
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("parsePrintSections() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestShouldRenderWithStats(t *testing.T) {
	decodeQueryPlan := func(b []byte) (*spannerplan.QueryPlan, error) {
		stats, _, err := spannerplan.ExtractQueryPlan(b)
		if err != nil {
			return nil, err
		}
		return spannerplan.New(stats.GetQueryPlan().GetPlanNodes())
	}

	tests := []struct {
		desc       string
		qp         *spannerplan.QueryPlan
		parsedMode explainMode
		want       bool
	}{
		{
			"PLAN mode, no stats",
			lo.Must(decodeQueryPlan(dcaYAML)),
			explainModePlan,
			false,
		},
		{
			"PLAN mode, with stats",
			lo.Must(decodeQueryPlan(dcaProfileYAML)),
			explainModePlan,
			false,
		},
		{
			"PROFILE mode, no stats",
			lo.Must(decodeQueryPlan(dcaYAML)),
			explainModeProfile,
			true,
		},
		{
			"PROFILE mode, with stats",
			lo.Must(decodeQueryPlan(dcaProfileYAML)),
			explainModeProfile,
			true,
		},
		{
			"AUTO mode, no stats",
			lo.Must(decodeQueryPlan(dcaYAML)),
			explainModeAuto,
			false,
		},
		{
			"AUTO mode, with stats",
			lo.Must(decodeQueryPlan(dcaProfileYAML)),
			explainModeAuto,
			true,
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.desc, func(t *testing.T) {
			got := shouldRenderWithStats(tcase.qp.PlanNodes(), tcase.parsedMode)
			if got != tcase.want {
				t.Errorf("shouldRenderWithStats got %v, but want %v", got, tcase.want)
			}
		})
	}
}

func TestRun_UsageErrors(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantErrText string
		postCheck   func(t *testing.T, stderr string, err error)
	}{
		{
			name:        "invalid mode",
			args:        []string{"-mode", "broken"},
			wantErrText: "invalid input: broken",
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "Invalid value for -mode flag:") {
					t.Fatalf("stderr = %q, want invalid mode message", stderr)
				}
			},
		},
		{
			name:        "invalid print",
			args:        []string{"-print", "broken"},
			wantErrText: `unknown print preset or section: "broken"`,
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "Invalid value for -print flag:") {
					t.Fatalf("stderr = %q, want invalid print message", stderr)
				}
				if !strings.Contains(stderr, "Usage of rendertree:") {
					t.Fatalf("stderr = %q, want usage output", stderr)
				}
			},
		},
		{
			name:        "unknown flag",
			args:        []string{"-unknown"},
			wantErrText: "flag provided but not defined: -unknown",
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "flag provided but not defined: -unknown") {
					t.Fatalf("stderr = %q, want unknown flag message", stderr)
				}
				if !strings.Contains(stderr, "Usage of rendertree:") {
					t.Fatalf("stderr = %q, want usage output", stderr)
				}
			},
		},
		{
			name:        "custom-column and custom-file are mutually exclusive",
			args:        []string{"-custom-column", `{"name":"ID","template":"{{.FormatID}}"}`, "-custom-file", "custom.yaml"},
			wantErrText: "--custom-column and --custom-file are mutually exclusive",
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "--custom-column and --custom-file are mutually exclusive") {
					t.Fatalf("stderr = %q, want mutual exclusion message", stderr)
				}
			},
		},
		{
			name:        "invalid layout",
			args:        []string{"-layout", "broken"},
			wantErrText: "invalid input: broken",
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "Invalid value for -layout flag:") {
					t.Fatalf("stderr = %q, want invalid layout message", stderr)
				}
			},
		},
		{
			name:        "tableless and table layout are mutually exclusive",
			args:        []string{"-layout", "table", "-tableless"},
			wantErrText: "--tableless and --layout=table are mutually exclusive",
			postCheck: func(t *testing.T, stderr string, err error) {
				t.Helper()
				if !strings.Contains(stderr, "--tableless and --layout=table are mutually exclusive") {
					t.Fatalf("stderr = %q, want mutual exclusion message", stderr)
				}
			},
		},
		{
			name:        "invalid hanging-indent",
			args:        []string{"-hanging-indent=broken"},
			wantErrText: "invalid boolean value \"broken\" for -hanging-indent",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout bytes.Buffer
			var stderr bytes.Buffer

			err := run(tt.args, strings.NewReader(""), &stdout, &stderr)
			if err == nil {
				t.Fatal("run() error = nil, want non-nil")
			}

			var usageErr *usageError
			if !errors.As(err, &usageErr) {
				t.Fatalf("run() error = %T, want *usageError", err)
			}
			if !strings.Contains(err.Error(), tt.wantErrText) {
				t.Fatalf("run() error = %q, want substring %q", err.Error(), tt.wantErrText)
			}
			if tt.postCheck != nil {
				tt.postCheck(t, stderr.String(), err)
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want empty", stdout.String())
			}
		})
	}
}

func TestRun_TablelessShortcutMatchesLayout(t *testing.T) {
	t.Parallel()

	args := []string{"-mode", "plan", "-print", "none"}
	var layoutStdout bytes.Buffer
	var layoutStderr bytes.Buffer
	if err := run(append(args, "-layout", "tableless"), bytes.NewReader(deleteYAML), &layoutStdout, &layoutStderr); err != nil {
		t.Fatalf("run(-layout tableless) error = %v", err)
	}

	var shortcutStdout bytes.Buffer
	var shortcutStderr bytes.Buffer
	if err := run(append(args, "-tableless"), bytes.NewReader(deleteYAML), &shortcutStdout, &shortcutStderr); err != nil {
		t.Fatalf("run(-tableless) error = %v", err)
	}

	if got := layoutStderr.String() + shortcutStderr.String(); got != "" {
		t.Fatalf("stderr = %q, want empty", got)
	}
	if diff := cmp.Diff(layoutStdout.String(), shortcutStdout.String()); diff != "" {
		t.Fatalf("-tableless output mismatch (-layout +shortcut):\n%s", diff)
	}
	if strings.Contains(shortcutStdout.String(), "+----") || strings.Contains(shortcutStdout.String(), "| ID ") {
		t.Fatalf("stdout contains table border/header:\n%s", shortcutStdout.String())
	}
	if !strings.Contains(shortcutStdout.String(), "0|Apply Mutations on MutationTest <Row>") {
		t.Fatalf("stdout = %q, want tableless ID/operator separator", shortcutStdout.String())
	}
}

func TestRun_TablelessInlineStatsWrappedProfile(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := run([]string{
		"-mode", "profile",
		"-print", "none",
		"-layout", "tableless",
		"-compact",
		"-inline-stats",
		"-wrap-width", "40",
	}, bytes.NewReader(dcaProfileYAML), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run(tableless inline profile) error = %v", err)
	}

	if got := stderr.String(); got != "" {
		t.Fatalf("stderr = %q, want empty", got)
	}
	out := stdout.String()
	if strings.Contains(out, "+-----") || strings.Contains(out, "| ID ") {
		t.Fatalf("stdout contains table border/header:\n%s", out)
	}
	if !strings.Contains(out, "  0|Distributed Union on AlbumsByAlbumTitle<\n   |Row>(Rows=33,Exec.=1,Latency=1.92 ms)") {
		t.Fatalf("stdout = %q, want wrapped inline stats in Operator column", out)
	}
	if !strings.Contains(out, "*17|    +Filter Scan<Row>(seekable_key_size:") {
		t.Fatalf("stdout = %q, want predicate marker alignment", out)
	}
}

func TestRun_EmptyPrintSuppressesAppendix(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := run([]string{"-print", "", "-mode", "plan"}, bytes.NewReader(dcaYAML), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want empty", stderr.String())
	}
	if strings.Contains(stdout.String(), "Predicates(identified by ID):") {
		t.Fatalf("stdout contains predicates appendix despite -print empty:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), "Distributed Cross Apply") {
		t.Fatalf("stdout = %q, want rendered tree", stdout.String())
	}
}

func TestRun_HelpReturnsNil(t *testing.T) {
	var stdout bytes.Buffer
	var stderr bytes.Buffer

	err := run([]string{"-h"}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run() error = %v, want nil", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("stdout = %q, want empty", stdout.String())
	}
	if !strings.Contains(stderr.String(), "-mode") {
		t.Fatalf("stderr = %q, want usage output", stderr.String())
	}
}

func TestRun_HangingIndent(t *testing.T) {
	t.Parallel()

	var defaultStdout bytes.Buffer
	var defaultStderr bytes.Buffer
	if err := run([]string{"-mode", "plan", "-wrap-width", "50"}, bytes.NewReader(dcaYAML), &defaultStdout, &defaultStderr); err != nil {
		t.Fatalf("run(default) error = %v", err)
	}

	var hangingStdout bytes.Buffer
	var hangingStderr bytes.Buffer
	if err := run([]string{"-mode", "plan", "-wrap-width", "50", "-hanging-indent"}, bytes.NewReader(dcaYAML), &hangingStdout, &hangingStderr); err != nil {
		t.Fatalf("run(-hanging-indent) error = %v", err)
	}

	defaultLine := lineContaining(defaultStdout.String(), "method: Row)")
	hangingLine := lineContaining(hangingStdout.String(), "method: Row)")
	if defaultLine == "" || hangingLine == "" {
		t.Fatalf("expected wrapped Batch Scan continuation line\ndefault=%q\nhanging=%q", defaultLine, hangingLine)
	}
	if defaultLine == hangingLine {
		t.Fatalf("continuation line unchanged:\n%s", defaultLine)
	}
	if !strings.Contains(defaultLine, "|  method: Row)") {
		t.Fatalf("default line = %q, want tree-aligned continuation marker", defaultLine)
	}
	if strings.Contains(hangingLine, "|  method: Row)") {
		t.Fatalf("hanging line = %q, want node-prefix hanging indent", hangingLine)
	}
}

func TestRun_CustomColumn(t *testing.T) {
	t.Parallel()

	var stdout bytes.Buffer
	var stderr bytes.Buffer
	err := run([]string{
		"-mode", "plan",
		"-custom-column", `{"name":"Literal,Value","template":"{{printf \"%s:%s,%s\" \"a\" \"b\" \"c\"}}"}`,
		"-custom-column", `{"name":"Operator","template":"{{.Text}}"}`,
	}, bytes.NewReader(dcaYAML), &stdout, &stderr)
	if err != nil {
		t.Fatalf("run(-custom-column) error = %v", err)
	}

	if got := stderr.String(); got != "" {
		t.Fatalf("stderr = %q, want empty", got)
	}
	if !strings.Contains(stdout.String(), "Literal,Value") {
		t.Fatalf("stdout = %q, want custom column header", stdout.String())
	}
	if !strings.Contains(stdout.String(), "a:b,c") {
		t.Fatalf("stdout = %q, want literal colon/comma content", stdout.String())
	}
}

func TestRun_CustomColumnSeekCountAndHashJoinPasses(t *testing.T) {
	t.Parallel()

	// A reported zero must remain visible. The last scan has no counters.
	const input = `{"planNodes":[
  {"kind":"RELATIONAL","displayName":"Hash Join","childLinks":[{"childIndex":1},{"childIndex":2}],
   "executionStats":{"HashJoin Extra Build Passes":{"total":"0","unit":"times"}}},
  {"index":1,"kind":"RELATIONAL","displayName":"Scan",
   "executionStats":{"Seek Count":{"total":"1153","unit":"times"}}},
  {"index":2,"kind":"RELATIONAL","displayName":"Scan"}
]}`
	for _, tc := range []struct {
		name string
		flag string
		want string
	}{
		{"columns", "--disallow-unknown-stats", "0|Hash Join||0\n1|+- Scan|1153\n2|+- Scan"},
		{"inline", "--inline-stats", "0|Hash Join (Extra=0)\n1|+- Scan (Seeks=1153)\n2|+- Scan"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run([]string{
				"--mode", "PROFILE", "--tableless", "--print", "none", tc.flag,
				"--custom-column", `{"name":"ID","template":"{{.ID}}"}`,
				"--custom-column", `{"name":"Operator","template":"{{.Text}}"}`,
				"--custom-column", `{"name":"Seeks","template":"{{.ExecutionStats.SeekCount.Total}}"}`,
				"--custom-column", `{"name":"Extra","template":"{{.ExecutionStats.HashJoinExtraBuildPasses.Total}}"}`,
			}, strings.NewReader(input), &stdout, &stderr)
			if err != nil {
				t.Fatalf("run() error = %v\nstderr=%s", err, stderr.String())
			}
			if diff := cmp.Diff(tc.want, strings.TrimSuffix(stdout.String(), "\n")); diff != "" {
				t.Errorf("output mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRun_InlineCustomColumnKeepsRowContext(t *testing.T) {
	t.Parallel()

	plans := []struct {
		name  string
		input string
		want  []string
	}{
		{
			name: "ids and operator",
			input: `{"planNodes":[` +
				`{"index":0,"kind":"RELATIONAL","displayName":"Union","childLinks":[{"childIndex":1}]},` +
				`{"index":1,"kind":"RELATIONAL","displayName":"Scan"}]}`,
			want: []string{
				"0|Union (node=0, name=Union, fid=0, op=Union)",
				"1|+- Scan (node=1, name=Scan, fid=1, op=+- Scan)",
			},
		},
		{
			name: "predicate format id",
			input: `{"planNodes":[` +
				`{"index":0,"kind":"RELATIONAL","displayName":"Filter","childLinks":[{"childIndex":1,"type":"Condition"},{"childIndex":2}]},` +
				`{"index":1,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"a > 1"}},` +
				`{"index":2,"kind":"RELATIONAL","displayName":"Scan"}]}`,
			want: []string{
				"*0|Filter (node=0, name=Filter, fid=*0, op=Filter)",
				"2|+- Scan (node=2, name=Scan, fid=2, op=+- Scan)",
			},
		},
	}

	always := []string{
		"-mode", "PLAN",
		"-print", "none",
		"-tableless",
		"-custom-column", `{"name":"ID","template":"{{.FormatID}}","inline":"NEVER"}`,
		"-custom-column", `{"name":"Operator","template":"{{.Text}}","inline":"NEVER"}`,
		"-custom-column", `{"name":"node","template":"{{.ID}}","inline":"ALWAYS"}`,
		"-custom-column", `{"name":"name","template":"{{.DisplayName}}","inline":"ALWAYS"}`,
		"-custom-column", `{"name":"fid","template":"{{.FormatID}}","inline":"ALWAYS"}`,
		"-custom-column", `{"name":"op","template":"{{.Text}}","inline":"ALWAYS"}`,
	}
	for _, tc := range plans {
		t.Run(tc.name+"/always", func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if err := run(always, strings.NewReader(tc.input), &stdout, &stderr); err != nil {
				t.Fatalf("run() error = %v\nstderr=%s", err, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
			for _, want := range tc.want {
				if !strings.Contains(stdout.String(), want) {
					t.Fatalf("stdout = %q, want substring %q", stdout.String(), want)
				}
			}
		})
		t.Run(tc.name+"/never", func(t *testing.T) {
			args := []string{
				"-mode", "PLAN",
				"-print", "none",
				"-tableless",
				"-custom-column", `{"name":"ID","template":"{{.FormatID}}","inline":"NEVER"}`,
				"-custom-column", `{"name":"Operator","template":"{{.Text}}","inline":"NEVER"}`,
				"-custom-column", `{"name":"node","template":"{{.ID}}","inline":"NEVER"}`,
			}
			var stdout, stderr bytes.Buffer
			if err := run(args, strings.NewReader(tc.input), &stdout, &stderr); err != nil {
				t.Fatalf("run() error = %v\nstderr=%s", err, stderr.String())
			}
			if stderr.Len() != 0 {
				t.Fatalf("stderr = %q, want empty", stderr.String())
			}
			for _, want := range []string{"|0", "|1", "|2"} {
				if tc.name == "ids and operator" && want == "|2" {
					continue
				}
				if tc.name == "predicate format id" && want == "|1" {
					continue
				}
				if !strings.Contains(stdout.String(), want) {
					t.Fatalf("stdout = %q, want substring %q", stdout.String(), want)
				}
			}
		})
	}
}

func TestRun_InlineSharedNodeKeepsOccurrenceContext(t *testing.T) {
	t.Parallel()

	plan := `{"planNodes":[` +
		`{"kind":"RELATIONAL","displayName":"Cross Apply","childLinks":[{"childIndex":1},{"childIndex":1,"type":"Map"}]},` +
		`{"index":1,"kind":"RELATIONAL","displayName":"Scan","metadata":{"scan_target":"Albums","execution_method":"Batch","scan_method":"Auto"},"childLinks":[{"childIndex":2,"type":"Condition","variable":"$v1"}]},` +
		`{"index":2,"kind":"SCALAR","displayName":"Function","shortRepresentation":{"description":"x > 0"}}]}`
	ctxTemplate := `<CTX>{{.ID}}/{{.DisplayName}}/{{.FormatID}}/{{len .Predicates}}/{{len .ScalarChildLinks}}/{{printf "%q" .NodeText}}/{{printf "%q" .TreePart}}/{{printf "%q" .Text}}</CTX>`
	ctxPattern := regexp.MustCompile(`<CTX>.*?</CTX>`)
	policies := []struct {
		name   string
		inline string
		flag   bool
	}{
		{name: "NEVER", inline: "NEVER"},
		{name: "ALWAYS", inline: "ALWAYS"},
		{name: "flag", inline: "CAN", flag: true},
	}

	for _, compact := range []bool{false, true} {
		var want []string
		for _, policy := range policies {
			name := "standard/" + policy.name
			if compact {
				name = "compact/" + policy.name
			}
			t.Run(name, func(t *testing.T) {
				args := []string{"-mode", "PLAN", "-print", "none", "-tableless"}
				if compact {
					args = append(args, "-compact")
				}
				if policy.flag {
					args = append(args, "-inline-stats")
				}
				args = append(args,
					"-custom-column", `{"name":"ID","template":"{{.FormatID}}","inline":"NEVER"}`,
					"-custom-column", `{"name":"Operator","template":"{{.Text}}","inline":"NEVER"}`,
					"-custom-column", `{"name":"ctx","template":`+strconvQuote(ctxTemplate)+`,"inline":"`+policy.inline+`"}`,
				)
				var stdout, stderr bytes.Buffer
				if err := run(args, strings.NewReader(plan), &stdout, &stderr); err != nil {
					t.Fatalf("run() error = %v\nstderr=%s", err, stderr.String())
				}
				if stderr.Len() != 0 {
					t.Fatalf("stderr = %q, want empty", stderr.String())
				}
				got := ctxPattern.FindAllString(stdout.String(), -1)
				if len(got) != 3 {
					t.Fatalf("contexts = %#v, want 3\nstdout=%s", got, stdout.String())
				}
				if want == nil {
					want = got
					if !strings.Contains(got[1], "[Input]") || !strings.Contains(got[2], "[Map]") {
						t.Fatalf("contexts = %#v, want Input and Map labels", got)
					}
					if !strings.Contains(got[1], "/1/1/") || !strings.Contains(got[1], "scan_method") {
						t.Fatalf("contexts = %#v, want predicate, scalar link, and metadata", got)
					}
					return
				}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Fatalf("inline context mismatch (-never +%s):\n%s", policy.name, diff)
				}
			})
		}
	}
}

func strconvQuote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

func lineContaining(s, needle string) string {
	for _, line := range strings.Split(s, "\n") {
		if strings.Contains(line, needle) {
			return line
		}
	}
	return ""
}
