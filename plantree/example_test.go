package plantree_test

import (
	"fmt"
	"log"

	"github.com/apstndb/spannerplan"
	"github.com/apstndb/spannerplan/plantree"
)

func ExampleProcessPlanTree() {
	// A ResultSet can retain both the row type and the plan without any rows.
	const capture = `{
        "metadata":{"rowType":{"fields":[{"name":"Id","type":{"code":"INT64"}}]}},
        "stats":{"queryPlan":{"planNodes":[
            {"kind":"RELATIONAL","displayName":"Serialize Result","childLinks":[{"childIndex":1}]},
            {"index":1,"kind":"RELATIONAL","displayName":"Scan","executionStats":{"scanned_rows":{"total":"512"},"Seek Count":{"total":"641"}}}
        ]}}
    }`
	stats, rowType, err := spannerplan.ExtractQueryPlan([]byte(capture))
	if err != nil {
		log.Fatal(err)
	}
	plan, err := spannerplan.New(stats.GetQueryPlan().GetPlanNodes())
	if err != nil {
		log.Fatal(err)
	}
	root, err := plantree.ProcessPlanTree(plan)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(rowType.GetFields()[0].GetName(), root.Text)
	for _, child := range root.Children {
		fmt.Println(child.Text, child.ExecutionStats.ScannedRows.Total, child.ExecutionStats.SeekCount.Total)
	}
	// Output:
	// Id Serialize Result
	// Scan 512 641
}
