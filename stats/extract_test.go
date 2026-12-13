package stats_test

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/apstndb/spannerplan/stats"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestExtractRejectsNonFiniteTotal(t *testing.T) {
	t.Parallel()

	s, err := structpb.NewStruct(map[string]any{
		"Seek Count": map[string]any{"total": math.Inf(1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stats.Extract(&spannerpb.PlanNode{ExecutionStats: s}, false); err == nil {
		t.Fatal("expected invalid protobuf number to be rejected")
	}
}

func TestExtractProfileCounters(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		seek, extra any
	}{
		{"strings", "1153", "0"},
		{"numbers", 1153, 0},
		{"additional passes", 0, "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := structpb.NewStruct(map[string]any{
				"Seek Count":                  map[string]any{"total": tc.seek, "unit": "times", "mean": 0.5, "std_deviation": 0},
				"HashJoin Extra Build Passes": map[string]any{"total": tc.extra, "unit": "times", "mean": 0.5, "std_deviation": 0},
			})
			if err != nil {
				t.Fatal(err)
			}
			original := proto.Clone(s)
			node := &spannerpb.PlanNode{ExecutionStats: s}
			got, err := stats.Extract(node, true)
			if err != nil {
				t.Fatal(err)
			}
			if want := fmt.Sprint(tc.seek) + " times"; got.SeekCount.String() != want {
				t.Errorf("SeekCount = %q, want %q", got.SeekCount, want)
			}
			if want := fmt.Sprint(tc.extra) + " times"; got.HashJoinExtraBuildPasses.String() != want {
				t.Errorf("HashJoinExtraBuildPasses = %q, want %q", got.HashJoinExtraBuildPasses, want)
			}
			for _, metric := range []stats.ExecutionStatsValue{got.SeekCount, got.HashJoinExtraBuildPasses} {
				if metric.Mean != "0.5" || metric.StdDeviation != "0" {
					t.Errorf("numeric mean and standard deviation = %q, %q", metric.Mean, metric.StdDeviation)
				}
			}
			if !proto.Equal(original, node.ExecutionStats) {
				t.Fatal("Extract changed the input counters")
			}

			s.Fields["Other Counter"] = structpb.NewStructValue(&structpb.Struct{})
			if _, err := stats.Extract(node, true); err == nil || !strings.Contains(err.Error(), "Other Counter") {
				t.Fatalf("strict extraction error = %v, want unknown counter", err)
			}
			if _, err := stats.Extract(node, false); err != nil {
				t.Fatalf("permissive extraction: %v", err)
			}
		})
	}
}
