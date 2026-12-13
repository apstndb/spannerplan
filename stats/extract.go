package stats

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

func Extract(node *spannerpb.PlanNode, disallowUnknownFields bool) (*ExecutionStats, error) {
	var executionStats ExecutionStats
	if err := jsonRoundtrip(stringMetricValues(node.GetExecutionStats()), &executionStats, disallowUnknownFields); err != nil {
		return nil, err
	}
	return &executionStats, nil
}

// Captures normally quote metric values. Imported JSON or YAML may use
// numbers, including zero. Normalize those without changing the input plan
// or hiding unknown fields from the strict decoder.
func stringMetricValues(raw *structpb.Struct) *structpb.Struct {
	out := raw
	for key, metric := range raw.GetFields() {
		fields := metric.GetStructValue().GetFields()
		for _, field := range [...]string{"total", "mean", "std_deviation"} {
			n, ok := fields[field].GetKind().(*structpb.Value_NumberValue)
			// Leave invalid numbers for the protobuf JSON encoder to reject.
			if !ok || math.IsInf(n.NumberValue, 0) || math.IsNaN(n.NumberValue) {
				continue
			}
			if out == raw {
				out = proto.Clone(raw).(*structpb.Struct)
			}
			value := strconv.FormatFloat(n.NumberValue, 'f', -1, 64)
			out.Fields[key].GetStructValue().Fields[field] = structpb.NewStringValue(value)
		}
	}
	return out
}

func jsonRoundtrip(input interface{}, output interface{}, disallowUnknownFields bool) error {
	b, err := json.Marshal(input)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	if disallowUnknownFields {
		dec.DisallowUnknownFields()
	}
	err = dec.Decode(output)
	if err != nil {
		return err
	}
	return nil
}
