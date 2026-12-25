package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"

	sppb "cloud.google.com/go/spanner/apiv1/spannerpb"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/apstndb/spannerplan"
	"github.com/apstndb/spannerplan/plantree"
)

// document pairs the decoded plan with the JSON that it came from. The decoder
// discards fields that the installed protobuf package does not define, such as
// query advice in older versions, so facets read those from raw values.
type document struct {
	// Input is exactly what was read. Raw values inside it are not normalized.
	Input []byte

	plan *spannerplan.QueryPlan
	// rawNodes has one object for each plan node, in the same order.
	rawNodes []map[string]any
	// advice and queryStats are nil when absent.
	advice, queryStats any
	unrecognized       []entry
}

// entry is one comparable fact. Paths never contain capture-local node IDs,
// except in unrecognized, which locates raw JSON.
type entry struct {
	path, value string
	// counter is set only for counters.
	counter counterName
}

// counterName keeps the parts of a counter's path apart, because a counter
// can have any name.
type counterName struct {
	owner string // operator or scalar path, or queryOwner
	key   string // top-level name exactly as reported
	name  string // key and the path to one leaf, such as rows.total
}

const queryOwner = "query"

func loadDocument(path string) (*document, error) {
	input, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return parseDocument(input)
}

// parseDocument accepts a ResultSet, ResultSetStats or QueryPlan in JSON, with
// either protobuf field spelling. It rejects YAML, because a conversion would
// no longer describe the original values.
func parseDocument(input []byte) (*document, error) {
	d := &document{Input: input}
	top, err := decodeObject(input)
	if err != nil {
		return nil, fmt.Errorf("facet comparison needs one JSON object: %w", err)
	}

	// Keep this precedence in line with spannerplan.ExtractQueryPlan.
	stats, _, err := spannerplan.ExtractQueryPlan(input)
	if err != nil {
		return nil, err
	}
	rawStats, rawPlan := top, top
	message := (&sppb.ResultSetStats{}).ProtoReflect().Descriptor()
	if nested, err := field(top, "queryPlan", "query_plan"); err != nil {
		return nil, err
	} else if nested != nil {
		rawPlan, _ = nested.(map[string]any)
	} else if nodes, err := field(top, "planNodes", "plan_nodes"); err != nil {
		return nil, err
	} else if nodes != nil {
		rawStats = nil
		message = (&sppb.QueryPlan{}).ProtoReflect().Descriptor()
	} else {
		message = (&sppb.ResultSet{}).ProtoReflect().Descriptor()
		rawStats, _ = top["stats"].(map[string]any)
		nested, err := field(rawStats, "queryPlan", "query_plan")
		if err != nil {
			return nil, err
		}
		rawPlan, _ = nested.(map[string]any)
	}

	if d.plan, err = spannerplan.New(stats.GetQueryPlan().GetPlanNodes()); err != nil {
		return nil, err
	}
	nodes, err := field(rawPlan, "planNodes", "plan_nodes")
	if err != nil {
		return nil, err
	}
	list, _ := nodes.([]any)
	if len(list) != len(d.plan.PlanNodes()) {
		return nil, errors.New("raw and decoded plan nodes differ")
	}
	for _, node := range list {
		raw, _ := node.(map[string]any)
		d.rawNodes = append(d.rawNodes, raw)
	}
	if d.advice, err = field(rawPlan, "queryAdvice", "query_advice"); err != nil {
		return nil, err
	}
	if d.queryStats, err = field(rawStats, "queryStats", "query_stats"); err != nil {
		return nil, err
	}
	err = d.findUnrecognized(message, top, "")
	return d, err
}

// decodeObject keeps number spellings and rejects duplicate keys, which
// encoding/json would silently resolve to the last value.
func decodeObject(input []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(input))
	dec.UseNumber()
	value, err := decodeValue(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected data after the JSON value")
	}
	object, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("not a JSON object")
	}
	return object, nil
}

func decodeValue(dec *json.Decoder) (any, error) {
	token, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch token {
	case json.Delim('['):
		list := []any{}
		for dec.More() {
			value, err := decodeValue(dec)
			if err != nil {
				return nil, err
			}
			list = append(list, value)
		}
		_, err = dec.Token()
		return list, err
	case json.Delim('{'):
		object := map[string]any{}
		for dec.More() {
			token, err := dec.Token()
			if err != nil {
				return nil, err
			}
			key, _ := token.(string)
			if _, dup := object[key]; dup {
				return nil, fmt.Errorf("duplicate JSON key %q", key)
			}
			if object[key], err = decodeValue(dec); err != nil {
				return nil, err
			}
		}
		_, err = dec.Token()
		return object, err
	}
	return token, nil
}

// field reads a protobuf field by either JSON spelling. As in protojson, null
// means unset.
func field(object map[string]any, jsonName, protoName string) (any, error) {
	a, hasA := object[jsonName]
	b, hasB := object[protoName]
	if hasA && hasB {
		return nil, fmt.Errorf("both %s and %s are set", jsonName, protoName)
	}
	if hasA {
		return a, nil
	}
	return b, nil
}

func encode(value any) string {
	var b strings.Builder
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(value); err != nil {
		// Every value came from the JSON decoder.
		panic(err)
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// findUnrecognized lists fields and enum values that the installed protobuf
// package does not define and that no facet reads.
func (d *document) findUnrecognized(message protoreflect.MessageDescriptor, object map[string]any, path string) error {
	for _, key := range sortedKeys(object) {
		value, at := object[key], strings.TrimPrefix(path+"."+key, ".")
		fd := message.Fields().ByJSONName(key)
		if fd == nil {
			fd = message.Fields().ByName(protoreflect.Name(key))
		}
		if fd == nil {
			if message.Name() != "QueryPlan" || (key != "queryAdvice" && key != "query_advice") {
				d.unrecognized = append(d.unrecognized, entry{path: at, value: encode(value)})
			}
			continue
		}
		if other := fd.JSONName(); key != other {
			if _, both := object[other]; both {
				return fmt.Errorf("both %s and %s are set", other, key)
			}
		}
		if fd.IsMap() {
			continue // the only map holds scalars
		}
		items := []any{value}
		if fd.IsList() {
			items, _ = value.([]any)
		}
		for i, item := range items {
			itemPath := at
			if fd.IsList() {
				itemPath = fmt.Sprintf("%s[%d]", at, i)
			}
			switch {
			case fd.Enum() != nil:
				known := item == nil
				switch v := item.(type) {
				case string:
					known = fd.Enum().Values().ByName(protoreflect.Name(v)) != nil
				case json.Number:
					n, err := strconv.ParseInt(v.String(), 10, 32)
					known = err == nil && fd.Enum().Values().ByNumber(protoreflect.EnumNumber(n)) != nil
				}
				if !known {
					d.unrecognized = append(d.unrecognized, entry{path: itemPath, value: encode(item)})
				}
			case fd.Message() != nil && fd.Message().ParentFile().Package() != "google.protobuf":
				// Struct and other well-known types have no fixed schema.
				if child, ok := item.(map[string]any); ok {
					if err := d.findUnrecognized(fd.Message(), child, itemPath); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func sortedKeys(object map[string]any) []string {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}

// facets are independent views of one plan.
type facets struct {
	relational, scalars, counters []entry
	// ambiguous has siblings that only IDs or counters tell apart.
	ambiguous map[string]bool
}

type facetWalker struct {
	*document
	facets
	first       map[int32]string // first path of each visible node
	ancestors   map[int32]bool
	occurrences int
	// paths has the first path of every node, and subqueries the names that
	// refer to one. The target can come later in the walk.
	paths      map[int32]string
	subqueries []subqueryRef
}

type subqueryRef struct {
	path string
	node int32
}

func (d *document) facets() (*facets, error) {
	w := &facetWalker{document: d, first: map[int32]string{}, ancestors: map[int32]bool{}, paths: map[int32]string{}}
	w.ambiguous = map[string]bool{}
	if _, err := w.operator(nil, "", "root", 0); err != nil {
		return nil, err
	}
	// Report where each subquery points by path, because node IDs differ
	// between captures of the same plan.
	for _, ref := range w.subqueries {
		target, reached := w.paths[ref.node]
		if !reached {
			target = "a node outside the plan tree"
		}
		w.scalars = append(w.scalars, entry{path: ref.path, value: target})
	}
	return &w.facets, nil
}

// representation returns the node's own expression text and records its
// subquery references. It covers visible nodes too: the renderer shows an
// Array Subquery on a Scalar link as an operator.
func (w *facetWalker) representation(node *sppb.PlanNode, path string) string {
	s := node.GetShortRepresentation()
	if s == nil {
		return ""
	}
	names := make([]string, 0, len(s.GetSubqueries()))
	for name := range s.GetSubqueries() {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		w.subqueries = append(w.subqueries, subqueryRef{fmt.Sprintf("%s  subquery %q", path, name), s.GetSubqueries()[name]})
	}
	if len(names) > 0 {
		return fmt.Sprintf("%s subqueries %q", s.GetDescription(), names)
	}
	return s.GetDescription()
}

func (w *facetWalker) enter(node *sppb.PlanNode, depth int) error {
	w.occurrences++
	if depth > plantree.MaxPlantreeDepth || w.occurrences > plantree.MaxPlantreeOccurrences {
		return plantree.ErrTraversalLimitExceeded
	}
	if w.ancestors[node.GetIndex()] {
		return fmt.Errorf("cycle detected at PlanNode index %d", node.GetIndex())
	}
	w.ancestors[node.GetIndex()] = true
	return nil
}

func (w *facetWalker) visit(node *sppb.PlanNode, path string) {
	if _, seen := w.paths[node.GetIndex()]; !seen {
		w.paths[node.GetIndex()] = path
	}
}

func (w *facetWalker) leave(node *sppb.PlanNode) { delete(w.ancestors, node.GetIndex()) }

// operator records a visible node and returns a digest of its subtree that
// excludes IDs and counters. Unlike the renderer, it also shows a node whose
// kind this protobuf package does not define.
func (w *facetWalker) operator(link *sppb.PlanNode_ChildLink, linkType, path string, depth int) (string, error) {
	node := w.plan.GetNodeByChildLink(link)
	if err := w.enter(node, depth); err != nil {
		return "", err
	}
	defer w.leave(node)
	w.visit(node, path)
	content := w.describe(node, linkType, sppb.PlanNode_RELATIONAL)
	var subtree strings.Builder
	fmt.Fprintf(&subtree, "%q", content)
	if prior, shared := w.first[node.GetIndex()]; shared {
		// Sharing decides whether two counters describe one operator or two.
		content += ", same node as " + prior
	} else {
		w.first[node.GetIndex()] = path
	}
	w.relational = append(w.relational, entry{path: path, value: content})
	if text := w.representation(node, path); text != "" {
		w.scalars = append(w.scalars, entry{path: path + "  expression", value: text})
		fmt.Fprintf(&subtree, "expression%q", text)
	}
	stats, err := field(w.rawNodes[node.GetIndex()], "executionStats", "execution_stats")
	if err != nil {
		return "", err
	}
	w.counters = appendCounters(w.counters, path, stats)
	if err := w.children(node, path, false, &subtree, depth); err != nil {
		return "", err
	}
	return digest(&subtree), nil
}

// scalar records a hidden expression and everything below it. It returns the
// same kind of digest as operator.
func (w *facetWalker) scalar(link *sppb.PlanNode_ChildLink, linkType, path string, depth int) (string, error) {
	node := w.plan.GetNodeByChildLink(link)
	if err := w.enter(node, depth); err != nil {
		return "", err
	}
	defer w.leave(node)
	w.visit(node, path)
	content := w.describe(node, linkType, sppb.PlanNode_SCALAR)
	if link.GetVariable() != "" {
		content = "$" + link.GetVariable() + " := " + content
	}
	if text := w.representation(node, path); text != "" {
		content += ": " + text
	}
	w.scalars = append(w.scalars, entry{path: path, value: content})
	var subtree strings.Builder
	fmt.Fprintf(&subtree, "%q", content)
	stats, err := field(w.rawNodes[node.GetIndex()], "executionStats", "execution_stats")
	if err != nil {
		return "", err
	}
	w.counters = appendCounters(w.counters, path, stats)
	if err := w.children(node, path, true, &subtree, depth); err != nil {
		return "", err
	}
	return digest(&subtree), nil
}

type sibling struct {
	path string
	node int32
}

// children walks the links of a visible or hidden node and adds their digests
// to subtree. A relational node stays an operator below a hidden expression.
func (w *facetWalker) children(node *sppb.PlanNode, path string, hidden bool, subtree *strings.Builder, depth int) error {
	scalars, operators := 0, 0
	siblings := map[string][]sibling{}
	for i, child := range node.GetChildLinks() {
		childType := w.plan.LinkTypeInParent(node, i)
		target := w.plan.GetNodeByChildLink(child)
		if target.GetKind() == sppb.PlanNode_SCALAR && child.GetType() != "Scalar" {
			childPath := fmt.Sprintf("%s  scalar[%d]", path, scalars)
			if hidden {
				childPath = fmt.Sprintf("%s[%d]", path, i)
			}
			sum, err := w.scalar(child, childType, childPath, depth+1)
			if err != nil {
				return err
			}
			fmt.Fprintf(subtree, "scalar%q", sum)
			scalars++
			continue
		}
		childPath := fmt.Sprintf("%s/%d", path, operators)
		if child.GetVariable() != "" {
			w.scalars = append(w.scalars, entry{path: childPath + "  variable", value: child.GetVariable()})
			fmt.Fprintf(subtree, "variable%q", child.GetVariable())
		}
		sum, err := w.operator(child, childType, childPath, depth+1)
		if err != nil {
			return err
		}
		// Two links to one node cannot be confused: they report one set of
		// counters. Two nodes that look the same can.
		key := child.GetVariable() + "\x00" + sum
		same := append(siblings[key], sibling{childPath, target.GetIndex()})
		siblings[key] = same
		if slices.ContainsFunc(same, func(s sibling) bool { return s.node != same[0].node }) {
			for _, s := range same {
				w.ambiguous[s.path] = true
			}
		}
		fmt.Fprintf(subtree, "child%q", sum)
		operators++
	}
	return nil
}

// digest hashes each level so that deep plans do not repeat their descendants.
func digest(subtree *strings.Builder) string {
	sum := sha256.Sum256([]byte(subtree.String()))
	return string(sum[:])
}

func (w *facetWalker) describe(node *sppb.PlanNode, linkType string, usual sppb.PlanNode_Kind) string {
	raw := w.rawNodes[node.GetIndex()]
	var b strings.Builder
	if linkType != "" {
		fmt.Fprintf(&b, "[%s] ", linkType)
	}
	b.WriteString(node.GetDisplayName())
	if node.GetKind() != usual {
		fmt.Fprintf(&b, " (kind %s)", encode(raw["kind"]))
	}
	if object, _ := withoutNodeIDs(raw["metadata"]).(map[string]any); len(object) > 0 {
		b.WriteString(" " + encode(object))
	}
	return b.String()
}

// withoutNodeIDs drops the metadata that StructuralSignature also excludes.
func withoutNodeIDs(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			if key != "subquery_cluster_node" {
				out[key] = withoutNodeIDs(item)
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = withoutNodeIDs(item)
		}
		return out
	}
	return value
}

// leaves flattens nested JSON objects into dotted names. An absent value has
// no entry, so it stays distinct from zero.
func leaves(out []entry, name string, value any) []entry {
	object, ok := value.(map[string]any)
	if !ok || len(object) == 0 {
		if name == "" && (ok || value == nil) {
			return out
		}
		return append(out, entry{path: name, value: encode(value)})
	}
	for _, key := range sortedKeys(object) {
		part := key
		if strings.ContainsAny(key, `."`) {
			part = strconv.Quote(key)
		}
		if name != "" {
			part = name + "." + part
		}
		out = leaves(out, part, object[key])
	}
	return out
}

func appendCounters(out []entry, owner string, value any) []entry {
	object, _ := value.(map[string]any)
	for _, key := range sortedKeys(object) {
		for _, e := range leaves(nil, "", map[string]any{key: object[key]}) {
			e.counter = counterName{owner: owner, key: key, name: e.path}
			e.path = owner + "  " + e.path
			out = append(out, e)
		}
	}
	return out
}

// compareFacets compares every counter if selected is empty.
func compareFacets(left, right *document, selected []string) (string, error) {
	a, err := left.facets()
	if err != nil {
		return "", err
	}
	b, err := right.facets()
	if err != nil {
		return "", err
	}
	var out strings.Builder
	writeFacet(&out, "relational", a.relational, b.relational)
	writeFacet(&out, "scalars", a.scalars, b.scalars)
	writeFacet(&out, "advice", leaves(nil, "", wrap(left.advice)), leaves(nil, "", wrap(right.advice)))

	reported := map[string]bool{}
	counters := func(d *document, f *facets) []entry {
		all := append(appendCounters(nil, queryOwner, d.queryStats), f.counters...)
		return slices.DeleteFunc(all, func(e entry) bool {
			if e.counter.owner == queryOwner && e.counter.key == queryText {
				return true
			}
			keep := len(selected) == 0
			for _, name := range selected {
				if e.counter.matches(name) {
					keep, reported[name] = true, true
				}
			}
			return !keep
		})
	}
	x, y := counters(left, a), counters(right, b)
	sameOperators, sameScalars := slices.Equal(a.relational, b.relational), slices.Equal(a.scalars, b.scalars)
	var ambiguous []string
	for _, e := range a.relational {
		if a.ambiguous[e.path] || b.ambiguous[e.path] {
			ambiguous = append(ambiguous, e.path)
		}
	}
	skip := func(e entry) bool {
		owner := e.counter.owner
		if owner == queryOwner {
			return false
		}
		// Without the same steps, a path names a different operator on each side.
		return !sameOperators || !sameScalars && strings.Contains(owner, "  scalar[") ||
			slices.ContainsFunc(ambiguous, func(path string) bool {
				return owner == path || strings.HasPrefix(owner, path+"/") || strings.HasPrefix(owner, path+"  ")
			})
	}
	writeFacet(&out, "counters", slices.DeleteFunc(x, skip), slices.DeleteFunc(y, skip))
	for _, name := range selected {
		if !reported[name] {
			fmt.Fprintf(&out, "  %q is not reported in either input\n", name)
		}
	}
	if !sameOperators {
		out.WriteString("  operator counters not compared because the relational steps differ\n")
	} else {
		if !sameScalars {
			out.WriteString("  counters below scalar expressions not compared because the expressions differ\n")
		}
		for _, path := range ambiguous {
			fmt.Fprintf(&out, "  %s  ambiguous siblings, subtree counters not compared\n", path)
		}
	}
	if len(left.unrecognized)+len(right.unrecognized) > 0 {
		out.WriteString("unrecognized input, not part of any facet\n")
		writeEntries(&out, left.unrecognized, right.unrecognized, true)
	}
	return out.String(), nil
}

// queryText is a query statistic but not a counter.
const queryText = "query_text"

// matches accepts a whole counter by its exact name, or a leaf such as
// rows.total or one of the objects above it.
func (c counterName) matches(selected string) bool {
	return c.key == selected || c.name == selected || strings.HasPrefix(c.name, selected+".")
}

// wrap keeps present but empty advice distinct from absent advice.
func wrap(advice any) any {
	if advice == nil {
		return nil
	}
	return map[string]any{"queryAdvice": advice}
}

func writeFacet(out *strings.Builder, name string, a, b []entry) {
	state := "different"
	switch {
	case len(a)+len(b) == 0:
		state = "not reported"
	case slices.Equal(a, b):
		state = "equal"
	}
	fmt.Fprintf(out, "%s: %s\n", name, state)
	writeEntries(out, a, b, false)
}

// writeEntries prints differences by path, in the order of the inputs.
func writeEntries(out *strings.Builder, a, b []entry, all bool) {
	before, after := map[string]string{}, map[string]string{}
	var paths []string
	for _, e := range a {
		before[e.path] = e.value
		paths = append(paths, e.path)
	}
	for _, e := range b {
		if _, seen := before[e.path]; !seen {
			paths = append(paths, e.path)
		}
		after[e.path] = e.value
	}
	show := func(values map[string]string, path string) string {
		if value, ok := values[path]; ok {
			return value
		}
		return "missing"
	}
	for _, path := range paths {
		x, y := show(before, path), show(after, path)
		if x != y {
			fmt.Fprintf(out, "  %s  %s -> %s\n", path, x, y)
		} else if all {
			fmt.Fprintf(out, "  %s  %s in both\n", path, x)
		}
	}
}
