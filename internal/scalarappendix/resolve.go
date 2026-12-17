package scalarappendix

import (
	"regexp"
	"strings"

	"github.com/apstndb/spannerplan/plantree"
)

// Only use a binding that is unique among the supplied rows. A shared plan
// node can occur more than once. Replaying its identical link is harmless.
// A unique binding is a display hint, not proof of the reference's scope.
type scalarBinding struct {
	owner int32
	link  plantree.ScalarChildLink
}

type scalarLinkResolver map[string]scalarBinding

func newScalarLinkResolver(rows []plantree.RowWithPredicates) scalarLinkResolver {
	r := scalarLinkResolver{}
	for _, row := range rows {
		for _, l := range row.ScalarChildLinks {
			if l.Variable == "" {
				continue
			}
			if row.DisplayName == "Array Unnest" && l.Type == "" {
				// An element is not its input array, and NONE is not a position.
				// Reserve these names even if another operator binds one too.
				r[l.Variable] = scalarBinding{}
				continue
			}
			l.Description = strings.TrimSpace(l.Description)
			if isOrderingScalarLink(row, l) {
				// Direction belongs to the key at this Sort, not to its value
				// when consumed by a later Sort or Aggregate.
				l.Description, _ = splitKeyOrder(l.Description)
			}
			b := scalarBinding{owner: row.ID, link: l}
			if prev, ok := r[l.Variable]; ok && prev != b {
				// Leave a tombstone so a third occurrence cannot win.
				b = scalarBinding{}
			}
			r[l.Variable] = b
		}
	}
	return r
}

func splitKeyOrder(s string) (string, string) {
	for _, suffix := range []string{
		" (ASC)", " (DESC)", " (ASC NULLS FIRST)", " (ASC NULLS LAST)",
		" (DESC NULLS FIRST)", " (DESC NULLS LAST)",
	} {
		if before, ok := strings.CutSuffix(s, suffix); ok {
			return before, suffix
		}
	}
	return s, ""
}

func (r scalarLinkResolver) formatKeyScalarLink(l plantree.ScalarChildLink, recursive bool) string {
	body, suffix := splitKeyOrder(strings.TrimSpace(l.Description))
	e := scalarExpansion{bindings: r, recursive: recursive, active: make(map[string]bool), left: maxScalarBytes}
	value, ok := e.expand(body, l.DisplayName)
	if !ok {
		return normalizeKeyOrderSuffix(l.Description)
	}
	return normalizeKeyOrderSuffix(value + suffix)
}

func (r scalarLinkResolver) formatAggregateScalarLink(link plantree.ScalarChildLink, recursive bool) string {
	if link.Type == "Key" {
		return r.formatKeyScalarLink(link, recursive)
	}
	return link.Description
}

const (
	maxScalarBytes = 64 << 10
	maxScalarDepth = 64
)

// The active path detects cycles. A separate per-key byte budget for all
// visited descriptions also bounds repeated expansion of an acyclic graph.
type scalarExpansion struct {
	bindings  scalarLinkResolver
	recursive bool
	active    map[string]bool
	left      int
}

func (e *scalarExpansion) replace(ref string, embedded bool) (string, bool) {
	b := e.bindings[strings.TrimPrefix(ref, "$")].link
	if b.Description == "" {
		return ref, true
	}
	if e.active[ref] || len(e.active) >= maxScalarDepth {
		return "", false
	}
	value := b.Description
	if e.recursive {
		e.active[ref] = true
		var ok bool
		value, ok = e.expand(value, b.DisplayName)
		delete(e.active, ref)
		if !ok {
			return "", false
		}
	} else {
		e.left -= len(value)
		if e.left < 0 {
			return "", false
		}
	}
	// Keep an inlined operator expression together inside another expression.
	// Ordinals such as $k_<1> are part of a name, not comparisons.
	if embedded && strings.ContainsAny(value, " \t\r\n+-*/%=|&^!<>~") && scalarToken.FindString(value) != value {
		value = "(" + value + ")"
	}
	return value, true
}

// Generated names include apostrophes, dotted components and ordinals
// such as k_<1>. Never substitute only a prefix of one of these names.
const scalarPart = `(?:[\p{L}\p{N}_']|<[0-9]+>)+`

var scalarToken = regexp.MustCompile(`^\$` + scalarPart + `(?:\.` + scalarPart + `)*`)

func (e *scalarExpansion) expand(s, kind string) (string, bool) {
	e.left -= len(s)
	if e.left < 0 {
		return "", false
	}
	if !strings.Contains(s, "$") {
		return s, true
	}
	// A Field can spell the same as a variable with a dotted name.
	// Do not resolve it as that variable. A Field over an expression
	// (e.g. IF(...).price) can still contain other references.
	if kind == "Constant" || kind == "Parameter" || (kind == "Field" && strings.HasPrefix(s, "$")) {
		return s, true
	}
	// A typed Reference identifies one name. A name may itself contain
	// punctuation. Only untyped or compound expressions need tokenization.
	if kind == "Reference" && strings.HasPrefix(s, "$") {
		return e.replace(s, false)
	}
	// Synthetic rows can lack DisplayName or present an expression
	// such as COUNT_FINAL($v1) as a Reference. Handle those as text.
	var out strings.Builder
	last := 0
	for i := 0; i < len(s); {
		switch s[i] {
		case '\'', '"', '`':
			end, ok := quotedEnd(s, i)
			if !ok {
				return "", false
			}
			i = end
		case '$':
			ref := scalarToken.FindString(s[i:])
			if ref == "" {
				i++
				continue
			}
			// A reference surrounded by parentheses already has grouping.
			end := i + len(ref)
			grouped := i > 0 && end < len(s) && s[i-1] == '(' && s[end] == ')'
			v, ok := e.replace(ref, len(s) != len(ref) && !grouped)
			if !ok {
				return "", false
			}
			out.WriteString(s[last:i])
			out.WriteString(v)
			i += len(ref)
			last = i
		default:
			i++
		}
	}
	if last == 0 {
		return s, true
	}
	out.WriteString(s[last:])
	return out.String(), true
}

// Keep dollar signs inside literals and quoted identifiers opaque. A single
// quote character inside a triple-quoted literal does not close the span.
func quotedEnd(s string, start int) (int, bool) {
	delim := s[start : start+1]
	if s[start] != '`' && start+3 <= len(s) && s[start+1] == s[start] && s[start+2] == s[start] {
		delim = s[start : start+3]
	}
	for i := start + len(delim); i < len(s); i++ {
		if s[i] == '\\' {
			i++
			continue
		}
		if strings.HasPrefix(s[i:], delim) {
			return i + len(delim), true
		}
	}
	return 0, false
}
