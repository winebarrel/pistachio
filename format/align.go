package format

import (
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// place is where a token landed in the rendered text: the line it is on, the
// column the token before it ended at, and the column it starts at itself.
type place struct {
	line    int
	prevEnd int
	start   int
}

// alignPads returns the number of extra spaces to write before each token so
// that the types of a definition list line up, and the comments that end its
// column lines line up as well. Columns on consecutive lines form a group that
// is aligned on its own, so a line that starts no column, such as a blank line,
// a comment or a constraint, ends it. Within a group, a column without a
// comment splits the comments, but not the types. A label of an enum is
// treated as a column that has no type.
func alignPads(toks []*token, stmts []stmt, regions []*region, places []place) []int {
	pads := make([]int, len(toks))

	for _, s := range stmts {
		lo, hi := tokenRange(toks, s)
		isEnum := s.node.GetCreateEnumStmt() != nil

		var starts map[int]bool
		if isEnum {
			starts = labelStarts(toks[lo:hi], regions[lo:hi])
		} else {
			starts = columnStarts(s.node)
		}
		if len(starts) == 0 {
			continue
		}

		var types []int
		comments := [][]int{nil}
		flush := func() {
			pad(pads, places, types, nil)
			typePad := make(map[int]int, len(types))
			for _, i := range types {
				typePad[places[i].line] = pads[i]
			}
			for _, sel := range comments {
				pad(pads, places, sel, typePad)
			}
			types, comments = nil, [][]int{nil}
		}

		prevLine := 0
		for i := lo; i+1 < hi; i++ {
			if regions[i] == nil || !starts[toks[i].start] {
				continue
			}

			line := places[i].line
			if line-prevLine > 1 {
				flush()
			}
			prevLine = line

			if !isEnum && places[i+1].line == line && !toks[i+1].isComment() {
				types = append(types, i+1)
			}

			last := i
			for last+1 < hi && regions[last+1] != nil && places[last+1].line == line {
				last++
			}
			// A token that spans lines leaves the comment on another line
			// than the column, and the comment is not aligned.
			if toks[last].isComment() && !spansLines(toks[i:last+1]) {
				comments[len(comments)-1] = append(comments[len(comments)-1], last)
			} else {
				comments = append(comments, nil)
			}
		}

		flush()
	}

	return pads
}

// pad lines the tokens in sel up one space after the longest text in front of
// them. shift holds what each line has already been moved by. The target is
// taken from the end of the previous token rather than from the start of this
// one, so whether the input had a space there makes no difference.
func pad(pads []int, places []place, sel []int, shift map[int]int) {
	target := 0
	for _, i := range sel {
		target = max(target, places[i].prevEnd+shift[places[i].line]+1)
	}
	for _, i := range sel {
		pads[i] = target - places[i].start - shift[places[i].line]
	}
}

func spansLines(toks []*token) bool {
	for _, t := range toks {
		if strings.Contains(t.out, "\n") {
			return true
		}
	}

	return false
}

// columnStarts returns the offsets where the columns of a CREATE TABLE or a
// composite type start.
func columnStarts(node *pg_query.Node) map[int]bool {
	starts := make(map[int]bool)
	for _, elts := range [][]*pg_query.Node{
		node.GetCreateStmt().GetTableElts(),
		node.GetCompositeTypeStmt().GetColdeflist(),
	} {
		for _, n := range elts {
			if def := n.GetColumnDef(); def != nil {
				starts[int(def.Location)] = true
			}
		}
	}

	return starts
}

// labelStarts returns the offsets where the labels of an enum start. The parse
// tree holds no location for a label, so they are read off the tokens: a label
// follows the opening parenthesis or a comma.
func labelStarts(toks []*token, regions []*region) map[int]bool {
	starts := make(map[int]bool)
	first := false
	for i, t := range toks {
		switch {
		case regions[i] == nil || t.isComment():
		case t.orig == "(" || t.orig == ",":
			first = true
		case first:
			starts[t.start] = t.orig != ")"
			first = false
		}
	}

	return starts
}
