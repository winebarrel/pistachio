package format

import (
	"regexp"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

var directivePattern = regexp.MustCompile(`^--[ \t]*pista:`)

// place is where a token landed in the rendered text: the line it is on, the
// column the token before it ended at, and the column it starts at itself.
type place struct {
	line    int
	prevEnd int
	start   int
}

// alignPads returns the number of extra spaces to write before each token so
// that the types of a definition list line up, and the comments that end its
// column lines line up as well. A blank line or a comment on a line of its own
// splits the list into groups that are aligned on their own. A directive does
// not, since it belongs to the column after it. Only the columns of a CREATE
// TABLE or a composite type take part: a constraint is often much longer than
// a column, and would push every comment out.
func alignPads(toks []*token, stmts []stmt, regions []*region, places []place) []int {
	pads := make([]int, len(toks))

	for _, s := range stmts {
		defs := columnDefs(s.node)
		if len(defs) == 0 {
			continue
		}

		lo, hi := tokenRange(toks, s)
		starts := make(map[int]bool, len(defs))
		for _, def := range defs {
			starts[int(def.Location)] = true
		}

		var types, comments []int
		flush := func() {
			pad(pads, places, types, nil)
			typePad := make(map[int]int, len(types))
			for _, i := range types {
				typePad[places[i].line] = pads[i]
			}
			pad(pads, places, comments, typePad)
			types, comments = nil, nil
		}

		for i := lo; i+1 < hi; i++ {
			// A blank line or a comment on a line of its own ends the group.
			if i > lo && (places[i].line-places[i-1].line > 1 || ownLineComment(toks, places, i)) {
				flush()
			}
			if regions[i] == nil || !starts[toks[i].start] {
				continue
			}

			line := places[i].line
			if places[i+1].line == line && !toks[i+1].isComment() {
				types = append(types, i+1)
			}

			last := i
			for last+1 < hi && regions[last+1] != nil && places[last+1].line == line {
				last++
			}
			// A token that spans lines leaves the comment on another line
			// than the column, and the comment is not aligned.
			if toks[last].isComment() && !spansLines(toks[i:last+1]) {
				comments = append(comments, last)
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

// ownLineComment reports whether token i is a comment with nothing else on its
// line, other than a directive. It needs a token on each side of i.
func ownLineComment(toks []*token, places []place, i int) bool {
	return toks[i].isComment() &&
		!directivePattern.MatchString(toks[i].out) &&
		places[i-1].line < places[i].line &&
		places[i].line < places[i+1].line
}

func spansLines(toks []*token) bool {
	for _, t := range toks {
		if strings.Contains(t.out, "\n") {
			return true
		}
	}

	return false
}

// columnDefs returns the columns of a CREATE TABLE or a composite type.
func columnDefs(node *pg_query.Node) []*pg_query.ColumnDef {
	var defs []*pg_query.ColumnDef
	for _, elts := range [][]*pg_query.Node{
		node.GetCreateStmt().GetTableElts(),
		node.GetCompositeTypeStmt().GetColdeflist(),
	} {
		for _, n := range elts {
			if def := n.GetColumnDef(); def != nil {
				defs = append(defs, def)
			}
		}
	}

	return defs
}
