package diff

import (
	"fmt"
	"slices"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/internal/pgast"
	"github.com/winebarrel/pistachio/model"
	"github.com/winebarrel/pistachio/parser"
)

// equalViewDef compares two view definitions by parsing each side once,
// applying every available view normalization in place, then deparsing and
// comparing the resulting strings. proto.Equal cannot be used here because
// parse trees include source location information that differs when the
// same query has different formatting.
//
// Normalizations applied:
//   - an unnamed target is given the name PostgreSQL gives it, see nameTargets,
//   - schema/column qualification stripping (pg_get_viewdef adds
//     table-qualified columns and omits the default schema, parsed SQL is
//     the opposite); a column keeps its prefix when FROM has more than one
//     relation,
//   - output name stripping on every SELECT of a set operation but the
//     leftmost, where pg_get_viewdef repeats the leftmost names,
//   - LATERAL and alias-named column stripping on a function in FROM, see
//     normalizeFromFunctions,
//   - symmetric expression normalization via normalizeCheckExpr:
//     paren / text-like cast stripping and `= ANY(ARRAY[...])` -> `IN (...)`,
//   - asymmetric current-only cast alignment via alignCurrentCasts: strips
//     TypeCasts (notably 'lit'::enum_type) the catalog added but the user
//     didn't write. Top-level casts at the target list are preserved on
//     both sides since they affect the resulting view's column type.
//
// All of them walk the whole statement, so a nested SELECT, a join qualifier,
// a DISTINCT ON element, a named WINDOW or a sub-query gets the same
// treatment as the target list without any of them being enumerated here.
//
// The caller convention is equalViewDef(current, desired): current is the
// pg_get_viewdef form (from the catalog), desired is the user SQL. The
// asymmetric normalizations rely on that ordering.
func equalViewDef(current, desired string) bool {
	if current == desired {
		return true
	}
	curResult, errCur := pg_query.Parse("CREATE VIEW _v AS "+current, pg_query.ParseDefault)
	desResult, errDes := pg_query.Parse("CREATE VIEW _v AS "+desired, pg_query.ParseDefault)
	if errCur != nil || errDes != nil {
		return false
	}
	normalizeViewStmts(curResult.Stmts, catalogTargetName)
	normalizeViewStmts(desResult.Stmts, parser.FigureColname)
	if len(curResult.Stmts) == 1 && len(desResult.Stmts) == 1 {
		curResult.Stmts[0].Stmt = alignCurrentCasts(desResult.Stmts[0].Stmt, curResult.Stmts[0].Stmt)
	}
	curStr, errCur := pg_query.Deparse(curResult)
	desStr, errDes := pg_query.Deparse(desResult)
	return errCur == nil && errDes == nil && curStr == desStr
}

// normalizeViewStmts applies the equalViewDef normalizations to each
// statement in place, naming unnamed targets with name.
func normalizeViewStmts(stmts []*pg_query.RawStmt, name targetNamer) {
	for _, stmt := range stmts {
		nameTargets(stmt.Stmt, name)
		stripQualifications(stmt.Stmt)
		stripSetOpBranchNames(stmt.Stmt)
		normalizeFromFunctions(stmt.Stmt)
		stmt.Stmt = normalizeCheckExpr(stmt.Stmt)
	}
}

// canCreateOrReplaceView reports whether a view definition change can be
// expressed as CREATE OR REPLACE VIEW. PostgreSQL requires the new query to
// produce columns with the same names in the same order as the existing
// view; only appending new columns at the end is allowed. Removing,
// renaming, reordering, or replacing a column makes CREATE OR REPLACE fail
// with `cannot drop columns from view` (or a similar error), so the caller
// must use DROP + CREATE in that case.
//
// desiredNames is the column list the desired view keeps on its CREATE, which
// names its leading output columns in place of the query.
//
// Returns false when either side's output columns can't be determined
// statically (SELECT *, parse error). That conservatively routes uncertain
// cases through DROP + CREATE, which always works at the cost of briefly
// dropping privileges / dependent views; strictly better than leaving the
// bug in place.
//
// Known limitation: type-only changes on a same-named column (e.g.
// `SELECT n FROM t` -> `SELECT n::bigint AS n FROM t`) are reported as
// CREATE-OR-REPLACE-able because the names line up, but PostgreSQL still
// rejects them with `cannot change data type of view column`. pg_query
// doesn't perform type inference, so we can't detect this statically;
// users who hit it can resolve manually by adjusting the source DDL or
// dropping the view in a pre-step.
func canCreateOrReplaceView(current, desired string, desiredNames []string) bool {
	curCols, curOK := viewOutputColumns(current, catalogTargetName)
	desCols, desOK := viewOutputColumns(desired, parser.FigureColname)
	if !curOK || !desOK || len(desiredNames) > len(desCols) {
		return false
	}
	// The column list of CREATE VIEW v (x, y) names the leading columns.
	copy(desCols, desiredNames)
	return len(desCols) >= len(curCols) && slices.Equal(desCols[:len(curCols)], curCols)
}

// viewOutputColumns parses a view definition's SELECT body and returns the
// ordered list of output column names. A target written without an alias is
// named by name. Returns ok=false when a column can't be named statically
// (SELECT * or t.*) or when parsing fails.
func viewOutputColumns(definition string, name targetNamer) (cols []string, ok bool) {
	def := strings.TrimSpace(definition)
	def = strings.TrimSuffix(def, ";")
	result, err := pg_query.Parse("CREATE VIEW _v AS "+def, pg_query.ParseDefault)
	if err != nil || len(result.Stmts) != 1 {
		return nil, false
	}
	vs := result.Stmts[0].Stmt.GetViewStmt()
	if vs == nil || vs.Query == nil {
		return nil, false
	}
	return selectOutputColumns(vs.Query, name)
}

// selectOutputColumns walks a SelectStmt and returns the ordered names of
// its top-level target list. For UNION / INTERSECT / EXCEPT it recurses
// into the left arm, since PostgreSQL inherits set-operation result names
// from the first SELECT.
func selectOutputColumns(node *pg_query.Node, name targetNamer) ([]string, bool) {
	ss := node.GetSelectStmt()
	if ss == nil {
		return nil, false
	}
	if ss.Op != pg_query.SetOperation_SETOP_NONE {
		if ss.Larg == nil {
			return nil, false
		}
		return selectOutputColumns(&pg_query.Node{Node: &pg_query.Node_SelectStmt{SelectStmt: ss.Larg}}, name)
	}
	if len(ss.TargetList) == 0 {
		return nil, false
	}
	names := make([]string, 0, len(ss.TargetList))
	for _, t := range ss.TargetList {
		rt := t.GetResTarget()
		if rt == nil {
			return nil, false
		}
		if rt.Name != "" {
			names = append(names, rt.Name)
			continue
		}
		if rt.Val == nil || isStarRef(rt.Val) {
			return nil, false
		}
		names = append(names, name(rt.Val))
	}
	return names, true
}

// targetNamer returns the name of a SELECT target written without an alias.
type targetNamer func(*pg_query.Node) string

// catalogTargetName names a target of the pg_get_viewdef form that has no
// alias. pg_get_viewdef writes the name of every target but two kinds: a
// column that keeps its own name, and an expression PostgreSQL found no name
// for, which is called "?column?". So the name of an unnamed target is not
// figured from the expression here: the form pg_get_viewdef prints may be
// named differently from the one PostgreSQL named, as 'x' comes back as
// 'x'::text.
func catalogTargetName(val *pg_query.Node) string {
	if val.GetColumnRef() != nil {
		return parser.FigureColname(val)
	}
	return "?column?"
}

// nameTargets gives every SELECT target written without an alias the name
// PostgreSQL gives it, so `count(*)` and the `count(*) AS count` that
// pg_get_viewdef prints for it compare equal. It reaches every SELECT, a
// sub-query or CTE included. Of a set operation it names the leftmost SELECT
// only, whose names are the output names; stripSetOpBranchNames clears the
// names of the other branches.
func nameTargets(node *pg_query.Node, name targetNamer) {
	pgast.Walk(node, pgast.WalkOptions{}, func(_ pgast.Ctx, n *pg_query.Node) *pg_query.Node {
		ss := n.GetSelectStmt()
		for ss != nil && ss.Op != pg_query.SetOperation_SETOP_NONE {
			ss = ss.Larg
		}
		if ss == nil {
			return n
		}
		for _, t := range ss.TargetList {
			rt := t.GetResTarget()
			if rt == nil || rt.Name != "" || rt.Val == nil || isStarRef(rt.Val) {
				continue
			}
			rt.Name = name(rt.Val)
		}
		return n
	})
}

// isStarRef reports whether val is * or t.*.
func isStarRef(val *pg_query.Node) bool {
	cr := val.GetColumnRef()
	return cr != nil && len(cr.Fields) > 0 && cr.Fields[len(cr.Fields)-1].GetAStar() != nil
}

// stripQualifications removes the schema from every RangeVar, and the table
// prefix from a column in a SELECT whose FROM has one relation. pg_get_viewdef
// omits the schema when it is on the search path and qualifies a column with
// its table, and a written view definition tends to do the opposite, so both
// sides are reduced to the bare form before they are compared.
//
// The prefix is removed only where it does not change which column is read.
// With one relation in FROM, users.id and id are the same column. With two or
// more, u.id and o.id are different columns, so the prefix stays.
// pg_get_viewdef writes the prefix there anyway. Inside a sub-query, a prefix
// that names an outer relation stays too.
//
// The walk reaches every node kind, which is what the older enumeration could
// not do: a reference sitting inside COALESCE, CASE, GREATEST, a subscript, a
// row or array constructor, IS TRUE, COLLATE, an XML or SQL/JSON expression,
// an aggregate ORDER BY or FILTER, an OVER clause, DISTINCT ON, GROUPING SETS
// or a sub-query nested under any of them kept its prefix and re-emitted
// CREATE OR REPLACE VIEW on every plan.
func stripQualifications(node *pg_query.Node) {
	pgast.Walk(node, pgast.WalkOptions{}, func(_ pgast.Ctx, n *pg_query.Node) *pg_query.Node {
		if rv := n.GetRangeVar(); rv != nil {
			rv.Schemaname = ""
			return n
		}
		if ss := n.GetSelectStmt(); ss != nil {
			stripColumnPrefixes(ss)
		}
		return n
	})
}

// stripColumnPrefixes removes the prefix from the columns of one SELECT when
// its FROM has one relation and the prefix names it. It does not go into a
// sub-query or CTE; the walk in stripQualifications calls it for those. The
// branches of a set operation are SelectStmts, not Nodes, so the walk does not
// reach them, and this function handles them itself.
func stripColumnPrefixes(ss *pg_query.SelectStmt) {
	if ss.Op != pg_query.SetOperation_SETOP_NONE {
		stripColumnPrefixes(ss.Larg)
		stripColumnPrefixes(ss.Rarg)
		return
	}
	if len(ss.FromClause) != 1 {
		return
	}
	name := fromItemName(ss.FromClause[0])
	if name == "" {
		return
	}
	root := &pg_query.Node{Node: &pg_query.Node_SelectStmt{SelectStmt: ss}}
	pgast.Walk(root, pgast.WalkOptions{SkipSubqueries: true}, func(_ pgast.Ctx, n *pg_query.Node) *pg_query.Node {
		// "table.column" -> "column". Only when both parts are plain
		// identifiers, so table.* keeps its prefix.
		if cr := n.GetColumnRef(); cr != nil && len(cr.Fields) == 2 &&
			cr.Fields[0].GetString_().GetSval() == name && cr.Fields[1].GetString_() != nil {
			cr.Fields = cr.Fields[1:]
		}
		return n
	})
}

// fromItemName returns the name that a column prefix uses for a FROM item:
// its alias, or the table or function name when it has no alias. It returns
// "" for a join, which has more than one relation.
func fromItemName(item *pg_query.Node) string {
	switch {
	case item.GetRangeVar() != nil:
		rv := item.GetRangeVar()
		if rv.Alias != nil {
			return rv.Alias.Aliasname
		}
		return rv.Relname
	case item.GetRangeTableSample() != nil:
		return fromItemName(item.GetRangeTableSample().Relation)
	case item.GetRangeSubselect() != nil:
		return item.GetRangeSubselect().GetAlias().GetAliasname()
	case item.GetRangeFunction() != nil:
		rf := item.GetRangeFunction()
		if rf.Alias != nil {
			return rf.Alias.Aliasname
		}
		if len(rf.Functions) == 1 {
			if items := rf.Functions[0].GetList().GetItems(); len(items) > 0 {
				if fc := items[0].GetFuncCall(); fc != nil {
					if s := fc.Funcname[len(fc.Funcname)-1].GetString_(); s != nil {
						return s.Sval
					}
				}
			}
		}
	}
	return ""
}

// normalizeFromFunctions removes what pg_get_viewdef adds to a function in
// FROM. It writes LATERAL on a function whose arguments read an earlier FROM
// item, and on one where the keyword was written. On a function the keyword
// changes nothing, since the arguments can read earlier items either way, so
// it is dropped on both sides. A sub-query keeps it: there it decides which
// relation a name resolves to.
//
// A function with one output column and a table alias alone has a column of
// the alias's name, and pg_get_viewdef writes it out (`unnest(x) t` comes back
// as `unnest(x) t(t)`). A column alias holding just the table alias is
// dropped on both sides.
func normalizeFromFunctions(node *pg_query.Node) {
	pgast.Walk(node, pgast.WalkOptions{}, func(_ pgast.Ctx, n *pg_query.Node) *pg_query.Node {
		rf := n.GetRangeFunction()
		if rf == nil {
			return n
		}
		rf.Lateral = false
		if a := rf.Alias; a != nil && len(a.Colnames) == 1 && a.Colnames[0].GetString_().GetSval() == a.Aliasname {
			a.Colnames = nil
		}
		return n
	})
}

// stripSetOpBranchNames removes the target names from every SELECT of a
// UNION / INTERSECT / EXCEPT other than the leftmost one and one with its own
// ORDER BY. The output column
// names come from the leftmost SELECT alone, and pg_get_viewdef writes them
// onto the later SELECTs as well (`SELECT other.qty AS id`), so a name there
// means nothing and is dropped on both sides.
//
// The arms of a set operation are SelectStmts rather than Nodes, so the walk
// visits the outermost SelectStmt of each set operation only, and
// clearSetOpNames goes down its arms. A set operation in a sub-query or CTE
// is a Node of its own and gets the same treatment.
func stripSetOpBranchNames(node *pg_query.Node) {
	pgast.Walk(node, pgast.WalkOptions{}, func(_ pgast.Ctx, n *pg_query.Node) *pg_query.Node {
		if ss := n.GetSelectStmt(); ss != nil && ss.Op != pg_query.SetOperation_SETOP_NONE {
			clearSetOpNames(ss, true)
		}
		return n
	})
}

func clearSetOpNames(ss *pg_query.SelectStmt, leftmost bool) {
	// A branch's own ORDER BY can sort by its output names, so they count
	// there. On a nested set operation those are the names of its leftmost
	// SELECT.
	if ss.Op != pg_query.SetOperation_SETOP_NONE {
		clearSetOpNames(ss.Larg, leftmost || len(ss.SortClause) > 0)
		clearSetOpNames(ss.Rarg, false)
		return
	}
	if leftmost || len(ss.SortClause) > 0 {
		return
	}
	for _, t := range ss.TargetList {
		if rt := t.GetResTarget(); rt != nil {
			rt.Name = ""
		}
	}
}

// ViewDiffResult separates view DROP and CREATE/MODIFY statements.
// Drops should run before table changes, creates after.
type ViewDiffResult struct {
	DropStmts           []string // DROP VIEW / DROP MATERIALIZED VIEW (should run before table changes)
	CreateStmts         []string // ALTER VIEW RENAME, CREATE OR REPLACE VIEW, CREATE MATERIALIZED VIEW, indexes, comments (should run after table changes)
	DisallowedDropStmts []string // DROP VIEW / DROP MATERIALIZED VIEW / DROP INDEX (on matview) suppressed by DropChecker, with "-- skipped: " prefix
	HasConcurrently     bool     // true if any index operation uses CONCURRENTLY
	// DroppedViews names every view and materialized view DropStmts drops,
	// including the ones dropped to be created again. A suppressed drop is
	// left out, since nothing runs. PostgreSQL refuses to drop a relation
	// another object reads, so the caller checks these against the catalog;
	// see checkViewDependents.
	DroppedViews []string
	// LateIndexDrops maps each DROP INDEX in CreateStmts that has to follow
	// the index creations to the materialized view the index sits on.
	LateIndexDrops map[string]string
}

func DiffViews(current, desired *orderedmap.Map[string, *model.View], dc DropChecker) (*ViewDiffResult, error) {
	dc = normalizeDropChecker(dc)
	result := &ViewDiffResult{}

	// Detect renames
	renameStmts, current, renamedFrom, err := detectViewRenames(current, desired)
	if err != nil {
		return nil, err
	}

	// Track views that are recreated (DROP+CREATE) so comments can be re-applied.
	recreated := make(map[string]bool)
	// Track views whose recreation was suppressed by --allow-drop. For these we
	// skip the executable comment diff too, so the output reflects "nothing
	// executable" rather than emitting half of the intended change.
	recreateDenied := make(map[string]bool)
	// A renamed view that ALSO needs DROP+CREATE (e.g. its column list is
	// changing) must not go through the ALTER ... RENAME path: that
	// statement is sequenced with CreateStmts, after DropStmts, so by
	// the time it runs the executable DROP has already failed against
	// the old name. Track these so the rename statement is dropped
	// and the DROP statement uses the old name instead.
	needsRecreateRenamed := map[string]bool{}
	for newKey := range renamedFrom {
		desiredView, dok := desired.GetOk(newKey)
		currentView, cok := current.GetOk(newKey)
		if !dok || !cok {
			continue
		}
		// detectViewRenames rejects a rename that switches between VIEW and
		// MATERIALIZED VIEW, so this cannot be reached. Kept for the day that
		// rename is allowed, when a type switch has to take the recreate path
		// rather than ALTER ... RENAME.
		// if currentView.Materialized != desiredView.Materialized {
		// 	needsRecreateRenamed[newKey] = true
		// 	continue
		// }
		if !equalViewDef(currentView.Definition, desiredView.Definition) {
			if desiredView.Materialized || !canCreateOrReplaceView(currentView.Definition, desiredView.Definition, desiredView.ColumnNames) {
				needsRecreateRenamed[newKey] = true
			}
		}
	}
	for _, stmt := range renameStmts {
		skip := false
		for newKey := range needsRecreateRenamed {
			oldKey := renamedFrom[newKey]
			desiredView, _ := desired.GetOk(newKey)
			needle := oldKey + " RENAME TO " + model.Ident(desiredView.Name) + ";"
			if strings.Contains(stmt, needle) {
				skip = true
				break
			}
		}
		if !skip {
			result.CreateStmts = append(result.CreateStmts, stmt)
		}
	}

	viewAllowed := dc.IsDropAllowed("view")

	// New or modified views (CREATE OR REPLACE / recreate for materialized)
	for k, desiredView := range desired.All() {
		currentView, ok := current.GetOk(k)
		if !ok {
			// New view
			result.CreateStmts = append(result.CreateStmts, desiredView.SQL())
			result.CreateStmts = append(result.CreateStmts, viewTriggerStmts(desiredView)...)
			// Add indexes for new materialized views
			if err := createMatViewIndexes(result, k, desiredView); err != nil {
				return nil, err
			}
		} else if !equalViewDef(currentView.Definition, desiredView.Definition) || currentView.Materialized != desiredView.Materialized {
			// Materialized views always need DROP+CREATE; VIEW<->MATVIEW
			// switches do too. Regular view definition changes prefer
			// CREATE OR REPLACE; but PostgreSQL rejects it when the new
			// query removes, renames, or reorders an existing output
			// column, so detect that case and fall back to DROP+CREATE.
			needsDropCreate := desiredView.Materialized || currentView.Materialized != desiredView.Materialized ||
				!canCreateOrReplaceView(currentView.Definition, desiredView.Definition, desiredView.ColumnNames)
			if needsDropCreate {
				// When the view was also renamed, drop the old name;
				// the database still has it because the ALTER RENAME
				// was suppressed above. Computed before the drop-policy
				// branch so the skipped-DROP comment matches the
				// relation that actually exists.
				dropName := k
				if oldKey, renamed := renamedFrom[k]; renamed {
					dropName = oldKey
				}
				drop := "DROP " + currentView.ObjType() + " " + dropName + ";"
				// Materialized views or type changes (VIEW <-> MATERIALIZED VIEW)
				// require DROP and recreate. Only proceed if drops are allowed;
				// otherwise emit a commented DROP for visibility (no CREATE,
				// since recreation requires the drop).
				if viewAllowed {
					result.DropStmts = append(result.DropStmts, drop)
					result.DroppedViews = append(result.DroppedViews, dropName)
					result.CreateStmts = append(result.CreateStmts, desiredView.SQL())
					// DROP VIEW takes the view's triggers with it, so the
					// recreate has to put them back.
					result.CreateStmts = append(result.CreateStmts, viewTriggerStmts(desiredView)...)
					if err := createMatViewIndexes(result, k, desiredView); err != nil {
						return nil, err
					}
					recreated[k] = true
				} else {
					result.DisallowedDropStmts = append(result.DisallowedDropStmts, "-- skipped: "+drop)
					recreateDenied[k] = true
				}
			} else {
				// Regular view: CREATE OR REPLACE
				result.CreateStmts = append(result.CreateStmts, desiredView.SQL())
			}
		} else {
			// Definition unchanged. What sits beside it is diffed on its own:
			// a materialized view's indexes, a plain view's check option, and
			// the storage parameters of either. A replaced or recreated
			// definition carries all of that on its own statement, which
			// replaces the options as a whole, so only these branches need an
			// ALTER.
			if desiredView.Materialized {
				idxResult, err := diffIndexes(orEmpty(currentView.Indexes), orEmpty(desiredView.Indexes), nil, nil, false, dc)
				if err != nil {
					return nil, err
				}
				result.CreateStmts = append(result.CreateStmts, idxResult.Stmts...)
				result.DisallowedDropStmts = append(result.DisallowedDropStmts, idxResult.DisallowedDropStmts...)
				for _, stmt := range idxResult.LateDrops {
					if result.LateIndexDrops == nil {
						result.LateIndexDrops = map[string]string{}
					}
					result.LateIndexDrops[stmt] = k
				}
				if idxResult.HasConcurrently {
					result.HasConcurrently = true
				}
			} else if currentView.CheckOption != desiredView.CheckOption {
				result.CreateStmts = append(result.CreateStmts, model.SetCheckOptionSQL(k, desiredView.CheckOption))
			}
			result.CreateStmts = append(result.CreateStmts, diffViewStorageParams(k, currentView, desiredView)...)
		}

		// A view that stayed in place, whether its definition was replaced or
		// left alone, kept its triggers, so they are diffed. The branches that
		// created the view already emitted them, and a denied recreate left
		// the view as it was.
		if ok && !recreated[k] && !recreateDenied[k] {
			trgStmts, trgDisallowed, err := diffTriggers(k, currentView.Triggers, desiredView.Triggers, dc)
			if err != nil {
				return nil, err
			}
			result.CreateStmts = append(result.CreateStmts, trgStmts...)
			result.DisallowedDropStmts = append(result.DisallowedDropStmts, trgDisallowed...)
		}
	}

	// Dropped views. When the view-drop policy disallows it, emit a commented DROP.
	for k, v := range current.All() {
		if !desired.Has(k) {
			drop := "DROP " + v.ObjType() + " " + k + ";"
			if viewAllowed {
				result.DropStmts = append(result.DropStmts, drop)
				result.DroppedViews = append(result.DroppedViews, k)
			} else {
				result.DisallowedDropStmts = append(result.DisallowedDropStmts, "-- skipped: "+drop)
			}
		}
	}

	// Comment changes
	for k, desiredView := range desired.All() {
		currentView, ok := current.GetOk(k)

		// If the recreation was blocked by --allow-drop (type change or
		// matview definition change), the object on disk still matches the
		// pre-recreation shape, so skip comment diff to keep the output
		// consistent with "nothing executable was emitted for this view".
		if recreateDenied[k] {
			continue
		}

		var currentComment *string
		if ok && !recreated[k] {
			// Preserve current comment for diffing only if the view was not
			// recreated. Recreated views lose their comment in PostgreSQL,
			// so currentComment stays nil to ensure re-application.
			currentComment = currentView.Comment
		}
		if !equalPtr(currentComment, desiredView.Comment) {
			result.CreateStmts = append(result.CreateStmts, commentOnSQL(desiredView.ObjType()+" "+k, desiredView.Comment))
		}

		var currentColumnComments *orderedmap.Map[string, string]
		if ok && !recreated[k] {
			currentColumnComments = currentView.ColumnComments
		}
		result.CreateStmts = append(result.CreateStmts, viewColumnCommentStmts(k, currentColumnComments, desiredView.ColumnComments)...)
	}

	return result, nil
}

// viewColumnCommentStmts sets each column comment that is new or changed, then
// clears each one desired no longer has. A nil map means no comments.
func viewColumnCommentStmts(fqvn string, current, desired *orderedmap.Map[string, string]) []string {
	var stmts []string
	if desired != nil {
		for col, comment := range desired.All() {
			if current != nil {
				if c, ok := current.GetOk(col); ok && c == comment {
					continue
				}
			}
			stmts = append(stmts, commentOnSQL("COLUMN "+fqvn+"."+model.Ident(col), &comment))
		}
	}
	if current != nil {
		for col := range current.Keys() {
			if desired != nil && desired.Has(col) {
				continue
			}
			stmts = append(stmts, commentOnSQL("COLUMN "+fqvn+"."+model.Ident(col), nil))
		}
	}
	return stmts
}

// viewTriggerStmts renders the CREATE TRIGGER statements for a view that is
// about to be created, each followed by its comment. A materialized view
// cannot carry a trigger, so the map is empty there.
func viewTriggerStmts(v *model.View) []string {
	if v.Triggers == nil {
		return nil
	}
	var stmts []string
	for trg := range v.Triggers.Values() {
		stmts = append(stmts, trg.SQL())
		if s := trg.CommentSQL(); s != "" {
			stmts = append(stmts, s)
		}
	}
	return stmts
}

// createMatViewIndexes adds the CREATE INDEX and comment of every index on a
// materialized view that is created or recreated.
func createMatViewIndexes(result *ViewDiffResult, key string, view *model.View) error {
	if !view.Materialized || view.Indexes == nil {
		return nil
	}
	for idx := range view.Indexes.Values() {
		stmt, err := createIndexSQL(idx.Definition, idx.Concurrently)
		if err != nil {
			return fmt.Errorf("create index %s on %s: %w", model.Ident(idx.Schema, idx.Name), key, err)
		}
		result.CreateStmts = append(result.CreateStmts, stmt)
		if idx.Concurrently {
			result.HasConcurrently = true
		}
		result.CreateStmts = append(result.CreateStmts, indexCommentStmts(nil, idx)...)
	}
	return nil
}
