package diff

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/internal/pgast"
	"github.com/winebarrel/pistachio/model"
	"github.com/winebarrel/pistachio/parser"
	"google.golang.org/protobuf/proto"
)

// TableDiffResult separates FK operations from other statements to allow
// correct ordering: FK drops first, then schema changes, then FK adds last.
type TableDiffResult struct {
	FKDropStmts []string // FK drops (should run first)
	// PersistenceStmts holds the logged <-> unlogged transitions, already in an
	// order PostgreSQL accepts. They are kept out of Stmts because the caller
	// sorts that by object dependency, which is the right order for one
	// direction and the wrong one for the other.
	PersistenceStmts []string
	Stmts            []string // CREATE/ALTER TABLE, columns, constraints, indexes, comments
	FKAddStmts       []string // FK adds and renames (should run last)
	// PolicyStmts holds a new table's policies. They run after every table and
	// view, since a policy can read any of them. An existing table's policies
	// stay in Stmts, next to its RLS change, so a live table is never left
	// without them or without its RLS.
	PolicyStmts []string
	// PartitionedIndexStmts holds the CREATE INDEX and COMMENT ON INDEX for
	// indexes on partitioned tables, deepest level first. They run after the
	// tables and the partitions' own indexes, so each index attaches the
	// partitions' matching indexes instead of creating copies.
	PartitionedIndexStmts []string
	// RetypedColumns lists the columns of existing tables that go out as SET
	// DATA TYPE.
	RetypedColumns []RetypedColumn
	// ExpressionChangedColumns lists the columns, as <table>.<column>, whose
	// generated expression goes out as SET EXPRESSION, which needs
	// PostgreSQL 17.
	ExpressionChangedColumns []string
	DropStmts                []string // DROP TABLE (separate from Stmts for ordering)
	// LateIndexDrops maps each DROP INDEX in Stmts that has to follow the
	// index creations to the table the index sits on. The DROP names the
	// index alone, which the statement order would otherwise put first.
	LateIndexDrops      map[string]string
	DisallowedDropStmts []string // DROP TABLE / DROP COLUMN / DROP CONSTRAINT (incl. FK) / DROP INDEX suppressed by DropChecker, with "-- skipped: " prefix
	HasConcurrently     bool     // true if any index operation uses CONCURRENTLY
	// StandaloneStmts are the statements --bulk-alter must not merge.
	StandaloneStmts map[string]bool
	// HasNotNullViaCheck is true if a column gets NOT NULL through a CHECK.
	HasNotNullViaCheck bool
	// HasNotNullViaNotValid is true if a column gets NOT NULL through a NOT
	// NULL constraint added NOT VALID.
	HasNotNullViaNotValid bool
}

// RetypedColumn is a column that goes out as SET DATA TYPE. Name is
// <table>.<column> as the desired schema names it, and Current as the catalog
// names it, before any rename in the plan.
type RetypedColumn struct {
	Name    string
	Current string
}

// retypedColumns lists the table's columns that go out as SET DATA TYPE.
// currentFQTN is the table's name before any rename. The change reaches the
// table's partitions and INHERITS children, which original holds under their
// names before any rename, so their copies of the column are listed too. A
// partition declares no columns of its own.
func retypedColumns(fqtn, currentFQTN string, current, desired *model.Table, original *orderedmap.Map[string, *model.Table]) []RetypedColumn {
	if desired.IsPartitionChild() {
		return nil
	}
	var cols []RetypedColumn
	for name, desiredCol := range desired.Columns.All() {
		currentName := currentColumnName(current, name, desiredCol)
		if currentCol, ok := current.Columns.GetOk(currentName); ok && columnRetyped(fqtn, currentCol, desiredCol) {
			cols = append(cols, RetypedColumn{
				Name:    fqtn + "." + model.Ident(name),
				Current: currentFQTN + "." + model.Ident(currentName),
			})
			for _, child := range descendants(original, currentFQTN) {
				key := child + "." + model.Ident(currentName)
				cols = append(cols, RetypedColumn{Name: key, Current: key})
			}
		}
	}
	return cols
}

// generatedExprChanged reports whether both sides are the same kind of
// generated column with different expressions. It uses exprChanged (strict
// equalSelectExpr) rather than equalDefault: equalDefault has DEFAULT-specific
// semantics (symmetric top-level cast strip, `'0'::bigint` == `'0'::integer`)
// that would hide a real top-level cast change or a cast-target-type change
// on a GENERATED expression. equalSelectExpr keeps the asymmetric strip from
// #201 / #203 but no DEFAULT-style softening.
func generatedExprChanged(current, desired *model.Column) bool {
	return current.Generated.IsGeneratedColumn() && current.Generated == desired.Generated &&
		exprChanged(current.Default, desired.Default)
}

// expressionChangedColumns lists the table's columns, as <table>.<column> in
// the desired schema, whose generated expression goes out as SET EXPRESSION.
// It reads the current columns after the renames, as diffColumns does, so a
// rename alone is not a change. A partition declares no columns of its own.
//
// PostgreSQL refuses SET EXPRESSION on a virtual column of a table that has
// a CHECK constraint, whichever columns the CHECK reads, so that is an error.
func expressionChangedColumns(fqtn string, current, desired *model.Table) ([]string, error) {
	if desired.IsPartitionChild() {
		return nil, nil
	}
	_, currentCols, err := detectColumnRenames(fqtn, current.Columns, desired.Columns)
	if err != nil {
		// diffColumns reports it.
		return nil, nil
	}
	if columnRenames := collectColumnRenames(desired.Columns); len(columnRenames) > 0 {
		currentCols = rewriteColumnRefsInGenerated(currentCols, columnRenames)
	}
	hasCheck := false
	for con := range current.Constraints.Values() {
		if con.Type.IsCheckConstraint() {
			hasCheck = true
			break
		}
	}
	var cols []string
	for name, desiredCol := range desired.Columns.All() {
		if currentCol, ok := currentCols.GetOk(name); ok && generatedExprChanged(currentCol, desiredCol) {
			col := fqtn + "." + model.Ident(name)
			if desiredCol.Generated == 'v' && hasCheck {
				return nil, fmt.Errorf("column %s: PostgreSQL cannot change the expression of a virtual generated column on a table with a CHECK constraint", col)
			}
			cols = append(cols, col)
		}
	}
	return cols, nil
}

// tableRetyped reports whether a column of the table goes out as SET DATA
// TYPE.
func tableRetyped(fqtn string, current, desired *model.Table) bool {
	for name, desiredCol := range desired.Columns.All() {
		currentName := currentColumnName(current, name, desiredCol)
		if currentCol, ok := current.Columns.GetOk(currentName); ok && columnRetyped(fqtn, currentCol, desiredCol) {
			return true
		}
	}
	return false
}

// currentColumnName returns the name the desired column has on the current
// table: the rename source when the current table has it, otherwise name.
func currentColumnName(current *model.Table, name string, desiredCol *model.Column) string {
	if desiredCol.RenameFrom != nil && current.Columns.Has(*desiredCol.RenameFrom) {
		return *desiredCol.RenameFrom
	}
	return name
}

// descendants lists the partitions and INHERITS children of the table, at
// every level below it.
func descendants(tables *orderedmap.Map[string, *model.Table], fqtn string) []string {
	var keys []string
	for k, t := range tables.All() {
		if t.PartitionOf != nil && *t.PartitionOf == fqtn {
			keys = append(keys, k)
			keys = append(keys, descendants(tables, k)...)
		}
	}
	return keys
}

// partitionedIndexStmts is one partitioned table's share of
// PartitionedIndexStmts and its partition depth.
type partitionedIndexStmts struct {
	depth int
	stmts []string
}

// indexColumns returns the columns a table's indexes are compared against. A
// partition child declares none, so they come from the nearest desired
// ancestor that does. When a filter leaves that ancestor out, its columns do
// not change in this plan, and the ones the catalog reads onto the child
// serve.
func indexColumns(tables *orderedmap.Map[string, *model.Table], desired, current *model.Table) *orderedmap.Map[string, *model.Column] {
	t := desired
	for t.IsPartitionChild() {
		parent, ok := tables.GetOk(*t.PartitionOf)
		if !ok {
			return current.Columns
		}
		t = parent
	}
	return t.Columns
}

// partitionDepth counts the partitioned tables above t. A parent outside
// tables, as a filter leaves it, counts as one level and ends the count.
func partitionDepth(tables *orderedmap.Map[string, *model.Table], t *model.Table) int {
	depth := 0
	for t.PartitionOf != nil {
		depth++
		parent, ok := tables.GetOk(*t.PartitionOf)
		if !ok {
			break
		}
		t = parent
	}
	return depth
}

// flattenPartitionedIndexStmts orders the groups deepest level first, so a
// level's index exists before the level above attaches it.
func flattenPartitionedIndexStmts(groups []partitionedIndexStmts) []string {
	slices.SortStableFunc(groups, func(a, b partitionedIndexStmts) int {
		return cmp.Compare(b.depth, a.depth)
	})
	var stmts []string
	for _, g := range groups {
		stmts = append(stmts, g.stmts...)
	}
	return stmts
}

func DiffTables(current, desired *orderedmap.Map[string, *model.Table], dc DropChecker) (*TableDiffResult, error) {
	dc = normalizeDropChecker(dc)
	result := &TableDiffResult{}

	// Detect renames
	original := current
	renameStmts, current, err := detectTableRenames(current, desired)
	if err != nil {
		return nil, err
	}
	result.Stmts = append(result.Stmts, renameStmts...)

	var partitionedIdx []partitionedIndexStmts

	// New tables
	for k, v := range desired.All() {
		if !current.Has(k) {
			result.Stmts = append(result.Stmts, v.SQL())
			stmts, idxStmts, fkStmts, extraHasConcurrently, err := newTableExtras(v, parentIndexCopies(current, desired, v))
			if err != nil {
				return nil, err
			}
			result.Stmts = append(result.Stmts, stmts...)
			if len(idxStmts) > 0 {
				partitionedIdx = append(partitionedIdx, partitionedIndexStmts{partitionDepth(desired, v), idxStmts})
			}
			result.FKAddStmts = append(result.FKAddStmts, fkStmts...)
			result.PolicyStmts = append(result.PolicyStmts, v.PolicySQL()...)
			result.PolicyStmts = append(result.PolicyStmts, v.PolicyCommentSQL()...)
			if extraHasConcurrently {
				result.HasConcurrently = true
			}
		}
	}

	// Modified tables. The persistence changes are collected rather than
	// emitted in place, since the order they run in is set by the foreign keys
	// between them and no single table can decide it alone.
	var persistence []*persistenceChange
	for k, desiredTable := range desired.All() {
		if currentTable, ok := current.GetOk(k); ok {
			if pc := diffPersistence(desiredTable.FQTN(), currentTable, desiredTable); pc != nil {
				persistence = append(persistence, pc)
			}
			currentKey := k
			if desiredTable.RenameFrom != nil && original.Has(*desiredTable.RenameFrom) {
				currentKey = *desiredTable.RenameFrom
			}
			result.RetypedColumns = append(result.RetypedColumns, retypedColumns(k, currentKey, currentTable, desiredTable, original)...)
			exprCols, err := expressionChangedColumns(k, currentTable, desiredTable)
			if err != nil {
				return nil, err
			}
			result.ExpressionChangedColumns = append(result.ExpressionChangedColumns, exprCols...)
			// The table's name in the database: a rename has already given
			// currentTable the desired one.
			dbName := currentTable.Name
			if t, ok := original.GetOk(currentKey); ok {
				dbName = t.Name
			}
			tableResult, err := diffTable(currentTable, desiredTable, dbName, indexColumns(desired, desiredTable, currentTable), dc)
			if err != nil {
				return nil, err
			}
			// FK drops run before the rename, so they use the old table name.
			if currentKey != k {
				for i, s := range tableResult.FKDropStmts {
					if rest, ok := strings.CutPrefix(s, "ALTER TABLE "+k+" "); ok {
						tableResult.FKDropStmts[i] = "ALTER TABLE " + currentKey + " " + rest
					}
				}
			}
			result.FKDropStmts = append(result.FKDropStmts, tableResult.FKDropStmts...)
			result.Stmts = append(result.Stmts, tableResult.Stmts...)
			if len(tableResult.PartitionedIndexStmts) > 0 {
				partitionedIdx = append(partitionedIdx, partitionedIndexStmts{partitionDepth(desired, desiredTable), tableResult.PartitionedIndexStmts})
			}
			result.FKAddStmts = append(result.FKAddStmts, tableResult.FKAddStmts...)
			result.DisallowedDropStmts = append(result.DisallowedDropStmts, tableResult.DisallowedDropStmts...)
			if tableResult.HasConcurrently {
				result.HasConcurrently = true
			}
			for _, stmt := range tableResult.LateIndexDrops {
				if result.LateIndexDrops == nil {
					result.LateIndexDrops = map[string]string{}
				}
				result.LateIndexDrops[stmt] = k
			}
			if len(tableResult.ViaCheckSetNotNull) > 0 {
				result.HasNotNullViaCheck = true
			}
			if tableResult.ViaNotValidAdded {
				result.HasNotNullViaNotValid = true
			}
			for _, s := range slices.Concat(tableResult.ViaCheckSetNotNull, tableResult.BackfillDropDefault) {
				if result.StandaloneStmts == nil {
					result.StandaloneStmts = map[string]bool{}
				}
				result.StandaloneStmts[s] = true
			}
		}
	}
	result.PersistenceStmts = orderPersistenceChanges(persistence)
	result.PartitionedIndexStmts = flattenPartitionedIndexStmts(partitionedIdx)

	// Dropped tables: drop FKs on dropped tables first to avoid dependency errors.
	// When the table-drop policy disallows it, emit the same DROPs as comments
	// (with "-- skipped: " prefix) into DisallowedDropStmts for visibility.
	// A partition's copy of its parent's key takes no statement: PostgreSQL
	// rejects dropping it on its own, and it goes with the partition anyway.
	tableAllowed := dc.IsDropAllowed("table")
	for k, tbl := range current.All() {
		if desired.Has(k) {
			continue
		}
		for name, fk := range tbl.ForeignKeys.All() {
			if fk.Inherited {
				continue
			}
			drop := "ALTER TABLE " + k + " DROP CONSTRAINT " + model.Ident(name) + ";"
			if tableAllowed {
				result.FKDropStmts = append(result.FKDropStmts, drop)
			} else {
				result.DisallowedDropStmts = append(result.DisallowedDropStmts, "-- skipped: "+drop)
			}
		}
		drop := "DROP TABLE " + k + ";"
		if tableAllowed {
			result.DropStmts = append(result.DropStmts, drop)
		} else {
			result.DisallowedDropStmts = append(result.DisallowedDropStmts, "-- skipped: "+drop)
		}
	}

	return result, nil
}

// parentIndexCopies returns the indexes of the new table t that PostgreSQL
// creates with t. CREATE TABLE ... PARTITION OF copies every index the parent
// has, so a CREATE INDEX for the copy fails with "already exists". An index of
// t is a copy when it has the name PostgreSQL gives the copy and the parent
// has the same index before the plan runs: the parent exists and the index is
// unchanged or only renamed, or the parent is new and gets the index as a copy
// itself.
//
// An index the parent gains in this plan is not copied. The partition's index
// is created first and the parent's index attaches it; see
// PartitionedIndexStmts. A parent a filter leaves out is not seen, so the
// partition's indexes are created as written.
func parentIndexCopies(current, desired *orderedmap.Map[string, *model.Table], t *model.Table) map[string]bool {
	// An INHERITS child gets no copy.
	if !t.IsPartitionChild() {
		return nil
	}
	parent, ok := desired.GetOk(*t.PartitionOf)
	if !ok {
		return nil
	}
	currentParent, parentExists := current.GetOk(*t.PartitionOf)
	var currentIndexes *orderedmap.Map[string, *model.Index]
	var parentCopies map[string]bool
	if parentExists {
		// A renamed index is still there when the partition is created. A
		// rename that cannot be planned fails the parent's own diff.
		var err error
		if _, currentIndexes, err = detectIndexRenames(currentParent.Indexes, parent.Indexes); err != nil {
			return nil
		}
	} else {
		parentCopies = parentIndexCopies(current, desired, parent)
	}
	columns := indexColumns(desired, t, t)

	copies := map[string]bool{}
	for idx := range t.Indexes.Values() {
		for parentName, parentIdx := range parent.Indexes.All() {
			if parentExists {
				currentIdx, ok := currentIndexes.GetOk(parentName)
				if !ok || !equalIndexDef(currentIdx.Definition, parentIdx.Definition, columns) {
					continue
				}
			} else if !parentCopies[parentName] {
				continue
			}
			if isPartitionIndexCopy(idx, parentIdx, columns) {
				copies[idx.Name] = true
				break
			}
		}
	}
	return copies
}

// IsPartitionIndexCopy reports whether idx, an index of a partition, is the
// copy PostgreSQL makes of parentIdx, an index of its parent: it carries the
// name PostgreSQL gives the copy, and it indexes what parentIdx does, the
// storage parameters included. The two are compared with the index name and
// the table of idx replaced by those of parentIdx.
func IsPartitionIndexCopy(idx, parentIdx *model.Index) bool {
	return isPartitionIndexCopy(idx, parentIdx, nil)
}

// isPartitionIndexCopy is IsPartitionIndexCopy with the columns the definition
// of idx is compared against; see equalIndexDef.
func isPartitionIndexCopy(idx, parentIdx *model.Index, columns *orderedmap.Map[string, *model.Column]) bool {
	result, is, err := parseIndexDef(idx.Definition)
	if err != nil || idx.Name != parser.AutoNameIndex(is) {
		return false
	}
	_, parentIS, err := parseIndexDef(parentIdx.Definition)
	if err != nil {
		return false
	}
	is.Idxname = parentIS.Idxname
	is.Relation = parentIS.Relation
	def, err := pg_query.Deparse(result)
	return err == nil && equalIndexDef(parentIdx.Definition, def, columns)
}

// newTableExtras returns non-FK extras and FK statements separately. For a
// partitioned table, the indexes and their comments go in idxStmts instead.
// The indexes in copies are left out, since PostgreSQL creates them with the
// table; their comments are not.
func newTableExtras(t *model.Table, copies map[string]bool) (stmts, idxStmts, fkStmts []string, hasConcurrently bool, err error) {
	stmts = append(stmts, t.NotValidConSQL()...)
	stmts = append(stmts, t.FoldedKeySQL()...)
	stmts = append(stmts, t.StorageSQL()...)
	for idx := range t.Indexes.Values() {
		if copies[idx.Name] {
			continue
		}
		if err := checkPartitionedConcurrently(idx, t.Partitioned); err != nil {
			return nil, nil, nil, false, err
		}
		stmt, err := createIndexSQL(idx.Definition, idx.Concurrently)
		if err != nil {
			return nil, nil, nil, false, err
		}
		if t.Partitioned {
			idxStmts = append(idxStmts, stmt)
		} else {
			stmts = append(stmts, stmt)
		}
		if idx.Concurrently {
			hasConcurrently = true
		}
	}
	// The index comments go before the USING INDEX constraints, since ADD
	// CONSTRAINT renames the index it takes over.
	if t.Partitioned {
		idxStmts = append(idxStmts, t.IndexCommentSQL()...)
	} else {
		stmts = append(stmts, t.IndexCommentSQL()...)
	}
	stmts = append(stmts, t.UsingIndexConSQL()...)
	for fk := range t.ForeignKeys.Values() {
		fkStmts = append(fkStmts, fk.SQL(t.Partitioned))
	}
	fkStmts = append(fkStmts, t.FkCommentSQL()...)
	stmts = append(stmts, t.RLSSQL()...)
	stmts = append(stmts, t.TrigSQL()...)
	stmts = append(stmts, t.RelationCommentSQL()...)
	stmts = append(stmts, t.ConstraintCommentSQL()...)
	stmts = append(stmts, t.TrigCommentSQL()...)
	return stmts, idxStmts, fkStmts, hasConcurrently, nil
}

type tableDiffResult struct {
	FKDropStmts           []string
	Stmts                 []string
	PartitionedIndexStmts []string
	FKAddStmts            []string
	DisallowedDropStmts   []string
	HasConcurrently       bool
	LateIndexDrops        []string
	ViaCheckSetNotNull    []string
	// ViaNotValidAdded is true if -- pista:not-null-via-not-valid adds a
	// NOT NULL constraint.
	ViaNotValidAdded bool
	// BackfillDropDefault lists the DROP DEFAULT statements of
	// -- pista:backfill, which --bulk-alter must not merge.
	BackfillDropDefault []string
}

// diffTable diffs one table. columns are the ones its indexes are compared
// against; see indexColumns.
//
// dbName is the table's name in the database, before any rename this plan
// makes. PostgreSQL named a NOT NULL constraint from it, and a table rename
// leaves the constraint's name alone.
func diffTable(current, desired *model.Table, dbName string, columns *orderedmap.Map[string, *model.Column], dc DropChecker) (*tableDiffResult, error) {
	dc = normalizeDropChecker(dc)
	result := &tableDiffResult{}
	fqtn := desired.FQTN()

	// Partition children inherit columns and constraints from the parent,
	// so skip diffing them to avoid false DROP statements. RLS flags,
	// policies and comments are owned per-relation (children do not
	// auto-inherit them), so they're still diffed here, mirroring how
	// indexes and FKs work.
	if desired.IsPartitionChild() {
		idxResult, err := diffIndexes(current.Indexes, desired.Indexes, columns, usingIndexNames(current.Constraints, desired.Constraints), desired.Partitioned, dc)
		if err != nil {
			return nil, err
		}
		result.Stmts = append(result.Stmts, idxResult.Stmts...)
		result.PartitionedIndexStmts = append(result.PartitionedIndexStmts, idxResult.PartitionedStmts...)
		result.DisallowedDropStmts = append(result.DisallowedDropStmts, idxResult.DisallowedDropStmts...)
		result.LateIndexDrops = append(result.LateIndexDrops, idxResult.LateDrops...)
		if idxResult.HasConcurrently {
			result.HasConcurrently = true
		}
		fkDrops, fkAdds, fkDisallowed, err := diffForeignKeys(fqtn, desired.Schema, desired.Partitioned, current.ForeignKeys, desired.ForeignKeys, dc)
		if err != nil {
			return nil, err
		}
		result.FKDropStmts = append(result.FKDropStmts, fkDrops...)
		result.FKAddStmts = append(result.FKAddStmts, fkAdds...)
		result.DisallowedDropStmts = append(result.DisallowedDropStmts, fkDisallowed...)

		result.Stmts = append(result.Stmts, diffRLS(fqtn, current, desired)...)
		polStmts, polDisallowed, err := diffPolicies(fqtn, current.Policies, desired.Policies, dc)
		if err != nil {
			return nil, err
		}
		result.Stmts = append(result.Stmts, polStmts...)
		result.DisallowedDropStmts = append(result.DisallowedDropStmts, polDisallowed...)

		trgStmts, trgDisallowed, err := diffTriggers(fqtn, current.Triggers, desired.Triggers, dc)
		if err != nil {
			return nil, err
		}
		result.Stmts = append(result.Stmts, trgStmts...)
		result.DisallowedDropStmts = append(result.DisallowedDropStmts, trgDisallowed...)

		result.Stmts = append(result.Stmts, diffComments(current, withInheritedColumns(current, desired))...)
		result.Stmts = append(result.Stmts, diffStorageParams(fqtn, current, desired)...)

		return result, nil
	}

	colStmts, notNullDrops, colDropStmts, colDisallowed, err := diffColumns(fqtn, current.Columns, desired.Columns, dc)
	if err != nil {
		return nil, err
	}
	for _, col := range desired.Columns.All() {
		if col.Backfill == nil {
			continue
		}
		if s := backfillDropDefaultSQL(fqtn, col); slices.Contains(colStmts, s) {
			result.BackfillDropDefault = append(result.BackfillDropDefault, s)
		}
	}

	// The CHECK constraints that -- pista:not-null-via-check adds belong to
	// the directive, so the constraint diff does not see them.
	viaCheckStmts, viaCheckSetNotNull, viaCheckNames := notNullViaCheckSQL(fqtn, current, desired)
	if len(viaCheckNames) > 0 {
		clone := *current
		clone.Constraints = current.Constraints.Filter(func(name string, _ *model.Constraint) bool {
			return !viaCheckNames[name]
		})
		current = &clone
	}
	result.ViaCheckSetNotNull = viaCheckSetNotNull
	viaNotValidStmts, viaNotValidAdded := notNullValiditySQL(fqtn, dbName, current, desired)
	result.ViaNotValidAdded = viaNotValidAdded

	// Rewrite column references in dependent objects so that subsequent diffs
	// don't see the renamed column as a definition change. PostgreSQL applies
	// RENAME COLUMN transparently to the indexes, constraints, FKs, triggers
	// and policies on the same table. Also rekey current.Columns so
	// diffComments looks up the right entry by the new column name.
	if columnRenames := collectColumnRenames(desired.Columns); len(columnRenames) > 0 {
		clone := *current
		clone.Indexes = rewriteColumnRefsInIndexes(current.Indexes, columnRenames)
		clone.Constraints = rewriteColumnRefsInConstraints(current.Constraints, columnRenames)
		clone.ForeignKeys = rewriteColumnRefsInForeignKeys(current.ForeignKeys, columnRenames)
		clone.Triggers = rewriteColumnRefsInTriggers(current.Triggers, columnRenames)
		clone.Policies = rewriteColumnRefsInPolicies(current.Policies, columnRenames)
		clone.Columns = renameColumnKeys(current.Columns, columnRenames)
		current = &clone
	}

	conDrops, checkDrops, conStmts, conCommentStmts, conDisallowed, usingIndexStmts, err := diffConstraints(fqtn, current.Constraints, desired.Constraints, dc)
	if err != nil {
		return nil, err
	}
	// The constraint drops go before the column statements: a type change
	// rebuilds the CHECK constraints on the column, and fails on one the new
	// type rejects. Without a type change, a CHECK the plan removes stays
	// until the column statements have run, so that SET NOT NULL can take a
	// validated CHECK (col IS NOT NULL) as proof and skip the scan. A NOT
	// NULL constraint added NOT VALID takes no such proof, so it goes after
	// the CHECK drops, which may free the name it takes.
	if tableRetyped(fqtn, current, desired) {
		result.Stmts = append(result.Stmts, conDrops...)
		result.Stmts = append(result.Stmts, checkDrops...)
		result.Stmts = append(result.Stmts, colStmts...)
		result.Stmts = append(result.Stmts, viaCheckStmts...)
		result.Stmts = append(result.Stmts, viaNotValidStmts...)
	} else {
		result.Stmts = append(result.Stmts, conDrops...)
		result.Stmts = append(result.Stmts, colStmts...)
		result.Stmts = append(result.Stmts, viaCheckStmts...)
		result.Stmts = append(result.Stmts, checkDrops...)
		result.Stmts = append(result.Stmts, viaNotValidStmts...)
	}
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, colDisallowed...)
	result.Stmts = append(result.Stmts, conStmts...)
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, conDisallowed...)

	// DROP NOT NULL follows the constraint statements: PostgreSQL refuses it
	// while a primary key holds the column, so the key's DROP CONSTRAINT has to
	// run first. It stays ahead of the index statements, which keeps the ALTER
	// TABLE run that --bulk-alter merges in one piece.
	result.Stmts = append(result.Stmts, notNullDrops...)

	idxResult, err := diffIndexes(current.Indexes, desired.Indexes, columns, usingIndexNames(current.Constraints, desired.Constraints), desired.Partitioned, dc)
	if err != nil {
		return nil, err
	}
	result.Stmts = append(result.Stmts, idxResult.Stmts...)
	result.Stmts = append(result.Stmts, usingIndexStmts...)
	result.PartitionedIndexStmts = append(result.PartitionedIndexStmts, idxResult.PartitionedStmts...)
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, idxResult.DisallowedDropStmts...)
	result.LateIndexDrops = append(result.LateIndexDrops, idxResult.LateDrops...)
	if idxResult.HasConcurrently {
		result.HasConcurrently = true
	}

	fkDrops, fkAdds, fkDisallowed, err := diffForeignKeys(fqtn, desired.Schema, desired.Partitioned, current.ForeignKeys, desired.ForeignKeys, dc)
	if err != nil {
		return nil, err
	}
	result.FKDropStmts = append(result.FKDropStmts, fkDrops...)
	result.FKAddStmts = append(result.FKAddStmts, fkAdds...)
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, fkDisallowed...)

	// RLS toggles run before CREATE POLICY so a newly enabled table has its
	// flag set when policies attach. Disabling RLS likewise comes before any
	// policy DROP that the user may have stacked alongside.
	result.Stmts = append(result.Stmts, diffRLS(fqtn, current, desired)...)

	polStmts, polDisallowed, err := diffPolicies(fqtn, current.Policies, desired.Policies, dc)
	if err != nil {
		return nil, err
	}
	result.Stmts = append(result.Stmts, polStmts...)
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, polDisallowed...)

	trgStmts, trgDisallowed, err := diffTriggers(fqtn, current.Triggers, desired.Triggers, dc)
	if err != nil {
		return nil, err
	}
	result.Stmts = append(result.Stmts, trgStmts...)
	result.DisallowedDropStmts = append(result.DisallowedDropStmts, trgDisallowed...)

	result.Stmts = append(result.Stmts, diffComments(current, desired)...)
	result.Stmts = append(result.Stmts, conCommentStmts...)

	// Column drops go last so dependent objects (UNIQUE/CHECK constraints,
	// indexes, policies) are dropped first. PostgreSQL silently cascades
	// single-column UNIQUE/CHECK constraints and dependent indexes when a
	// column is dropped, which would make a later explicit DROP
	// CONSTRAINT/INDEX fail with "does not exist". Policies referencing a
	// dropped column block the DROP COLUMN entirely.
	result.Stmts = append(result.Stmts, colDropStmts...)

	// Storage parameters go last. Nothing in SET / RESET depends on the
	// column statements, and sitting among them would split a --bulk-alter
	// group, which merges only consecutive statements. They also have to stay
	// after ADD COLUMN: a toast. parameter needs the TOAST relation that a
	// first toastable column creates, and PostgreSQL discards it otherwise.
	result.Stmts = append(result.Stmts, diffStorageParams(fqtn, current, desired)...)

	return result, nil
}

// diffColumns returns (stmts, notNullDrops, dropStmts, disallowed, err). Adds,
// alters, and renames go into stmts. A DROP NOT NULL goes into notNullDrops so
// the caller can run it after the constraint statements, since PostgreSQL
// refuses it while a primary key holds the column. Pure drops (columns absent
// from desired) go into dropStmts so the caller can sequence them after
// constraint/index/policy drops on the same table; PostgreSQL auto-cascades
// single-column UNIQUE/CHECK constraints and dependent indexes during DROP
// COLUMN, which makes a later explicit DROP CONSTRAINT/INDEX fail with "does
// not exist".
// Within dropStmts, generated columns are emitted before their potential
// source columns so a paired drop (e.g. dropping both `body` and a stored
// `word_count GENERATED ALWAYS AS (length(body))`) succeeds without CASCADE.
func diffColumns(fqtn string, current, desired *orderedmap.Map[string, *model.Column], dc DropChecker) (stmts []string, notNullDrops []string, dropStmts []string, disallowed []string, err error) {
	dc = normalizeDropChecker(dc)

	// Detect renames
	renameStmts, current, err := detectColumnRenames(fqtn, current, desired)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	stmts = append(stmts, renameStmts...)

	// A generated expression on the same table names the renamed column, and
	// PostgreSQL carries it through RENAME COLUMN. Rewrite it on the current
	// side so the comparison below does not read the rename as an expression
	// change.
	if columnRenames := collectColumnRenames(desired); len(columnRenames) > 0 {
		current = rewriteColumnRefsInGenerated(current, columnRenames)
	}

	// Add new columns. Generated columns go last, because ADD COLUMN fails when
	// the expression reads a column that is not there yet. CREATE TABLE accepts
	// the columns in any order, so the desired schema can have either.
	for _, generated := range []bool{false, true} {
		for name, col := range desired.All() {
			if current.Has(name) || col.Generated.IsGeneratedColumn() != generated {
				continue
			}
			if col.Backfill != nil {
				filled := *col
				filled.Default = col.Backfill
				stmts = append(stmts, addColumnSQL(fqtn, &filled), backfillDropDefaultSQL(fqtn, col))
			} else {
				stmts = append(stmts, addColumnSQL(fqtn, col))
			}
			stmts = append(stmts, columnStorageSQL(fqtn, nil, col, false)...)
		}
	}

	// Alter existing columns
	var seqStmts []string
	for name, desiredCol := range desired.All() {
		if currentCol, ok := current.GetOk(name); ok {
			// A change between STORED and VIRTUAL is a toggle as well:
			// PostgreSQL cannot do it in place either.
			if currentCol.Generated != desiredCol.Generated {
				return nil, nil, nil, nil, fmt.Errorf("column %s.%s: cannot toggle GENERATED; DROP COLUMN + ADD COLUMN is required",
					fqtn, model.Ident(name))
			}
			stmts = append(stmts, alterColumnSQL(fqtn, currentCol, desiredCol)...)
			if s := dropNotNullSQL(fqtn, currentCol, desiredCol); s != "" {
				notNullDrops = append(notNullDrops, s)
			}
			if seqSQL := alterSerialSequenceSQL(fqtn, currentCol, desiredCol); seqSQL != "" {
				seqStmts = append(seqStmts, seqSQL)
			}
		}
	}

	// The sequence statements go after every ALTER TABLE rather than next to
	// the column they belong to. --bulk-alter merges a run of consecutive
	// ALTER TABLE statements on one table, and one of these in the middle
	// would break the run in two. The sort puts them ahead of the ALTER TABLE
	// again, since the table's default draws from the sequence.
	stmts = append(stmts, seqStmts...)

	// Drop removed columns. When the column-drop policy disallows it, emit
	// the same DROP as a comment for visibility. Two passes: generated
	// columns first so dropping them doesn't fail when their source column
	// is also being dropped in the same batch.
	colAllowed := dc.IsDropAllowed("column")
	for _, pass := range []bool{true, false} {
		for name, col := range current.All() {
			if desired.Has(name) {
				continue
			}
			if col.Generated.IsGeneratedColumn() != pass {
				continue
			}
			drop := "ALTER TABLE " + fqtn + " DROP COLUMN " + model.Ident(name) + ";"
			if colAllowed {
				dropStmts = append(dropStmts, drop)
			} else {
				disallowed = append(disallowed, "-- skipped: "+drop)
			}
		}
	}

	return stmts, notNullDrops, dropStmts, disallowed, nil
}

// backfillDropDefaultSQL drops the default that ADD COLUMN takes from
// -- pista:backfill. The rows that exist keep the value. --bulk-alter must
// not merge it with the ADD COLUMN: PostgreSQL runs DROP DEFAULT first and
// does not find the column.
func backfillDropDefaultSQL(fqtn string, col *model.Column) string {
	return "ALTER TABLE " + fqtn + " ALTER COLUMN " + model.Ident(col.Name) + " DROP DEFAULT;"
}

func addColumnSQL(fqtn string, col *model.Column) string {
	sql := "ALTER TABLE " + fqtn + " ADD COLUMN " + model.Ident(col.Name) + " " + col.TypeName

	if col.Collation != nil {
		sql += " COLLATE " + *col.Collation
	}

	if col.Identity.IsGeneratedAlways() {
		sql += " GENERATED ALWAYS AS IDENTITY" + col.IdentitySeq.OptionsSQL(col.TypeName)
	} else if col.Identity.IsGeneratedByDefault() {
		sql += " GENERATED BY DEFAULT AS IDENTITY" + col.IdentitySeq.OptionsSQL(col.TypeName)
	} else if col.Generated.IsGeneratedColumn() {
		if col.Default != nil {
			sql += " GENERATED ALWAYS AS (" + *col.Default + ")" + col.Generated.KindSQL()
		}
	} else if col.Default != nil {
		sql += " DEFAULT " + *col.Default
	}

	// notNullValiditySQL adds a NOT VALID NOT NULL after the column.
	if col.NotNull && !col.NotNullNotValid && !col.Identity.IsIdentityColumn() {
		if col.NotNullName != nil {
			sql += " CONSTRAINT " + model.Ident(*col.NotNullName)
		}
		sql += " NOT NULL"
	}

	return sql + ";"
}

// columnRetyped reports whether the column's type or collation changes, which
// goes out as SET DATA TYPE.
func columnRetyped(fqtn string, current, desired *model.Column) bool {
	return !equalTypeName(current.TypeName, desired.TypeName, schemaOf(fqtn)) || !equalCollation(current.Collation, desired.Collation)
}

func alterColumnSQL(fqtn string, current, desired *model.Column) []string {
	var stmts []string
	colIdent := model.Ident(desired.Name)

	// Type or collation change. Collation is altered via SET DATA TYPE
	// because PostgreSQL has no separate "set collation" syntax; re-issuing
	// SET DATA TYPE without COLLATE reverts to the type's default collation.
	retyped := columnRetyped(fqtn, current, desired)
	// The USING expression of -- pista:retype-using is not applied to the
	// default, which can fail to convert, so the default is dropped before
	// the type change and the default section below sets it again. A serial
	// column's nextval() converts to any integer type, and a generated
	// column has no default to drop.
	defaultDropped := false
	if retyped {
		if desired.RetypeUsing != nil && current.Default != nil &&
			current.SerialSequence == nil && !current.Generated.IsGeneratedColumn() {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" DROP DEFAULT;")
			defaultDropped = true
		}
		sql := "ALTER TABLE " + fqtn + " ALTER COLUMN " + colIdent + " SET DATA TYPE " + alterTypeName(desired.TypeName)
		if desired.Collation != nil {
			sql += " COLLATE " + *desired.Collation
		}
		if desired.RetypeUsing != nil {
			sql += " USING " + *desired.RetypeUsing
		}
		stmts = append(stmts, sql+";")
	}

	// A generated expression changes after the type, so the new values are
	// computed into the new type, and before SET NOT NULL, which checks them.
	// PostgreSQL 17 changes it in place. The caller refuses an older server,
	// which has no way but DROP COLUMN + ADD COLUMN.
	if generatedExprChanged(current, desired) {
		stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" SET EXPRESSION AS ("+*desired.Default+");")
	}

	curIsIdent := current.Identity.IsIdentityColumn()
	desIsIdent := desired.Identity.IsIdentityColumn()

	// Identity transitions. Handle before default/NOT NULL diff because adding
	// IDENTITY requires the column to have no default and NOT NULL set.
	switch {
	case !curIsIdent && desIsIdent:
		// none -> identity: clear default and ensure NOT NULL, then ADD IDENTITY.
		// A serial column's nextval() default blocks ADD IDENTITY. The catalog
		// reads it into Default, but a column built from a schema file carries
		// none, so detect those by TypeName as well.
		if current.Default != nil || model.IsSerialType(current.TypeName) {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" DROP DEFAULT;")
		}
		if !current.NotNull {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" SET NOT NULL;")
		}
		stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" ADD GENERATED "+identityKind(desired.Identity)+" AS IDENTITY"+desired.IdentitySeq.OptionsSQL(desired.TypeName)+";")
	case curIsIdent && !desIsIdent:
		// identity -> none: DROP IDENTITY. The column stays NOT NULL afterwards;
		// dropNotNullSQL emits DROP NOT NULL if desired is nullable.
		stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" DROP IDENTITY IF EXISTS;")
	case curIsIdent && desIsIdent:
		// always <-> by default, and the sequence options behind the column.
		// One statement takes both, and PostgreSQL checks the result as a
		// whole, so the clauses need no particular order.
		var clauses []string
		if current.Identity != desired.Identity {
			clauses = append(clauses, "SET GENERATED "+identityKind(desired.Identity))
		}
		// A SET DATA TYPE above already moved the bounds that sat at the old
		// type's default, so the current side is read as it is after it.
		currentSeq := current.IdentitySeq
		if retyped {
			currentSeq = currentSeq.RetypedTo(current.TypeName, desired.TypeName)
		}
		clauses = append(clauses, identitySeqClauses(currentSeq, desired.IdentitySeq)...)
		if len(clauses) > 0 {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" "+strings.Join(clauses, " ")+";")
		}
	}

	// Default change. For non-generated columns, emit SET DEFAULT / DROP
	// DEFAULT as usual. For generated columns the "default" stores the
	// generated expression and cannot be altered via SET DEFAULT; caller
	// (diffColumns) already errors on a Generated-state toggle and on an
	// expression-only change within a generated column, so this branch is
	// skipped when either side is generated. Skip also when desired is
	// identity: we explicitly DROP DEFAULT above as part of the ADD
	// IDENTITY transition.
	if !current.Generated.IsGeneratedColumn() && !desired.Generated.IsGeneratedColumn() && !desIsIdent {
		// A serial column's nextval() comes with the type, so a desired side
		// that writes no default leaves it alone. One that writes a default is
		// compared with it. This applies to any column that takes its default
		// from a sequence it owns: dumps from earlier versions left out such
		// a default.
		currentDefault := current.Default
		if current.SerialSequence != nil && desired.Default == nil || defaultDropped {
			currentDefault = nil
		}
		if current.ResetDefault && desired.Default != nil || !equalDefault(currentDefault, desired.Default) {
			if desired.Default != nil {
				stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" SET DEFAULT "+*desired.Default+";")
			} else {
				stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" DROP DEFAULT;")
			}
		}
	}

	// NOT NULL change. Identity columns are implicitly NOT NULL, so skip when
	// the desired side is identity (the ADD IDENTITY path sets NOT NULL above).
	// A DROP NOT NULL is not here: dropNotNullSQL renders it, and the caller
	// runs it after the constraint statements.
	if !current.NotNull && desired.NotNull && !desIsIdent {
		// notNullViaCheckSQL and notNullValiditySQL write the statements
		// instead.
		if !desired.NotNullViaCheck && !desired.NotNullViaNotValid && !desired.NotNullNotValid {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" SET NOT NULL;")
		}
	} else if current.NotNull && desired.NotNull && !desIsIdent &&
		current.NotNullName != nil && desired.NotNullName != nil &&
		*current.NotNullName != *desired.NotNullName {
		// Both sides NOT NULL with explicit but different names; rename in place.
		// Adding/removing a name on an existing NOT NULL needs PG18's standalone
		// ALTER ... ADD CONSTRAINT NOT NULL syntax (not yet supported by
		// pg_query_go); left out of v1. Identity columns are skipped to match
		// Table.SQL / addColumnSQL, which intentionally do not render
		// "CONSTRAINT <name> NOT NULL" on identity columns; emitting a rename
		// here would surface a name the dumper hides.
		stmts = append(stmts, renameConstraintSQL(fqtn, *current.NotNullName, *desired.NotNullName))
	}

	// TOAST storage and compression last, since SET DATA TYPE resets both.
	stmts = append(stmts, columnStorageSQL(fqtn, current, desired, retyped)...)

	return stmts
}

// notNullViaCheckSQL returns the statements that add NOT NULL to the columns
// with -- pista:not-null-via-check. Each column gets a CHECK (col IS NOT NULL)
// that is added NOT VALID and then validated, which scans the table without
// blocking reads and writes. SET NOT NULL then takes the CHECK as proof and
// skips its own scan, and the CHECK is dropped. A run that stopped part way
// leaves the CHECK behind, so the statements pick up where it stopped.
//
// setNotNull lists the SET NOT NULL statements, which --bulk-alter must not
// merge with a DROP CONSTRAINT of the CHECK: PostgreSQL drops the CHECK before
// it checks the column. names are the CHECK constraints the current side
// holds for the directive.
func notNullViaCheckSQL(fqtn string, current, desired *model.Table) (stmts, setNotNull []string, names map[string]bool) {
	for name, desiredCol := range desired.Columns.All() {
		if !desiredCol.NotNullViaCheck || !desiredCol.NotNull || desiredCol.NotNullNotValid || desiredCol.Identity.IsIdentityColumn() {
			continue
		}
		currentName := currentColumnName(current, name, desiredCol)
		currentCol, ok := current.Columns.GetOk(currentName)
		if !ok {
			continue
		}
		conName := parser.MakeObjectName(desired.Name, name, "not_null_check")
		conIdent := model.Ident(conName)
		colIdent := model.Ident(name)
		// A constraint of that name in the desired schema is the user's, not
		// the directive's, and so is one on the current side that is not a
		// CHECK (col IS NOT NULL). The constraint diff handles it, and the
		// column gets a plain SET NOT NULL.
		declared := desired.Constraints.Has(conName)
		con, hasCon := current.Constraints.GetOk(conName)
		if declared || hasCon && !isNotNullCheckOn(con, currentName) {
			if !currentCol.NotNull {
				stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+colIdent+" SET NOT NULL;")
			}
			continue
		}
		if hasCon {
			if names == nil {
				names = map[string]bool{}
			}
			names[conName] = true
		}
		switch {
		case !currentCol.NotNull:
			if !hasCon {
				stmts = append(stmts, "ALTER TABLE "+fqtn+" ADD CONSTRAINT "+conIdent+" CHECK ("+colIdent+" IS NOT NULL) NOT VALID;")
			}
			if !hasCon || !con.Validated {
				stmts = append(stmts, "ALTER TABLE "+fqtn+" VALIDATE CONSTRAINT "+conIdent+";")
			}
			set := "ALTER TABLE " + fqtn + " ALTER COLUMN " + colIdent + " SET NOT NULL;"
			stmts = append(stmts, set)
			setNotNull = append(setNotNull, set)
			stmts = append(stmts, "ALTER TABLE "+fqtn+" DROP CONSTRAINT "+conIdent+";")
		case hasCon:
			stmts = append(stmts, "ALTER TABLE "+fqtn+" DROP CONSTRAINT "+conIdent+";")
		}
	}
	return stmts, setNotNull, names
}

// notNullValiditySQL returns the statements for the NOT NULL constraints that
// are NOT VALID on either side, which PostgreSQL 18 allows, and for the
// columns with -- pista:not-null-via-not-valid. A desired NOT NULL that is
// not NOT VALID is a validated one, as for a CHECK:
//
//   - A nullable or new column becomes NOT VALID NOT NULL through
//     ADD ... NOT NULL ... NOT VALID.
//   - A nullable column with the directive gets the same ADD, then VALIDATE,
//     which scans the table without blocking reads and writes. added reports
//     such an ADD, which only a run outside a transaction does without
//     blocking them.
//   - A NOT VALID NOT NULL the desired side wants validated gets VALIDATE.
//     So does one a run with the directive left behind.
//   - A validated NOT NULL the desired side wants NOT VALID is dropped and
//     added back, since nothing removes the validated flag.
//
// An added constraint takes the name the desired column gives it, or else the
// name PostgreSQL gives an unnamed one, so the catalog reads it back the way
// the desired schema writes it. dbName is the table's name in the database,
// which the name of a constraint already there is made from: a table rename
// does not rename it.
func notNullValiditySQL(fqtn, dbName string, current, desired *model.Table) (stmts []string, added bool) {
	for name, desiredCol := range desired.Columns.All() {
		if !desiredCol.NotNull || desiredCol.Identity.IsIdentityColumn() {
			continue
		}
		conName := parser.MakeObjectName(desired.Name, name, "not_null")
		if desiredCol.NotNullName != nil {
			conName = *desiredCol.NotNullName
		}
		addNotValid := "ALTER TABLE " + fqtn + " ADD CONSTRAINT " + model.Ident(conName) + " NOT NULL " + model.Ident(name) + " NOT VALID;"
		currentName := currentColumnName(current, name, desiredCol)
		currentCol, ok := current.Columns.GetOk(currentName)
		switch {
		case !ok || !currentCol.NotNull:
			// addColumnSQL and alterColumnSQL leave such a column nullable.
			if desiredCol.NotNullNotValid {
				stmts = append(stmts, addNotValid)
			} else if ok && desiredCol.NotNullViaNotValid {
				stmts = append(stmts, addNotValid, "ALTER TABLE "+fqtn+" VALIDATE CONSTRAINT "+model.Ident(conName)+";")
				added = true
			}
		case currentCol.NotNullNotValid && !desiredCol.NotNullNotValid:
			// The name the constraint has once the column statements have
			// run: alterColumnSQL renames it only when both sides name it.
			validName := parser.MakeObjectName(dbName, currentName, "not_null")
			if currentCol.NotNullName != nil {
				validName = *currentCol.NotNullName
				if desiredCol.NotNullName != nil {
					validName = *desiredCol.NotNullName
				}
			}
			stmts = append(stmts, "ALTER TABLE "+fqtn+" VALIDATE CONSTRAINT "+model.Ident(validName)+";")
		case !currentCol.NotNullNotValid && desiredCol.NotNullNotValid:
			stmts = append(stmts, "ALTER TABLE "+fqtn+" ALTER COLUMN "+model.Ident(name)+" DROP NOT NULL;", addNotValid)
		}
	}
	return stmts, added
}

// isNotNullCheckOn reports whether con is CHECK (col IS NOT NULL).
func isNotNullCheckOn(con *model.Constraint, col string) bool {
	if !con.Type.IsCheckConstraint() {
		return false
	}
	_, c, err := pgast.ParseConstraintDefStrict(con.Definition)
	if err != nil {
		return false
	}
	nt := c.GetRawExpr().GetNullTest()
	if nt == nil || nt.GetNulltesttype() != pg_query.NullTestType_IS_NOT_NULL {
		return false
	}
	fields := nt.GetArg().GetColumnRef().GetFields()
	return len(fields) == 1 && fields[0].GetString_().GetSval() == col
}

// dropNotNullSQL returns the DROP NOT NULL a column change needs, or "" when
// it needs none. It is separate from alterColumnSQL because PostgreSQL refuses
// the statement while a primary key holds the column, so the caller runs it
// after the DROP CONSTRAINT that frees it. A column becoming an identity stays
// NOT NULL, so it is skipped like the SET NOT NULL side.
func dropNotNullSQL(fqtn string, current, desired *model.Column) string {
	if !current.NotNull || desired.NotNull || desired.Identity.IsIdentityColumn() {
		return ""
	}
	return "ALTER TABLE " + fqtn + " ALTER COLUMN " + model.Ident(desired.Name) + " DROP NOT NULL;"
}

// columnStorageSQL returns the statements that put a column's TOAST storage
// and compression where the desired definition wants them. current is nil for
// a column being added, and retyped says a SET DATA TYPE runs before these.
//
// A definition that names neither asks for the defaults: the strategy the
// column's type carries, and whatever default_toast_compression holds when a
// value is written. Only the catalog knows the first, so an unwritten strategy
// is resolved against the current column's type. Compression is a value the
// column does not carry either way, so the two sides compare as written.
//
// A column being added, and one a SET DATA TYPE rebuilds, sit at the type's
// defaults whatever they held before; PostgreSQL resets them there even when
// the type does not change, which a collation change goes through. What the
// definition names is therefore written out again, and what it leaves out is
// already where it belongs.
//
// Neither statement rewrites the table; both decide how values inserted later
// are stored.
func columnStorageSQL(fqtn string, current, desired *model.Column, retyped bool) []string {
	var stmts []string
	reset := current == nil || retyped

	switch {
	case reset:
		if desired.StorageType != "" {
			stmts = append(stmts, model.SetStorageSQL(fqtn, desired.Name, desired.StorageType))
		}
	default:
		storage := desired.StorageType
		if storage == "" {
			storage = current.TypeStorage
		}
		if storage != "" && current.StorageType != storage {
			stmts = append(stmts, model.SetStorageSQL(fqtn, desired.Name, storage))
		}
	}

	switch {
	case reset:
		if desired.Compression != "" {
			stmts = append(stmts, model.SetCompressionSQL(fqtn, desired.Name, desired.Compression))
		}
	case current.Compression != desired.Compression:
		stmts = append(stmts, model.SetCompressionSQL(fqtn, desired.Name, desired.Compression))
	}

	return stmts
}

// identitySeqClauses returns a SET clause per changed sequence option of an
// identity column. Both sides carry every value resolved, so an option the
// desired definition leaves out reads as its default and is reset here.
// START WITH only moves where the sequence restarts; the current value is left
// alone, the same as ALTER SEQUENCE.
func identitySeqClauses(current, desired *model.IdentitySequence) []string {
	if current == nil || desired == nil {
		return nil
	}

	var clauses []string
	if current.Start != desired.Start {
		clauses = append(clauses, "SET START WITH "+strconv.FormatInt(desired.Start, 10))
	}
	if current.Increment != desired.Increment {
		clauses = append(clauses, "SET INCREMENT BY "+strconv.FormatInt(desired.Increment, 10))
	}
	if current.Min != desired.Min {
		clauses = append(clauses, "SET MINVALUE "+strconv.FormatInt(desired.Min, 10))
	}
	if current.Max != desired.Max {
		clauses = append(clauses, "SET MAXVALUE "+strconv.FormatInt(desired.Max, 10))
	}
	if current.Cache != desired.Cache {
		clauses = append(clauses, "SET CACHE "+strconv.FormatInt(desired.Cache, 10))
	}
	if current.Cycle != desired.Cycle {
		if desired.Cycle {
			clauses = append(clauses, "SET CYCLE")
		} else {
			clauses = append(clauses, "SET NO CYCLE")
		}
	}

	return clauses
}

func identityKind(id model.ColumnIdentity) string {
	if id.IsGeneratedAlways() {
		return "ALWAYS"
	}
	return "BY DEFAULT"
}

// alterTypeName renders a type name for SET DATA TYPE. PostgreSQL accepts a
// serial pseudo-type only in CREATE TABLE and ADD COLUMN, so naming one in an
// ALTER fails with "type bigserial does not exist".
func alterTypeName(typeName string) string {
	if base, ok := serialBaseTypes[typeName]; ok {
		return base
	}
	return typeName
}

// alterSerialSequenceSQL keeps the sequence a serial column owns in step with
// the column's type. serial is an integer column and an integer sequence,
// bigserial a bigint one of each, and ALTER TABLE reaches only the column, so
// widening the column alone leaves the numbers stopping at the old type's
// maximum. PostgreSQL moves the bounds with the type when they are the old
// type's defaults.
//
// Returns "" for a column that owns no sequence, for one whose type is not
// changing, and for a type a sequence cannot hold. It also returns "" when
// neither side is a serial type. The sequence is then managed on its own, and
// the desired schema declares its type.
func alterSerialSequenceSQL(fqtn string, current, desired *model.Column) string {
	if current.SerialSequence == nil {
		return ""
	}
	if !model.IsSerialType(current.TypeName) && !model.IsSerialType(desired.TypeName) {
		return ""
	}
	// Only a type change reaches the sequence. Without this the statement
	// would go out on every plan for every serial column, since the column
	// itself is compared elsewhere.
	if equalTypeName(current.TypeName, desired.TypeName, schemaOf(fqtn)) {
		return ""
	}
	base := alterTypeName(desired.TypeName)
	if !sequenceTypes[base] {
		return ""
	}
	return "ALTER SEQUENCE " + *current.SerialSequence + " AS " + base + ";"
}

// sequenceTypes lists the types a sequence can be declared AS.
var sequenceTypes = map[string]bool{
	"smallint": true,
	"integer":  true,
	"bigint":   true,
}

// normalizeCheckExpr normalizes an expression so that semantically equivalent
// definitions compare as equal:
//   - Strips casts to text-like types (text, varchar), which pg_get_constraintdef
//     adds to anything string-typed and a written definition practically never
//     carries. A cast with a length, such as varchar(3), is kept: it truncates
//     its operand, and the catalog never adds one.
//   - Converts = ANY(ARRAY[...]) to IN (...) and <> ALL(ARRAY[...]) to
//     NOT IN (...) (PostgreSQL internal representation), and collapses a
//     one-element IN list into the = or <> parse analysis stores it as.
//   - Folds NOT (a IS DISTINCT FROM b) into a IS NOT DISTINCT FROM b, the shape
//     PostgreSQL rewrites the written operator into when it stores an
//     expression.
//   - Turns those operators against a bare NULL literal into the IS NULL test
//     parse analysis rewrites them to, and inverts such a test under a NOT.
//   - Expands BETWEEN, and drops the keyword spelling from LIKE, ILIKE and
//     SIMILAR TO, as the grammar and parse analysis do before the expression
//     reaches the catalog. desugar.go holds these, the row-constructor
//     spelling, and the AND/OR flattening an expanded BETWEEN needs.
//   - Drops the schema qualifier from a function call name, which the catalog
//     omits whenever the function's schema is on the search_path.
//
// All of them are symmetric: they apply to the catalog side and the written
// side alike. The walk reaches every node kind, so a sub-query inside an RLS
// policy or a view body, and an expression inside a SQL/JSON constructor, get
// the same treatment as a top-level operand.
//
// The one position left alone is a top-level cast on a SELECT target: the cast
// type there decides the resulting view's output column type, so stripping it
// would hide a `SELECT col` -> `SELECT col::text` change.
func normalizeCheckExpr(node *pg_query.Node) *pg_query.Node {
	return pgast.Walk(node, pgast.WalkOptions{}, normalizeExprNode)
}

// NormalizeCheckExpr applies the normalization the CHECK comparison applies to
// both sides, such as folding = ANY (ARRAY[...]) into IN (...) and expanding
// BETWEEN, and returns the new root.
func NormalizeCheckExpr(node *pg_query.Node) *pg_query.Node {
	return normalizeCheckExpr(node)
}

func normalizeExprNode(ctx pgast.Ctx, node *pg_query.Node) *pg_query.Node {
	if tc := node.GetTypeCast(); tc != nil {
		if tc.Arg != nil && !ctx.IsSelectTarget() && isStrippedTextCast(tc.TypeName) {
			return tc.Arg
		}
	}
	foldArrayComparison(node)
	foldSingleElementIn(node)
	if expanded := desugarBetween(node); expanded != nil {
		return expanded
	}
	desugarPatternMatch(node)
	normalizeRowFormat(node)
	flattenBoolExpr(node)
	if folded := foldNotDistinct(node); folded != nil {
		return folded
	}
	if test := nullTestFromDistinct(node); test != nil {
		return test
	}
	if folded := foldNotNullTest(node); folded != nil {
		return folded
	}
	stripFuncSchema(node)
	spreadVariadicArray(node)
	dropCaseElseNull(node)
	return node
}

// lastNamePart drops everything before the final part of a qualified name, so
// schema.f and catalog.schema.f both reduce to f. PostgreSQL accepts the
// three-part form when the catalog names the current database, and pg_query
// parses it, so matching on a two-part name alone would leave it drifting.
//
// parseTriggerDef applies it to an EXECUTE FUNCTION name, and
// normalizeIndexElem to an operator class name; neither is an expression node,
// so neither reaches the walk above.
func lastNamePart(name []*pg_query.Node) []*pg_query.Node {
	if len(name) < 2 {
		return name
	}
	return name[len(name)-1:]
}

// stripFuncSchema drops the schema qualifier from a function call name, so
// public.f(v) and f(v) compare equal.
//
// pg_get_constraintdef, pg_get_expr, pg_get_indexdef, pg_get_viewdef and
// pg_get_triggerdef print a call unqualified whenever the function's schema is
// on the search_path, while the desired side keeps what the file wrote. Left
// alone, a qualified call re-emits its constraint, index, policy, trigger,
// default or view on every plan, and a generated expression, which cannot be
// altered in place, fails the run outright.
//
// This is the treatment a view body's table reference already gets from
// stripQualifications, and it carries the same tradeoff: two same-named
// functions in different schemas compare equal, so moving a call from one
// schema to another produces no diff. Telling them apart means reading the
// search_path, which the diff does not thread.
func stripFuncSchema(node *pg_query.Node) {
	if fc := node.GetFuncCall(); fc != nil {
		fc.Funcname = lastNamePart(fc.Funcname)
	}
}

// spreadVariadicArray turns f(x, VARIADIC ARRAY[a, b]) into f(x, a, b).
//
// PostgreSQL stores a call that spreads its arguments over a VARIADIC
// parameter as an array passed with VARIADIC, so pg_get_expr and the other
// deparsers hand back jsonb_extract_path_text(d, VARIADIC ARRAY['a'::text,
// 'b'::text]) for jsonb_extract_path_text(d, 'a', 'b'). Spreading the array on
// both sides makes the two compare equal; the text casts on the elements go
// with the cast stripping above. An empty array and VARIADIC over a column or
// another expression have no spread form, so they are left alone.
//
// This carries the same kind of tradeoff as stripFuncSchema: when a function
// has a non-variadic overload beside the variadic one, such as f(text, text,
// text) and f(text, VARIADIC text[]), the two spellings call different
// functions but compare equal, so switching between them produces no diff.
// Telling them apart means resolving the call against pg_proc, which the diff
// does not do.
func spreadVariadicArray(node *pg_query.Node) {
	fc := node.GetFuncCall()
	if fc == nil || !fc.FuncVariadic || len(fc.Args) == 0 {
		return
	}
	last := len(fc.Args) - 1
	arr := fc.Args[last].GetAArrayExpr()
	if arr == nil || len(arr.Elements) == 0 {
		return
	}
	fc.Args = append(fc.Args[:last:last], arr.Elements...)
	fc.FuncVariadic = false
}

// dropCaseElseNull removes an ELSE NULL from a CASE, with or without a cast.
//
// PostgreSQL stores a CASE written without ELSE with an ELSE NULL cast to the
// result type, and the deparsers hand that back. The two mean the same, so
// the ELSE is dropped on both sides. The cost is that an ELSE NULL::bigint
// written to widen the result type of an integer CASE compares equal to no
// ELSE at all. Telling those apart needs the type of the THEN results, which
// the diff does not have.
func dropCaseElseNull(node *pg_query.Node) {
	ce := node.GetCaseExpr()
	if ce == nil || ce.Defresult == nil {
		return
	}
	def := ce.Defresult
	if tc := def.GetTypeCast(); tc != nil {
		def = tc.Arg
	}
	if def.GetAConst().GetIsnull() {
		ce.Defresult = nil
	}
}

// foldNotDistinct turns NOT (a IS DISTINCT FROM b) into the equivalent
// a IS NOT DISTINCT FROM b, and returns nil for anything else.
//
// PostgreSQL stores the written IS NOT DISTINCT FROM as that negation, so
// pg_get_constraintdef and pg_get_expr hand back the NOT form either way.
// Folding towards the operator keeps the generated DDL in the spelling the
// author used.
//
// PostgreSQL does not collapse the double negation a written NOT (a IS NOT
// DISTINCT FROM b) leaves behind, and neither does this: the walk visits
// children first, so only the inner negation folds, which is what the written
// form parses to anyway.
func foldNotDistinct(node *pg_query.Node) *pg_query.Node {
	be := node.GetBoolExpr()
	if be == nil || be.Boolop != pg_query.BoolExprType_NOT_EXPR || len(be.Args) != 1 {
		return nil
	}
	inner := be.Args[0].GetAExpr()
	if inner == nil || inner.Kind != pg_query.A_Expr_Kind_AEXPR_DISTINCT {
		return nil
	}
	inner.Kind = pg_query.A_Expr_Kind_AEXPR_NOT_DISTINCT
	return be.Args[0]
}

// nullTestFromDistinct turns a IS NOT DISTINCT FROM NULL into a IS NULL and
// a IS DISTINCT FROM NULL into a IS NOT NULL, and returns nil for anything
// else.
//
// Parse analysis rewrites the comparison before the expression is stored, so
// pg_get_constraintdef and pg_get_expr hand back the test whichever way the
// definition was written. The fold above cannot reach it: the stored form is
// another node, not a negation. A negation the definition wrote around the
// test is left to foldNotNullTest below.
//
// Only a bare NULL literal is rewritten, which is what PostgreSQL does with
// one. A cast literal is left alone, and so is a row value, which the catalog
// keeps apart from the test; see isRowOperand.
func nullTestFromDistinct(node *pg_query.Node) *pg_query.Node {
	ae := node.GetAExpr()
	if ae == nil {
		return nil
	}
	var testType pg_query.NullTestType
	switch ae.Kind {
	case pg_query.A_Expr_Kind_AEXPR_NOT_DISTINCT:
		testType = pg_query.NullTestType_IS_NULL
	case pg_query.A_Expr_Kind_AEXPR_DISTINCT:
		testType = pg_query.NullTestType_IS_NOT_NULL
	default:
		return nil
	}
	arg := ae.Lexpr
	if isNullConst(arg) {
		arg = ae.Rexpr
	} else if !isNullConst(ae.Rexpr) {
		return nil
	}
	if isNullConst(arg) || isRowOperand(arg) {
		return nil
	}
	return &pg_query.Node{
		Node: &pg_query.Node_NullTest{
			NullTest: &pg_query.NullTest{Arg: arg, Nulltesttype: testType},
		},
	}
}

// foldNotNullTest turns NOT (a IS NOT NULL) into a IS NULL and NOT (a IS NULL)
// into a IS NOT NULL, and returns nil for anything else.
//
// The two sides can differ by a NOT wrapper. PostgreSQL rewrites the
// comparison inside a negation the definition wrote and keeps the negation, so
// NOT (a IS DISTINCT FROM NULL) is stored as NOT (a IS NOT NULL). A cast
// literal is stored that way too, and the cast strip above then leaves the
// wrapper behind, while the same definition written without the cast folds
// straight to a IS NULL. Inverting the test lands both sides on one shape.
//
// A row value is left alone: IS NULL on a row asks whether every field is null
// and IS NOT NULL whether none is, so neither is the other's negation.
func foldNotNullTest(node *pg_query.Node) *pg_query.Node {
	be := node.GetBoolExpr()
	if be == nil || be.Boolop != pg_query.BoolExprType_NOT_EXPR || len(be.Args) != 1 {
		return nil
	}
	nt := be.Args[0].GetNullTest()
	if nt == nil || isRowOperand(nt.Arg) {
		return nil
	}
	if nt.Nulltesttype == pg_query.NullTestType_IS_NULL {
		nt.Nulltesttype = pg_query.NullTestType_IS_NOT_NULL
	} else {
		nt.Nulltesttype = pg_query.NullTestType_IS_NULL
	}
	return be.Args[0]
}

// isNullConst reports whether the node is a bare NULL literal.
func isNullConst(node *pg_query.Node) bool {
	c := node.GetAConst()
	return c != nil && c.Isnull
}

// isRowOperand reports whether the node is a row value the parse tree shows: a
// row constructor, or the whole-row reference a table name written as tbl.*
// produces.
//
// PostgreSQL rewrites the operator on a row value like on any other operand:
// what it stores is the scalar test, whatever the argument's type. The type
// check lives in the deparse, which prints IS NULL for a row test or a scalar
// argument and the operator otherwise, to keep the scalar meaning. So the
// catalog keeps the two spellings apart on a row-typed argument, a rewritten
// operator printing as the operator and a written row test as IS NULL, and
// folding them together here would invent an equality it never shows.
//
// A column whose type is composite is a plain ColumnRef, so it does not count
// and the rewrite fires on it. Both sides normalize alike, so nothing drifts;
// the cost is that p IS NULL and p IS NOT DISTINCT FROM NULL compare equal on
// such a column, and a change between the two is dropped from the plan.
func isRowOperand(node *pg_query.Node) bool {
	return node.GetRowExpr() != nil ||
		slices.ContainsFunc(node.GetColumnRef().GetFields(), func(f *pg_query.Node) bool { return f.GetAStar() != nil })
}

// isTextLikeTypeName returns true if the TypeName refers to a text-like type
// (text, text[], varchar, character varying, or their array forms).
// pg_get_constraintdef adds these casts on expressions that are already
// text-typed, so stripping them avoids false diffs.
func isTextLikeTypeName(tn *pg_query.TypeName) bool {
	if tn == nil {
		return false
	}
	for _, n := range tn.Names {
		if s := n.GetString_(); s != nil {
			switch s.Sval {
			case "text", "varchar":
				return true
			}
		}
	}
	return false
}

// isTextLengthCast reports whether the TypeName is a text-like type with a
// length, such as varchar(3). A cast to it truncates its operand, and the
// catalog never adds one, so neither side's normalization strips it.
func isTextLengthCast(tn *pg_query.TypeName) bool {
	return isTextLikeTypeName(tn) && len(tn.Typmods) > 0
}

// isStrippedTextCast reports whether normalizeCheckExpr strips a cast to the
// TypeName: a text-like type without a length.
func isStrippedTextCast(tn *pg_query.TypeName) bool {
	return isTextLikeTypeName(tn) && len(tn.Typmods) == 0
}

// isTextTypeName reports whether the TypeName is a bare text, the way the
// catalog prints the built-in type, and not an array of it.
func isTextTypeName(tn *pg_query.TypeName) bool {
	return tn != nil && len(tn.ArrayBounds) == 0 && len(tn.Names) == 1 &&
		tn.Names[0].GetString_().GetSval() == "text"
}

// isUntypedConst reports whether the node is a string or NULL constant, the
// constants PostgreSQL leaves typed unknown until their context resolves them.
func isUntypedConst(node *pg_query.Node) bool {
	ac := node.GetAConst()
	return ac != nil && (ac.Isnull || ac.GetSval() != nil)
}

// isNumericTypeName returns true if the TypeName refers to a built-in
// Postgres numeric scalar. pg_query canonicalises integer / bigint /
// smallint to int4 / int8 / int2 and double precision / real to float8 /
// float4 respectively, so both forms are accepted, but only the unqualified
// keyword (`integer`) and the `pg_catalog`-qualified canonical form
// (`pg_catalog.int4`) match; a user-defined type that happens to be named
// e.g. `myapp.int4` does not gate the Sval->numeric coercion below, so a
// stripped cast on a custom-type Sval is left as-is rather than rewritten
// to a built-in numeric A_Const. (The strip itself is unconditional; that
// is the asymmetric rule from #201; but coercion is narrowed to the
// genuinely numeric built-ins.)
func isNumericTypeName(tn *pg_query.TypeName) bool {
	if tn == nil {
		return false
	}
	var name string
	switch len(tn.Names) {
	case 1:
		s := tn.Names[0].GetString_()
		if s == nil {
			return false
		}
		name = s.Sval
	case 2:
		schema := tn.Names[0].GetString_()
		s := tn.Names[1].GetString_()
		if schema == nil || s == nil || schema.Sval != "pg_catalog" {
			return false
		}
		name = s.Sval
	default:
		return false
	}
	switch name {
	case "int2", "int4", "int8", "smallint", "integer", "bigint",
		"numeric", "decimal", "float4", "float8", "real":
		return true
	}
	return false
}

// desiredIsNumericAConst reports whether a desired-side node is a bare
// numeric A_Const (Ival or Fval). Used to gate the Sval->numeric coercion
// in the asymmetric cast-strip path so that desired-side quoted literals
// (`'0'`, `'1'`) keep matching the cast-stripped Sval as before.
func desiredIsNumericAConst(n *pg_query.Node) bool {
	ac := n.GetAConst()
	return ac.GetIval() != nil || ac.GetFval() != nil
}

// peerIsNumericAtTopLevel reports whether peer is (or would become after a
// symmetric top-level TypeCast strip) a numeric A_Const. Used by
// equalDefault's two-step symmetric strip: the first call passes the
// not-yet-stripped peer, so we have to look through a numeric-typed
// top-level TypeCast to decide whether the peer will end up numeric.
// Otherwise `'0'::integer` vs `0::integer` would fail to coerce the
// current Sval and diff `'0'` against `0`.
func peerIsNumericAtTopLevel(n *pg_query.Node) bool {
	if desiredIsNumericAConst(n) {
		return true
	}
	tc := n.GetTypeCast()
	if tc == nil || tc.Arg == nil || !isNumericTypeName(tc.TypeName) {
		return false
	}
	if desiredIsNumericAConst(tc.Arg) {
		return true
	}
	if sv := tc.Arg.GetAConst().GetSval(); sv != nil {
		return numericAConstFromString(sv.Sval) != nil
	}
	return false
}

// numericAConstFromString converts a numeric-valued string into an A_Const
// node. pg_get_constraintdef emits negative numeric literals as
// `'-40'::integer` (to dodge the unary-minus precedence trap that `-40::int`
// would hit), while user-written `-40` parses to A_Const{Ival -40}. After
// alignCurrentCasts strips the TypeCast wrapper, the bare A_Const{Sval "-40"}
// that survives would still deparse to `'-40'` and diff against `-40`. This
// helper produces the canonical Ival / Fval form so the two compare equal.
// Returns nil for non-numeric strings; callers leave the original node alone
// in that case.
func numericAConstFromString(s string) *pg_query.Node {
	if n, err := strconv.ParseInt(s, 10, 32); err == nil {
		return &pg_query.Node{
			Node: &pg_query.Node_AConst{
				AConst: &pg_query.A_Const{
					Val: &pg_query.A_Const_Ival{
						Ival: &pg_query.Integer{Ival: int32(n)},
					},
				},
			},
		}
	}
	// ParseFloat returns ErrRange (with +/-Inf as value) for syntactically
	// valid numerics that exceed float64; but PG's `numeric` carries those
	// just fine and pg_query's Fval is just a string, so accept ErrRange as
	// "lexically a number, store the original string verbatim".
	if _, err := strconv.ParseFloat(s, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		return &pg_query.Node{
			Node: &pg_query.Node_AConst{
				AConst: &pg_query.A_Const{
					Val: &pg_query.A_Const_Fval{
						Fval: &pg_query.Float{Fval: s},
					},
				},
			},
		}
	}
	return nil
}

// equalConstraintDef compares two constraint definitions by normalizing
// them through pg_query parse/deparse, so that formatting differences
// (e.g. extra parentheses, spacing) do not cause false diffs.
//
// The comparison is asymmetric with respect to type casts: pg_get_constraintdef
// often adds explicit casts (e.g. '00:00:00'::time, '0'::integer) that the
// user did not write in the desired schema. When current has a TypeCast at
// a position where desired has none, the cast is stripped from current so
// the two compare equal. Non-text-like casts present in desired are
// preserved, so an explicit user-written `'0'::integer` that disagrees
// with the DB still surfaces. Text-like casts (`text`, `varchar`) are
// stripped on both sides by normalizeCheckExpr regardless of who wrote
// them, since pg_get_constraintdef adds them to anything string-typed
// and the user-written form practically never includes them.
func equalConstraintDef(current, desired string) bool {
	if current == desired {
		return true
	}
	curResult, curCon, parseErrCur := pgast.ParseConstraintDefStrict(current)
	desResult, desCon, parseErrDes := pgast.ParseConstraintDefStrict(desired)
	if parseErrCur != nil || parseErrDes != nil {
		return false
	}
	curCon.RawExpr = normalizeCheckExpr(curCon.RawExpr)
	desCon.RawExpr = normalizeCheckExpr(desCon.RawExpr)
	curCon.RawExpr = alignCurrentCasts(desCon.RawExpr, curCon.RawExpr)
	normalizeExclusion(curCon)
	normalizeExclusion(desCon)
	alignExclusionCasts(desCon, curCon)
	// The WITH clause of a unique, primary key, or exclusion constraint,
	// folded the way a plain index's is.
	normalizeStorageParams(curCon.Options)
	normalizeStorageParams(desCon.Options)
	curStr, deparseErrCur := pg_query.Deparse(curResult)
	desStr, deparseErrDes := pg_query.Deparse(desResult)
	return deparseErrCur == nil && deparseErrDes == nil && curStr == desStr
}

// normalizeExclusion runs the symmetric normalizations over an exclusion
// constraint's elements and predicate, which sit in Exclusions and WhereClause
// rather than in the RawExpr a CHECK body uses. Each element is an IndexElem,
// so it takes the same canonicalization as an index column. A non-exclusion
// constraint holds neither field and passes through untouched.
func normalizeExclusion(con *pg_query.Constraint) {
	for _, ex := range con.Exclusions {
		list := ex.GetList()
		if list == nil {
			continue
		}
		for _, item := range list.Items {
			if ie := item.GetIndexElem(); ie != nil {
				normalizeIndexElem(ie)
			}
			// The operator name list. The catalog prints a visible operator
			// bare, so the qualification is dropped from both sides, the way
			// stripFuncSchema treats a function name.
			if ops := item.GetList(); ops != nil {
				ops.Items = lastNamePart(ops.Items)
			}
		}
	}
	if con.WhereClause != nil {
		con.WhereClause = normalizeCheckExpr(con.WhereClause)
	}
}

// alignExclusionCasts strips the casts pg_get_constraintdef adds from the
// current side of an exclusion, pairing each element expression and the
// predicate with its desired counterpart the way a CHECK body is paired.
// Sides whose element counts differ are left alone; the definitions differ
// anyway.
func alignExclusionCasts(desired, current *pg_query.Constraint) {
	if len(desired.Exclusions) == len(current.Exclusions) {
		for i, ex := range current.Exclusions {
			curList := ex.GetList()
			desList := desired.Exclusions[i].GetList()
			if curList == nil || desList == nil || len(curList.Items) != len(desList.Items) {
				continue
			}
			for j, item := range curList.Items {
				curIe := item.GetIndexElem()
				desIe := desList.Items[j].GetIndexElem()
				if curIe == nil || desIe == nil || curIe.Expr == nil || desIe.Expr == nil {
					continue
				}
				curIe.Expr = alignCurrentCasts(desIe.Expr, curIe.Expr)
			}
		}
	}
	if desired.WhereClause != nil && current.WhereClause != nil {
		current.WhereClause = alignCurrentCasts(desired.WhereClause, current.WhereClause)
	}
}

// alignCurrentCasts walks desired and current in step, stripping TypeCast
// wrappers from current at positions where desired has no matching TypeCast.
// pg_get_constraintdef and pg_get_viewdef spell out casts the written form
// leaves implicit ('00:00:00'::time, '0'::integer, 'lit'::enum_type), and a
// cast the desired side did write is compared as written, so a real
// disagreement still surfaces. A text-like cast with a length is never one the
// catalog adds, so it is kept and removing it surfaces too.
//
// The function mutates the current tree in place and returns the (possibly
// unwrapped) current node so callers can reassign at parent boundaries.
func alignCurrentCasts(desired, current *pg_query.Node) *pg_query.Node {
	return pgast.WalkPair(desired, current, alignCastNode)
}

func alignCastNode(ctx pgast.Ctx, desired, current *pg_query.Node) *pg_query.Node {
	// A cast on a SELECT target decides the view's output column type, so one
	// side carrying it and the other not is a difference rather than something
	// to strip. Below a cast matched on both sides the normal rule applies
	// again, because the position is then a cast argument rather than a target.
	//
	// The exception is a bare string or NULL constant. It resolves to text on
	// a target, and pg_get_viewdef prints that type ('i'::text), so the cast
	// changes nothing there.
	if ctx.IsSelectTarget() && desired.GetTypeCast() == nil && current.GetTypeCast() != nil {
		if ct := current.GetTypeCast(); isTextTypeName(ct.TypeName) && isUntypedConst(desired) && isUntypedConst(ct.Arg) {
			return ct.Arg
		}
		return current
	}
	for {
		ct := current.GetTypeCast()
		if ct == nil || desired.GetTypeCast() != nil {
			return current
		}
		if ct.Arg == nil || isTextLengthCast(ct.TypeName) {
			return current
		}
		arg := ct.Arg
		// When stripping a cast on a string literal of a numeric type, coerce
		// the surviving A_Const{Sval "<n>"} back to A_Const{Ival/Fval} so it
		// matches a user-written bare numeric literal; but only when desired
		// at this position is itself a numeric (non-string) A_Const. If the
		// user wrote a quoted form (`'0'`), leave the stripped Sval intact so
		// it still compares equal to the quoted desired.
		if isNumericTypeName(ct.TypeName) && desiredIsNumericAConst(desired) {
			if sv := arg.GetAConst().GetSval(); sv != nil {
				if numeric := numericAConstFromString(sv.Sval); numeric != nil {
					arg = numeric
				}
			}
		}
		current = arg
	}
}

// definitionChange records how one constraint or foreign key present on both
// sides differs. equalConstraintDef and compareFKDef parse both definitions,
// which is the most expensive thing a table diff does, and the rename, drop and
// add loops below each ask the same question: comparing once and reading the
// answer three times is what keeps a large schema off three parses per object.
type definitionChange struct {
	// changed says the object cannot stay as it is, so it is dropped and added
	// back; PostgreSQL has no ALTER for a constraint definition.
	changed bool
	// validateOnly says the definitions match and only the NOT VALID flag
	// differs, which VALIDATE CONSTRAINT settles in place.
	validateOnly bool
	// deferralOnly says the definitions match apart from the deferral clause,
	// which ALTER CONSTRAINT settles in place. Foreign keys only: PostgreSQL
	// rejects ALTER CONSTRAINT on every other constraint type.
	deferralOnly bool
}

// renameConstraintSQL renders the rename a constraint and a foreign key share;
// PostgreSQL spells both ALTER TABLE ... RENAME CONSTRAINT.
func renameConstraintSQL(fqtn, oldName, newName string) string {
	return "ALTER TABLE " + fqtn + " RENAME CONSTRAINT " + model.Ident(oldName) + " TO " + model.Ident(newName) + ";"
}

func newDefinitionChange(sameDef, currentValidated, desiredValidated bool) definitionChange {
	return definitionChange{
		changed:      !sameDef || currentValidated != desiredValidated,
		validateOnly: sameDef && !currentValidated && desiredValidated,
	}
}

// constraintChanges compares every constraint present on both sides once.
func constraintChanges(current, desired *orderedmap.Map[string, *model.Constraint]) map[string]definitionChange {
	changes := make(map[string]definitionChange, desired.Len())
	for name, desiredCon := range desired.All() {
		currentCon, ok := current.GetOk(name)
		if !ok {
			continue
		}
		changes[name] = newDefinitionChange(
			sameConstraintDef(currentCon, desiredCon),
			currentCon.Validated, desiredCon.Validated)
	}
	return changes
}

// sameConstraintDef says whether the two sides describe the same constraint.
// A desired constraint written ADD CONSTRAINT ... USING INDEX carries no
// column list, only an index name, and the promotion renames that index to
// the constraint's name, so once the constraint exists there is nothing left
// to compare the name to: the catalog renders what it created as a plain
// UNIQUE (col). The form is transitional, like NOT VALID, so an existing
// constraint of the same name, type and deferral satisfies it; the columns
// are pinned down when the file is rewritten the way dump writes it.
func sameConstraintDef(current, desired *model.Constraint) bool {
	if desired.IndexName != "" {
		return desired.Type == current.Type &&
			desired.Deferrable == current.Deferrable &&
			desired.Deferred == current.Deferred
	}
	return equalConstraintDef(current.Definition, desired.Definition)
}

// diffConstraints returns the constraint statements and, apart from them, the
// COMMENT ON statements the constraints need, so the caller can put the
// comments with the table's other comments instead of between the ALTER
// TABLE statements --bulk-alter merges. The DROP CONSTRAINT statements are
// returned apart, so the caller can put them before a column type change: it
// rebuilds the CHECK constraints on the column, and one the new type rejects
// fails it. The ADD of a constraint written USING INDEX is also returned
// apart, so the caller can put it after the CREATE INDEX of its index.
// diffConstraints returns the drops of a CHECK constraint that is removed
// outright in checkDrops, apart from the other drops, so that the caller can
// run them after the column statements.
func diffConstraints(fqtn string, current, desired *orderedmap.Map[string, *model.Constraint], dc DropChecker) (dropStmts, checkDrops, stmts, commentStmts, disallowed, usingIndexStmts []string, err error) {
	dc = normalizeDropChecker(dc)

	// Detect renames
	current, renamedFrom, err := detectConstraintRenames(fqtn, current, desired)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, err
	}

	changes := constraintChanges(current, desired)

	// Determine which renamed constraints need recreation instead of just rename
	needsRecreation := map[string]bool{}
	for name := range renamedFrom {
		if ch := changes[name]; ch.changed && !ch.validateOnly {
			needsRecreation[name] = true
		}
	}

	// The renames that stand follow the desired schema's order. One whose
	// constraint is being recreated is left out, since the ADD below already
	// puts the new name in place.
	for name := range desired.Keys() {
		oldName, renamed := renamedFrom[name]
		if !renamed || needsRecreation[name] {
			continue
		}
		stmts = append(stmts, renameConstraintSQL(fqtn, oldName, name))
	}

	// Drop removed or changed constraints. Pure removals (constraint absent
	// from desired) honor the constraint-drop policy; definition changes still
	// run DROP+ADD. A NOT VALID -> validated constraint keeps its definition,
	// so it is left to VALIDATE CONSTRAINT below.
	conAllowed := dc.IsDropAllowed("constraint")
	for name, con := range current.All() {
		kept := desired.Has(name)
		ch := changes[name]
		if kept && (!ch.changed || ch.validateOnly) {
			continue
		}
		dropName := name
		if oldName, renamed := renamedFrom[name]; renamed {
			dropName = oldName
		}
		drop := "ALTER TABLE " + fqtn + " DROP CONSTRAINT " + model.Ident(dropName) + ";"
		if !kept && !conAllowed {
			disallowed = append(disallowed, "-- skipped: "+drop)
			continue
		}
		if !kept && con.Type.IsCheckConstraint() {
			checkDrops = append(checkDrops, drop)
			continue
		}
		dropStmts = append(dropStmts, drop)
	}

	// Add new or changed constraints, or validate an existing NOT VALID one.
	for name, desiredCon := range desired.All() {
		exists := current.Has(name)
		ch := changes[name]
		if exists && !ch.changed {
			continue
		}
		if ch.validateOnly {
			stmts = append(stmts, "ALTER TABLE "+fqtn+" VALIDATE CONSTRAINT "+model.Ident(name)+";")
			continue
		}
		sql := "ALTER TABLE " + fqtn + " ADD CONSTRAINT " + model.Ident(name) + " " + desiredCon.Definition
		if desiredCon.IndexName != "" {
			usingIndexStmts = append(usingIndexStmts, sql+";")
			continue
		}
		if !desiredCon.Validated {
			sql += " NOT VALID"
		}
		stmts = append(stmts, sql+";")
	}

	// A constraint added above has no comment yet.
	for name, desiredCon := range desired.All() {
		var currentComment *string
		if currentCon, ok := current.GetOk(name); ok {
			if ch := changes[name]; !ch.changed || ch.validateOnly {
				currentComment = currentCon.Comment
			}
		}
		if !equalPtr(currentComment, desiredCon.Comment) {
			commentStmts = append(commentStmts, constraintCommentSQL(fqtn, name, desiredCon.Comment))
		}
	}

	return dropStmts, checkDrops, stmts, commentStmts, disallowed, usingIndexStmts, nil
}

// constraintCommentSQL renders the COMMENT ON a table constraint and a foreign
// key share.
func constraintCommentSQL(fqtn, name string, comment *string) string {
	return commentOnSQL("CONSTRAINT "+model.Ident(name)+" ON "+fqtn, comment)
}

// equalIndexDefs compares every index present on both sides once. Like a
// constraint definition, an index definition is compared by parsing both
// sides, and the drop and add loops each ask the same question.
func equalIndexDefs(current, desired *orderedmap.Map[string, *model.Index], columns *orderedmap.Map[string, *model.Column]) map[string]bool {
	same := make(map[string]bool, desired.Len())
	for name, desiredIdx := range desired.All() {
		if currentIdx, ok := current.GetOk(name); ok {
			same[name] = !currentIdx.DropInvalid && equalIndexDef(currentIdx.Definition, desiredIdx.Definition, columns)
		}
	}
	return same
}

// checkPartitionedConcurrently refuses CONCURRENTLY on an index of a
// partitioned table, which PostgreSQL cannot create or drop that way. Leaving
// the keyword out would take the lock the user asked to avoid.
func checkPartitionedConcurrently(idx *model.Index, partitioned bool) error {
	if idx.Concurrently && partitioned {
		return partitionedConcurrentlyError(idx.Schema, idx.Name, idx.Table)
	}
	return nil
}

func partitionedConcurrentlyError(schema, name, table string) error {
	return fmt.Errorf("index %s: CONCURRENTLY is not supported on partitioned table %s", model.Ident(schema, name), model.Ident(schema, table))
}

type diffIndexesResult struct {
	Stmts []string
	// PartitionedStmts holds the CREATE INDEX and comment of each new or
	// changed index on a partitioned table.
	PartitionedStmts    []string
	DisallowedDropStmts []string
	HasConcurrently     bool
	// LateDrops holds the DROP INDEX statements in Stmts that follow the
	// creations. See TableDiffResult.LateIndexDrops.
	LateDrops []string
}

// usingIndexNames collects the index names the desired constraints take over
// via ADD CONSTRAINT ... USING INDEX. The value says whether the constraint
// already exists and so has taken the index over. When it has not, the plan
// adds the constraint, and the index has to exist first.
func usingIndexNames(current, desired *orderedmap.Map[string, *model.Constraint]) map[string]bool {
	var names map[string]bool
	for name, con := range desired.All() {
		if con.IndexName != "" {
			if names == nil {
				names = map[string]bool{}
			}
			currentCon, ok := current.GetOk(name)
			names[con.IndexName] = ok && sameConstraintDef(currentCon, con)
		}
	}
	return names
}

func diffIndexes(current, desired *orderedmap.Map[string, *model.Index], columns *orderedmap.Map[string, *model.Column], consumed map[string]bool, partitioned bool, dc DropChecker) (*diffIndexesResult, error) {
	dc = normalizeDropChecker(dc)
	result := &diffIndexesResult{}

	// Detect renames
	renameStmts, current, err := detectIndexRenames(current, desired)
	if err != nil {
		return nil, err
	}
	result.Stmts = append(result.Stmts, renameStmts...)

	replaced, err := replacedIndexes(current, desired)
	if err != nil {
		return nil, err
	}

	sameDef := equalIndexDefs(current, desired, columns)

	// The drops that wait for the creations: an index a desired index
	// replaces, and, under --create-index-before-drop, any index the desired
	// schema no longer declares. An index changed under its own name is not
	// among them, since its new definition takes the same name.
	var lateDrops []string

	// Drop removed or changed indexes. Pure removals (index absent from
	// desired) honor the index-drop policy; definition changes still run
	// DROP+CREATE because PostgreSQL has no ALTER INDEX for definitions.
	idxAllowed := dc.IsDropAllowed("index")
	for name, currentIdx := range current.All() {
		desiredIdx, ok := desired.GetOk(name)
		if _, taken := consumed[name]; !ok && taken {
			// The index is not going away: a desired USING INDEX constraint
			// takes it over, so dropping it would pull the index out from
			// under the ADD CONSTRAINT.
			continue
		}
		if currentIdx.Attached {
			// Dropped with the parent's index, and a DROP of its own fails.
			continue
		}
		if !ok || !sameDef[name] {
			// Use CONCURRENTLY when the desired index (when it exists and is
			// being changed) has the per-index directive. For pure drops the
			// desired entry is absent, so fall back to the current entry; that
			// field is normally false because the catalog doesn't carry it,
			// but --force-index-concurrently sets it via setConcurrentlyDirectives.
			useConcurrently := currentIdx.Concurrently
			if ok {
				useConcurrently = desiredIdx.Concurrently
			}
			replacement, isReplaced := replaced[name]
			if isReplaced {
				useConcurrently = useConcurrently || replacement.Concurrently
			}
			stmt, err := dropIndexSQL(currentIdx.Schema, name, useConcurrently)
			if err != nil {
				return nil, fmt.Errorf("drop index %s: %w", model.Ident(currentIdx.Schema, name), err)
			}
			// The directive names the index it drops, and
			// --drop-invalid-index asks for the drop of an invalid one, so
			// the drop policy does not hold either back.
			if !ok && !idxAllowed && !isReplaced && !currentIdx.DropInvalid {
				result.DisallowedDropStmts = append(result.DisallowedDropStmts, "-- skipped: "+stmt)
				continue
			}
			// Only a drop the plan runs is refused; a skipped one runs nothing.
			if useConcurrently && partitioned {
				return nil, partitionedConcurrentlyError(currentIdx.Schema, name, currentIdx.Table)
			}
			if useConcurrently {
				result.HasConcurrently = true
			}
			if !ok && (isReplaced || currentIdx.DropAfterCreate) {
				lateDrops = append(lateDrops, stmt)
				continue
			}
			result.Stmts = append(result.Stmts, stmt)
		}
	}

	// Add new or changed indexes
	for name, desiredIdx := range desired.All() {
		currentIdx, ok := current.GetOk(name)
		if !ok && consumed[name] {
			// An existing USING INDEX constraint owns this index, and an owned
			// index is not read as a plain one, so declaring it next to the
			// constraint is not a missing index.
			continue
		}
		if ok && sameDef[name] {
			// The index stays, so only a comment that differs is emitted.
			result.Stmts = append(result.Stmts, indexCommentStmts(currentIdx.Comment, desiredIdx)...)
			continue
		}
		if err := checkPartitionedConcurrently(desiredIdx, partitioned); err != nil {
			return nil, err
		}
		stmt, err := createIndexSQL(desiredIdx.Definition, desiredIdx.Concurrently)
		if err != nil {
			return nil, fmt.Errorf("create index %s: %w", model.Ident(desiredIdx.Schema, name), err)
		}
		if desiredIdx.Concurrently {
			result.HasConcurrently = true
		}
		// A recreated index carries no comment, so the desired one is emitted
		// against nothing rather than against what the old index had.
		stmts := append([]string{stmt}, indexCommentStmts(nil, desiredIdx)...)
		if partitioned {
			result.PartitionedStmts = append(result.PartitionedStmts, stmts...)
		} else {
			result.Stmts = append(result.Stmts, stmts...)
		}
	}

	if partitioned {
		result.PartitionedStmts = append(result.PartitionedStmts, lateDrops...)
	} else {
		result.Stmts = append(result.Stmts, lateDrops...)
		result.LateDrops = lateDrops
	}

	return result, nil
}

// replacedIndexes maps each current index a desired index replaces through
// -- pista:replaces to that desired index. An index already gone is left
// out when its replacement exists, since the replacement has run.
func replacedIndexes(current, desired *orderedmap.Map[string, *model.Index]) (map[string]*model.Index, error) {
	var replaced map[string]*model.Index
	for name, idx := range desired.All() {
		if idx.Replaces == nil {
			continue
		}
		old := *idx.Replaces
		if desired.Has(old) {
			return nil, fmt.Errorf("index %s replaces %s, which the desired schema still declares", model.Ident(name), model.Ident(old))
		}
		if !current.Has(old) {
			if current.Has(name) {
				continue
			}
			return nil, fmt.Errorf("replaced index %s not found", model.Ident(old))
		}
		// A CREATE INDEX CONCURRENTLY that failed leaves the new index
		// invalid. Its definition matches, so it is not built again, and
		// dropping the old index would leave neither working. Under
		// --drop-invalid-index it is built again first.
		if cur, ok := current.GetOk(name); ok && cur.Invalid && !cur.DropInvalid {
			return nil, fmt.Errorf("cannot drop index %s: its replacement %s is invalid; drop %s and run again", model.Ident(old), model.Ident(name), model.Ident(name))
		}
		if replaced == nil {
			replaced = map[string]*model.Index{}
		}
		replaced[old] = idx
	}
	return replaced, nil
}

// indexCommentStmts returns the COMMENT ON INDEX the index needs to reach the
// desired comment, or nothing when the two already agree.
func indexCommentStmts(currentComment *string, desired *model.Index) []string {
	if equalPtr(currentComment, desired.Comment) {
		return nil
	}
	return []string{commentOnSQL("INDEX "+model.Ident(desired.Schema, desired.Name), desired.Comment)}
}

// dropIndexSQL builds a DROP INDEX statement, optionally with CONCURRENTLY
// set via the pg_query AST.
func dropIndexSQL(schema, name string, concurrently bool) (string, error) {
	base := "DROP INDEX " + model.Ident(schema, name)
	if !concurrently {
		return base + ";", nil
	}

	result, err := pg_query.Parse(base, pg_query.ParseDefault)
	if err != nil {
		return "", fmt.Errorf("failed to parse drop index statement: %w", err)
	}

	ds := result.Stmts[0].Stmt.GetDropStmt()
	if ds == nil {
		return "", fmt.Errorf("expected DropStmt for: %s", base)
	}

	ds.Concurrent = true

	deparsed, err := pg_query.Deparse(result)
	if err != nil {
		return "", fmt.Errorf("failed to deparse drop index statement: %w", err)
	}

	return deparsed + ";", nil
}

// createIndexSQL returns a CREATE INDEX statement with the CONCURRENTLY flag
// set via the pg_query AST when concurrently is true.
func createIndexSQL(def string, concurrently bool) (string, error) {
	if !concurrently {
		return def + ";", nil
	}

	result, err := pg_query.Parse(def, pg_query.ParseDefault)
	if err != nil {
		return "", fmt.Errorf("failed to parse index definition: %w", err)
	}

	is := result.Stmts[0].Stmt.GetIndexStmt()
	if is == nil {
		return "", fmt.Errorf("expected IndexStmt for: %s", def)
	}

	is.Concurrent = true

	deparsed, err := pg_query.Deparse(result)
	if err != nil {
		return "", fmt.Errorf("failed to deparse index definition: %w", err)
	}

	return deparsed + ";", nil
}

// foreignKeyChanges compares every foreign key present on both sides once.
// schema is the owning table's, which a bare reference may mean and which
// stands in for a key that carries no RefSchema.
func foreignKeyChanges(current, desired *orderedmap.Map[string, *model.ForeignKey], schema string) map[string]definitionChange {
	changes := make(map[string]definitionChange, desired.Len())
	for name, desiredFk := range desired.All() {
		currentFk, ok := current.GetOk(name)
		if !ok {
			continue
		}
		// A partition's copy of the parent's key changes with the parent and
		// takes no statement of its own. PostgreSQL rejects a DROP or an
		// ALTER CONSTRAINT on a copy, and every statement the parent's key
		// takes reaches it: the parent's DROP takes the copy with it, its ADD
		// puts a new copy back, and its ALTER CONSTRAINT and VALIDATE
		// CONSTRAINT recurse. A rename is the exception the diff still emits,
		// since a copy carries a name of its own.
		if currentFk.Inherited {
			changes[name] = definitionChange{}
			continue
		}
		sameDef, deferralOnly := compareFKDef(currentFk.Definition, desiredFk.Definition, fkRefSchema(currentFk, schema), fkRefSchema(desiredFk, schema), schema)
		change := newDefinitionChange(sameDef, currentFk.Validated, desiredFk.Validated)
		switch {
		case !deferralOnly:
		case currentFk.Validated && !desiredFk.Validated:
			// Nothing takes the validated flag away, so the key is added back
			// and the ADD carries the deferral clause with it.
		default:
			change.deferralOnly = true
			// The key stays, so a NOT VALID one the desired schema validates
			// takes VALIDATE CONSTRAINT next to the ALTER.
			change.validateOnly = !currentFk.Validated && desiredFk.Validated
		}
		changes[name] = change
	}
	return changes
}

// alterFKDeferralSQL renders the ALTER CONSTRAINT that moves a foreign key to
// the desired deferral mode. The clause is spelled the way
// pg_get_constraintdef prints it, and NOT DEFERRABLE clears both flags.
func alterFKDeferralSQL(fqtn, name string, deferrable, deferred bool) string {
	clause := "NOT DEFERRABLE"
	switch {
	case deferrable && deferred:
		clause = "DEFERRABLE INITIALLY DEFERRED"
	case deferrable:
		clause = "DEFERRABLE"
	}
	return "ALTER TABLE " + fqtn + " ALTER CONSTRAINT " + model.Ident(name) + " " + clause + ";"
}

// diffForeignKeys returns (dropStmts, addStmts, disallowed, error).
// Rename statements are included in addStmts (they depend on table renames being done first).
// Pure FK removals (FK absent from desired while the owning table stays) honor
// --allow-drop=foreign_key; FK drops emitted because the owning table is being
// dropped follow the table policy (handled in DiffTables).
func diffForeignKeys(fqtn, schema string, partitioned bool, current, desired *orderedmap.Map[string, *model.ForeignKey], dc DropChecker) (dropStmts, addStmts, disallowed []string, err error) {
	dc = normalizeDropChecker(dc)

	// Detect renames (renames go into addStmts since they may depend on table renames)
	current, renamedFrom, err := detectForeignKeyRenames(fqtn, current, desired)
	if err != nil {
		return nil, nil, nil, err
	}

	changes := foreignKeyChanges(current, desired, schema)

	// Determine which renamed FKs need recreation (drop+add) instead of just rename
	needsRecreation := map[string]bool{}
	for name := range renamedFrom {
		if ch := changes[name]; ch.changed && !ch.validateOnly && !ch.deferralOnly {
			needsRecreation[name] = true
		}
	}

	// The renames that stand follow the desired schema's order. One whose key
	// is being recreated is left out, since the ADD below already puts the new
	// name in place.
	for name := range desired.Keys() {
		oldName, renamed := renamedFrom[name]
		if !renamed || needsRecreation[name] {
			continue
		}
		addStmts = append(addStmts, renameConstraintSQL(fqtn, oldName, name))
	}

	// Drop removed or changed FKs. A NOT VALID -> validated key keeps its
	// definition, so it is left to VALIDATE CONSTRAINT below.
	fkAllowed := dc.IsDropAllowed("foreign_key")
	for name, currentFk := range current.All() {
		kept := desired.Has(name)
		ch := changes[name]
		if kept && (!ch.changed || ch.validateOnly || ch.deferralOnly) {
			continue
		}
		// A key the desired schema drops altogether reaches this with no entry
		// in changes, so the copy is tested here as well as above.
		if currentFk.Inherited {
			continue
		}
		dropName := name
		if oldName, renamed := renamedFrom[name]; renamed {
			dropName = oldName
		}
		drop := "ALTER TABLE " + fqtn + " DROP CONSTRAINT " + model.Ident(dropName) + ";"
		if !kept && !fkAllowed {
			disallowed = append(disallowed, "-- skipped: "+drop)
			continue
		}
		dropStmts = append(dropStmts, drop)
	}

	// Add new or changed FKs, or validate an existing NOT VALID one.
	for name, desiredFk := range desired.All() {
		exists := current.Has(name)
		ch := changes[name]
		if exists && !ch.changed {
			continue
		}
		if ch.deferralOnly || ch.validateOnly {
			// The key stays in place. Each statement settles one half, and a
			// change that needs both takes both.
			if ch.deferralOnly {
				addStmts = append(addStmts, alterFKDeferralSQL(fqtn, name, desiredFk.Deferrable, desiredFk.Deferred))
			}
			if ch.validateOnly {
				addStmts = append(addStmts, "ALTER TABLE "+fqtn+" VALIDATE CONSTRAINT "+model.Ident(name)+";")
			}
			continue
		}
		addStmts = append(addStmts, desiredFk.SQL(partitioned))
	}

	// A key added above has no comment yet.
	for name, desiredFk := range desired.All() {
		var currentComment *string
		if currentFk, ok := current.GetOk(name); ok {
			if ch := changes[name]; !ch.changed || ch.validateOnly || ch.deferralOnly {
				currentComment = currentFk.Comment
			}
		}
		if !equalPtr(currentComment, desiredFk.Comment) {
			addStmts = append(addStmts, constraintCommentSQL(fqtn, name, desiredFk.Comment))
		}
	}

	return dropStmts, addStmts, disallowed, nil
}

// withInheritedColumns returns a copy of a partition child whose column set
// also holds the inherited columns the desired definition never declares. Only
// columns carrying an explicit COMMENT ON COLUMN reach the desired side, so
// without the rest a dropped comment would compare against nothing and stay.
func withInheritedColumns(current, desired *model.Table) *model.Table {
	cols := orderedmap.New[string, *model.Column]()
	for name := range current.Columns.Keys() {
		if col, ok := desired.Columns.GetOk(name); ok {
			cols.Set(name, col)
		} else {
			cols.Set(name, &model.Column{Name: name})
		}
	}
	// A comment on a column the table does not have is kept so it still
	// reaches PostgreSQL and fails there rather than disappearing here.
	for name, col := range desired.Columns.All() {
		if !cols.Has(name) {
			cols.Set(name, col)
		}
	}
	clone := *desired
	clone.Columns = cols
	return &clone
}

func diffComments(current, desired *model.Table) []string {
	var stmts []string
	fqtn := desired.FQTN()

	// Table comment
	if !equalPtr(current.Comment, desired.Comment) {
		stmts = append(stmts, commentOnSQL("TABLE "+fqtn, desired.Comment))
	}

	// Column comments
	for name, desiredCol := range desired.Columns.All() {
		var currentComment *string
		if currentCol, ok := current.Columns.GetOk(name); ok {
			currentComment = currentCol.Comment
		}
		if !equalPtr(currentComment, desiredCol.Comment) {
			colIdent := fqtn + "." + model.Ident(name)
			stmts = append(stmts, commentOnSQL("COLUMN "+colIdent, desiredCol.Comment))
		}
	}

	return stmts
}

// parseIndexDef parses a CREATE INDEX statement and returns the parse
// result plus the embedded IndexStmt. Callers may mutate the IndexStmt
// (e.g. canonicalise sort/nulls, normalize sub-expressions) before
// re-deparsing the result.
func parseIndexDef(def string) (*pg_query.ParseResult, *pg_query.IndexStmt, error) {
	result, err := pg_query.Parse(def, pg_query.ParseDefault)
	if err != nil {
		return nil, nil, err
	}
	if len(result.Stmts) == 0 {
		return nil, nil, fmt.Errorf("unexpected parse result for index definition: %s", def)
	}
	is := result.Stmts[0].Stmt.GetIndexStmt()
	if is == nil {
		return nil, nil, fmt.Errorf("unexpected parse result for index definition: %s", def)
	}
	return result, is, nil
}

// normalizeIndexStmt applies the symmetric normalisations to an IndexStmt
// in place: clears the schema qualification (so unqualified and qualified
// table refs compare equal), canonicalises explicit ASC / NULLS LAST /
// NULLS FIRST defaults, and runs normalizeCheckExpr over each
// IndexElem.Expr (expression-index body) and the partial-index
// WhereClause so symmetric paren / text-cast / `IN`<->`ANY` differences
// don't surface as false diffs.
func normalizeIndexStmt(is *pg_query.IndexStmt) {
	if is == nil {
		return
	}
	if is.Relation != nil {
		is.Relation.Schemaname = ""
		// pg_get_indexdef writes ONLY for every index on a partitioned table,
		// however it was created, and never for one on another table.
		is.Relation.Inh = true
	}
	for _, p := range is.IndexParams {
		if ie := p.GetIndexElem(); ie != nil {
			normalizeIndexElem(ie)
		}
	}
	if is.WhereClause != nil {
		is.WhereClause = normalizeCheckExpr(is.WhereClause)
	}
	normalizeStorageParams(is.Options)
}

// normalizeIndexElem canonicalises one index element in place, for an index
// column and an exclusion element alike. An explicit ASC and the default sort
// order compare equal, so does the NULLS order that is the default for the
// chosen direction, and the expression takes the symmetric expression
// normalizations.
//
// The operator class and the collation lose their schema qualifier, which
// ruleutils (src/backend/utils/adt/ruleutils.c) writes only for a name off the
// search_path, and the class's options take the storage-parameter fold: they
// go through get_reloptions, the function that writes the WITH clause, so a
// value that does not read as an identifier comes back quoted. A file that
// qualified the class or wrote `siglen=32` for the catalog's `siglen='32'`
// re-created the index on every plan. Dropping the qualifier carries the
// tradeoff stripFuncSchema does.
//
// Which class and which collation the element names is left alone. PostgreSQL
// omits the class when it is the default for the column's type, so a file that
// writes it out still drifts; telling that from a real change means a lookup
// the diff does not thread. LIMITATIONS.md covers it. The collation is handled
// by dropColumnCollation, which needs the table's columns.
func normalizeIndexElem(ie *pg_query.IndexElem) {
	if ie.Ordering == pg_query.SortByDir_SORTBY_ASC {
		ie.Ordering = pg_query.SortByDir_SORTBY_DEFAULT
	}
	switch ie.Ordering {
	case pg_query.SortByDir_SORTBY_DEFAULT:
		if ie.NullsOrdering == pg_query.SortByNulls_SORTBY_NULLS_LAST {
			ie.NullsOrdering = pg_query.SortByNulls_SORTBY_NULLS_DEFAULT
		}
	case pg_query.SortByDir_SORTBY_DESC:
		if ie.NullsOrdering == pg_query.SortByNulls_SORTBY_NULLS_FIRST {
			ie.NullsOrdering = pg_query.SortByNulls_SORTBY_NULLS_DEFAULT
		}
	}
	ie.Collation = lastNamePart(ie.Collation)
	ie.Opclass = lastNamePart(ie.Opclass)
	normalizeStorageParams(ie.Opclassopts)
	if ie.Expr != nil {
		ie.Expr = normalizeCheckExpr(ie.Expr)
	}
}

// normalizeStorageParams canonicalises an index's WITH clause, and an operator
// class's option list, so the two spellings of one parameter compare equal.
// pg_get_indexdef quotes a value that does not read as an identifier,
// `fillfactor='80'`, while a file writes the number bare, so the two arrive as
// a String and an Integer node. The order is not part of the setting either,
// and the catalog keeps the one the parameters were created in. Without this
// an index carrying a parameter was dropped and recreated on every run.
//
// An integer is folded to its decimal string, and a fractional value to the
// digits the file wrote: a BRIN bloom class takes `false_positive_rate=0.05`,
// which parses as a Float. A bare word, `deduplicate_items=off`, parses as a
// single-name TypeName while the quoted spelling parses as a String, so the
// TypeName is folded to a String too.
func normalizeStorageParams(options []*pg_query.Node) {
	for _, o := range options {
		de := o.GetDefElem()
		if i := de.GetArg().GetInteger(); i != nil {
			sval := strconv.FormatInt(int64(i.Ival), 10)
			de.Arg = &pg_query.Node{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: sval}}}
		}
		if f := de.GetArg().GetFloat(); f != nil {
			de.Arg = &pg_query.Node{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: f.Fval}}}
		}
		if tn := de.GetArg().GetTypeName(); tn != nil && len(tn.Names) == 1 {
			if s := tn.Names[0].GetString_(); s != nil {
				de.Arg = &pg_query.Node{Node: &pg_query.Node_String_{String_: &pg_query.String{Sval: s.Sval}}}
			}
		}
	}
	// No index storage parameter has a namespace, unlike a table's toast.
	// ones, so the name alone orders them.
	slices.SortStableFunc(options, func(a, b *pg_query.Node) int {
		return cmp.Compare(a.GetDefElem().GetDefname(), b.GetDefElem().GetDefname())
	})
}

// dropColumnCollation removes the COLLATE clause from each desired element when
// the clause names the column's own collation. That is the collation the
// column declares, or "default" on a column of the default collation.
// pg_get_indexdef leaves such a clause out. Any other collation is a real
// choice and stays. An expression element has no column and is left alone.
func dropColumnCollation(is *pg_query.IndexStmt, columns *orderedmap.Map[string, *model.Column]) {
	if columns == nil {
		return
	}
	for _, p := range is.IndexParams {
		ie := p.GetIndexElem()
		if ie == nil || ie.Name == "" || len(ie.Collation) == 0 {
			continue
		}
		col, ok := columns.GetOk(ie.Name)
		if !ok {
			continue
		}
		if isDefaultCollation(ie.Collation) && hasDefaultCollation(col) ||
			col.Collation != nil && equalCollation(col.Collation, new(collationName(ie.Collation))) {
			ie.Collation = nil
		}
	}
}

// collationName writes a COLLATE clause's name in the form a column's
// collation is stored in, so that equalCollation can compare them.
func collationName(name []*pg_query.Node) string {
	parts := make([]string, len(name))
	for i, n := range name {
		parts[i] = model.Ident(n.GetString_().GetSval())
	}
	return strings.Join(parts, ".")
}

// defaultCollatedTypes are the built-in types whose own collation is the
// database default.
var defaultCollatedTypes = map[string]bool{
	"text":              true,
	"character varying": true,
	"character":         true,
	"bpchar":            true,
}

// hasDefaultCollation reports whether a column takes the default collation. A
// column without a COLLATE clause takes its type's collation, which is not
// always the default: name takes "C", and so does a domain declared with
// COLLATE "C". Only the types in defaultCollatedTypes and their arrays are
// known to take the default.
func hasDefaultCollation(col *model.Column) bool {
	if col.Collation != nil {
		return false
	}
	base, _, _ := strings.Cut(col.TypeName, "(")
	base, _, _ = strings.Cut(base, "[")
	return defaultCollatedTypes[base]
}

// isDefaultCollation reports whether a COLLATE name is the built-in default:
// "default" alone or qualified with pg_catalog. A "default" in another schema
// is a collation of its own.
func isDefaultCollation(name []*pg_query.Node) bool {
	if name[len(name)-1].GetString_().GetSval() != "default" {
		return false
	}
	return len(name) == 1 || len(name) == 2 && name[0].GetString_().GetSval() == "pg_catalog"
}

// alignIndexCasts asymmetrically strips current-side TypeCast wrappers at
// positions desired doesn't have a cast, inside the partial-index
// WhereClause and each expression-index IndexElem.Expr. Mirrors the
// pattern used by equalConstraintDef / equalDefault / equalSelectExpr.
func alignIndexCasts(desired, current *pg_query.IndexStmt) {
	if desired == nil || current == nil {
		return
	}
	if desired.WhereClause != nil && current.WhereClause != nil {
		current.WhereClause = alignCurrentCasts(desired.WhereClause, current.WhereClause)
	}
	if len(desired.IndexParams) != len(current.IndexParams) {
		return
	}
	for i := range desired.IndexParams {
		dIe := desired.IndexParams[i].GetIndexElem()
		cIe := current.IndexParams[i].GetIndexElem()
		if dIe == nil || cIe == nil || dIe.Expr == nil || cIe.Expr == nil {
			continue
		}
		cIe.Expr = alignCurrentCasts(dIe.Expr, cIe.Expr)
	}
}

// equalIndexDef compares two CREATE INDEX definitions by parsing both
// sides, canonicalising sort / nulls / schema, normalising sub-expression
// formatting (parens, text-like casts, `IN`<->`= ANY(ARRAY[...])`), and
// stripping any current-only TypeCast in the partial-index WhereClause
// and expression-index IndexElem.Expr (with Sval->numeric coercion when
// the desired side is a bare numeric A_Const); same pipeline as
// equalConstraintDef.
//
// columns are the table's, which dropColumnCollation needs. nil columns fold
// nothing.
func equalIndexDef(current, desired string, columns *orderedmap.Map[string, *model.Column]) bool {
	if current == desired {
		return true
	}
	curResult, curIS, parseErrCur := parseIndexDef(current)
	desResult, desIS, parseErrDes := parseIndexDef(desired)
	if parseErrCur != nil || parseErrDes != nil {
		return false
	}
	dropColumnCollation(desIS, columns)
	normalizeIndexStmt(curIS)
	normalizeIndexStmt(desIS)
	alignIndexCasts(desIS, curIS)
	curStr, deparseErrCur := pg_query.Deparse(curResult)
	desStr, deparseErrDes := pg_query.Deparse(desResult)
	return deparseErrCur == nil && deparseErrDes == nil && curStr == desStr
}

// parseFKDef parses a FK constraint definition string into a pg_query Constraint node.
func parseFKDef(def string) (*pg_query.Constraint, error) {
	sql := "ALTER TABLE _t ADD CONSTRAINT _c " + def
	result, err := pg_query.Parse(sql, pg_query.ParseDefault)
	if err != nil {
		return nil, err
	}
	as := result.Stmts[0].Stmt.GetAlterTableStmt()
	if as == nil {
		return nil, fmt.Errorf("unexpected parse result for FK definition: %s", def)
	}
	cmd := as.Cmds[0].GetAlterTableCmd()
	if cmd == nil {
		return nil, fmt.Errorf("unexpected parse result for FK definition: %s", def)
	}
	con := cmd.Def.GetConstraint()
	if con == nil {
		return nil, fmt.Errorf("unexpected parse result for FK definition: %s", def)
	}
	return con, nil
}

// fkRefSchema returns the schema of the table a foreign key references, or
// schema when the key does not carry one.
func fkRefSchema(fk *model.ForeignKey, schema string) string {
	if fk.RefSchema != nil {
		return *fk.RefSchema
	}
	return schema
}

// isBareFKRef reports that a FK constraint node names the referenced table
// without a schema.
func isBareFKRef(con *pg_query.Constraint) bool {
	return con.Pktable != nil && con.Pktable.Schemaname == ""
}

// compareFKDef compares two FK constraint definitions by their parse trees, so
// that formatting differences do not cause false diffs. refSchemaA and
// refSchemaB are the schemas each side's referenced table is in, and schema is
// the owning table's.
//
// The catalog leaves the schema out of a reference the search_path reaches.
// When one side leaves it out and the other does not, the bare side matches
// if the other names the bare side's RefSchema, which is exact for the
// catalog, or the owning table's schema, which is what a hand-written bare
// name usually means. When both leave it out, both resolve through the
// search_path and are compared as written: the parser puts a bare name in the
// first target schema, which need not be where the search_path lands.
//
// deferralOnly reports that the deferral clause is the only thing between the
// two, which routes the change to ALTER CONSTRAINT rather than a drop and an
// add that rescans the table.
func compareFKDef(a, b, refSchemaA, refSchemaB, schema string) (equal, deferralOnly bool) {
	nodeA, errA := parseFKDef(a)
	nodeB, errB := parseFKDef(b)
	if errA != nil || errB != nil {
		return a == b, false
	}
	bareA, bareB := isBareFKRef(nodeA), isBareFKRef(nodeB)
	if bareA == bareB {
		return compareFKNodes(nodeA, nodeB)
	}
	bare, refSchema := nodeA, refSchemaA
	if bareB {
		bare, refSchema = nodeB, refSchemaB
	}
	bare.Pktable.Schemaname = refSchema
	if equal, deferralOnly = compareFKNodes(nodeA, nodeB); equal {
		return true, false
	}
	bare.Pktable.Schemaname = schema
	equal, ownDeferralOnly := compareFKNodes(nodeA, nodeB)
	return equal, !equal && (deferralOnly || ownDeferralOnly)
}

// compareFKNodes is compareFKDef on two parsed definitions.
func compareFKNodes(nodeA, nodeB *pg_query.Constraint) (equal, deferralOnly bool) {
	if proto.Equal(nodeA, nodeB) {
		return true, false
	}
	strippedA := proto.Clone(nodeA).(*pg_query.Constraint)
	strippedB := proto.Clone(nodeB).(*pg_query.Constraint)
	for _, c := range []*pg_query.Constraint{strippedA, strippedB} {
		c.Deferrable = false
		c.Initdeferred = false
	}
	return false, proto.Equal(strippedA, strippedB)
}

// serialBaseTypes maps serial type names to their base types.
var serialBaseTypes = map[string]string{
	"serial":      "integer",
	"bigserial":   "bigint",
	"smallserial": "smallint",
}

// EqualTypeName reports whether two type names name the same type, the way
// the column diff compares them. schema is the schema of the object that
// holds the type.
func EqualTypeName(a, b, schema string) bool {
	return equalTypeName(a, b, schema)
}

// equalTypeName compares two type names, treating serial types as equal to their base types.
func equalTypeName(a, b, schema string) bool {
	a = foldTypeMod(model.StripTypeSchema(a, schema))
	b = foldTypeMod(model.StripTypeSchema(b, schema))
	if a == b {
		return true
	}
	return alterTypeName(a) == alterTypeName(b)
}

// foldTypeMod lowercases a type name's modifier, leaving the type name itself
// alone. PostgreSQL downcases an unquoted keyword in a modifier as it parses
// the DDL, while format_type prints the modifier the way the type writes it
// back, which need not be lower case: a column declared
// `geometry(Polygon,4326)` reads back from the catalog with the capital P that
// PostGIS gives it, and the desired side of the same declaration reaches the
// diff as `geometry(polygon,4326)`. The type name is left as it is, since it
// is case-sensitive when quoted.
func foldTypeMod(typeName string) string {
	i := strings.Index(typeName, "(")
	if i < 0 {
		return typeName
	}
	return typeName[:i] + strings.ToLower(typeName[i:])
}

// schemaOf returns the schema component of a canonical "schema.name"
// identifier, preserving quoting. It returns "" when there is no top-level dot.
func schemaOf(fqtn string) string {
	inQuote := false
	for i := 0; i < len(fqtn); i++ {
		switch fqtn[i] {
		case '"':
			inQuote = !inQuote
		case '.':
			if !inQuote {
				return fqtn[:i]
			}
		}
	}
	return ""
}

// equalDefault compares two default expressions (current, desired) by
// parsing both, normalising AST-level differences introduced by
// pg_get_expr, and comparing the canonical deparsed forms.
//
// The handling has three layers:
//  1. A top-level cast on a literal is stripped on both sides; pg_get_expr
//     spells a literal with its type, while users routinely omit it; users
//     who *do* write an explicit cast (`DEFAULT 0::integer`) also need to
//     match a DB form that PG happened to store natively (`0`), so neither
//     side keeps the wrapper. When the stripped Sval parses as a number and
//     the peer side is a numeric A_Const, the Sval is coerced to Ival / Fval
//     so the two deparse identically. A top-level cast on an expression is
//     compared instead, as the comment in the body describes.
//  2. normalizeCheckExpr handles symmetric text-like cast strip, paren
//     cleanup, and `= ANY(ARRAY[...])` <-> `IN (...)` on both sides.
//  3. alignCurrentCasts handles the inner asymmetric strip (current has
//     `TypeCast` at a position desired doesn't) for expressions like
//     `now() - '18 years'::interval` where the cast is nested under an
//     A_Expr rather than at the top.
func equalDefault(current, desired *string) bool {
	if current == nil || desired == nil {
		return current == desired || current == nil && isNullDefault(*desired)
	}
	if *current == *desired {
		return true
	}
	curResult, curTarget, parseErrCur := pgast.ParseExpr(*current)
	desResult, desTarget, parseErrDes := pgast.ParseExpr(*desired)
	if parseErrCur != nil || parseErrDes != nil {
		return false
	}
	// The catalog writes a literal with its type, so a cast on a literal is
	// stripped. It keeps a cast on an expression only when the cast was
	// written and changes something, so such a cast is compared, and one the
	// desired side drops is a change. It drops a cast that changes nothing,
	// such as now()::timestamptz, so a desired cast it lacks is stripped.
	curCast := expressionCast(curTarget.Val)
	desCast := expressionCast(desTarget.Val)
	switch {
	case curCast != nil && desCast != nil:
		unqualifyType(curCast.TypeName)
		unqualifyType(desCast.TypeName)
		// normalizeCheckExpr strips a text-like cast, so a cast to text on
		// one side only is a change it would hide.
		if isStrippedTextCast(curCast.TypeName) != isStrippedTextCast(desCast.TypeName) {
			return false
		}
	case curCast != nil && desTarget.Val.GetTypeCast() == nil:
		return false
	case desCast != nil && curTarget.Val.GetTypeCast() == nil:
		desTarget.Val = desCast.Arg
	default:
		curTarget.Val = stripDefaultTopLevelCast(curTarget.Val, desTarget.Val)
		desTarget.Val = stripDefaultTopLevelCast(desTarget.Val, curTarget.Val)
	}
	curTarget.Val = normalizeCheckExpr(curTarget.Val)
	desTarget.Val = normalizeCheckExpr(desTarget.Val)
	curTarget.Val = alignCurrentCasts(desTarget.Val, curTarget.Val)
	curStr, deparseErrCur := pg_query.Deparse(curResult)
	desStr, deparseErrDes := pg_query.Deparse(desResult)
	return deparseErrCur == nil && deparseErrDes == nil && curStr == desStr
}

// isNullDefault reports whether def is a NULL constant, cast or not.
// PostgreSQL stores no default for one when it needs no coercion to the
// column's type, so it matches a column without a default.
func isNullDefault(def string) bool {
	_, target, err := pgast.ParseExpr(def)
	if err != nil {
		return false
	}
	n := target.Val
	if tc := n.GetTypeCast(); tc != nil {
		n = tc.Arg
	}
	return isNullConst(n)
}

// EqualDefault reports whether two column defaults are the same expression,
// the way the column diff compares them.
func EqualDefault(current, desired *string) bool {
	return equalDefault(current, desired)
}

// expressionCast returns node's TypeCast when it casts something other than a
// literal, and nil otherwise.
func expressionCast(node *pg_query.Node) *pg_query.TypeCast {
	tc := node.GetTypeCast()
	if tc == nil || tc.Arg == nil || tc.Arg.GetAConst() != nil {
		return nil
	}
	return tc
}

// unqualifyType drops the schema qualifier from tn, as stripFuncSchema does
// for a function name. The parser qualifies a type spelled as SQL keywords,
// `timestamp with time zone`, with pg_catalog and leaves its internal name,
// `timestamptz`, as written, and pg_get_expr leaves out a schema on the
// search_path. A type moved between two schemas produces no diff.
func unqualifyType(tn *pg_query.TypeName) {
	if tn != nil {
		tn.Names = lastNamePart(tn.Names)
	}
}

// stripDefaultTopLevelCast removes a top-level TypeCast wrapper from node,
// optionally coercing the resulting Sval back to a numeric A_Const when
// the cast is on a numeric type and peer is itself a numeric (non-string)
// A_Const. Used by equalDefault to keep `DEFAULT 0::integer` == `DEFAULT 0`
// even when the value form on each side parses to a different A_Const
// kind (Sval vs Ival).
func stripDefaultTopLevelCast(node, peer *pg_query.Node) *pg_query.Node {
	if node == nil {
		return node
	}
	tc := node.GetTypeCast()
	if tc == nil || tc.Arg == nil {
		return node
	}
	arg := tc.Arg
	if isNumericTypeName(tc.TypeName) && peerIsNumericAtTopLevel(peer) {
		if sv := arg.GetAConst().GetSval(); sv != nil {
			if numeric := numericAConstFromString(sv.Sval); numeric != nil {
				arg = numeric
			}
		}
	}
	return arg
}
