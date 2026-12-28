package pistachio

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/catalog"
	"github.com/winebarrel/pistachio/diff"
	"github.com/winebarrel/pistachio/dsql"
	"github.com/winebarrel/pistachio/model"
	"github.com/winebarrel/pistachio/parser"
	"github.com/winebarrel/pistachio/toposort"
)

// diffAllOptions holds the common options for diffAll.
type diffAllOptions struct {
	FilterOptions
	DropPolicy
	Desired                  *desiredInput
	DisableIndexConcurrently bool
	ForceIndexConcurrently   bool
	CreateIndexBeforeDrop    bool
	DropInvalidIndex         bool
	BulkAlter                bool
	NotNullViaCheck          bool
	NotNullViaNotValid       bool
	// SearchPath lists the schemas a type or sequence name without a schema on
	// the current side is looked up in.
	SearchPath []string
	// ServerVersion is the major version of the server the current side was
	// read from. Diff reads no server and leaves it 0, which checks nothing.
	ServerVersion    int
	AssumeValidated  bool
	EvaluateLiterals bool
	// StateHash asks for the hash of the current side the diff read. Only a
	// run that writes a plan file needs it, so every other run pays nothing
	// for the extra encoding.
	StateHash bool
	// printLiterals is set by diffAll when EvaluateLiterals is on. Diff has
	// no server to ask, so it leaves this nil.
	printLiterals literalPrinter
}

// desiredInput is what a run reads from the file system: the parsed desired
// schema and the pre-SQL that goes with it.
type desiredInput struct {
	schema             *parser.ParseResult
	preSQL             string
	concurrentlyPreSQL string
}

// loadDesiredInput reads and parses every file a diff needs. Plan and Apply
// call it before they connect, so a missing file, a syntax error or a
// duplicate name is reported without a database, and an exclusive apply does
// not take its lock before it can read its own input.
func (client *Client) loadDesiredInput(
	files []string, allowedMeta []parser.MetaKey,
	preSQL, preSQLFile string,
	concurrentlyPreSQL, concurrentlyPreSQLFile string,
) (*desiredInput, error) {
	// Not wrapped: the parser's message already names the file.
	var schema *parser.ParseResult
	var err error
	if client.Engine.isDSQL() {
		schema, err = parseStrippingAsync(files, client.Schemas[0], allowedMeta...)
	} else {
		schema, err = parser.ParseSQLFilesWithSchema(files, client.Schemas[0], allowedMeta...)
	}
	if err != nil {
		return nil, err
	}

	resolvedPreSQL, err := resolvePreSQL(preSQL, preSQLFile)
	if err != nil {
		return nil, err
	}

	resolvedConcurrentlyPreSQL, err := resolveConcurrentlyPreSQL(concurrentlyPreSQL, concurrentlyPreSQLFile)
	if err != nil {
		return nil, err
	}

	return &desiredInput{
		schema:             schema,
		preSQL:             resolvedPreSQL,
		concurrentlyPreSQL: resolvedConcurrentlyPreSQL,
	}, nil
}

// diffAllResult holds the result of diffAll.
type diffAllResult struct {
	Stmts                []string
	DisallowedDrops      []string
	Ignored              []string
	PreSQL               string
	ConcurrentlyPreSQL   string
	Count                ObjectCount
	ExecuteStmts         []*parser.ExecuteStmt
	HasConcurrentlyIndex bool
	// HasNotNullViaCheck is set when the statements add NOT NULL through a
	// CHECK constraint, which does its work only outside a transaction.
	HasNotNullViaCheck bool
	// HasNotNullViaNotValid is set when the statements add NOT NULL through a
	// NOT NULL constraint added NOT VALID, which does its work only outside a
	// transaction.
	HasNotNullViaNotValid bool
	// CurrentTables is every table the catalog read, before the filters, and
	// DesiredTables and DesiredDomains the desired side after them. --explain
	// reads the current side for the tables the statements touch, including a
	// partition a filter left out, and the desired side for the rename
	// directives and the domain constraints.
	CurrentTables  *orderedmap.Map[string, *model.Table]
	DesiredTables  *orderedmap.Map[string, *model.Table]
	DesiredDomains *orderedmap.Map[string, *model.Domain]
	// Current and Desired are the two sides the diff compared, after the
	// filters. A plan rule reads them for what a statement does not say: the
	// table of an index a DROP INDEX names, and which kind of type a DROP TYPE
	// drops.
	Current, Desired *schemaObjects
	// RefuseDirectives holds, per desired table, the kinds
	// -- pista:refuse-hazard gives it. It is read before the filters.
	RefuseDirectives map[string]hazardSet
	// DroppedViews names the views and materialized views the statements
	// drop, for the dependent check diffAll makes against the catalog. Diff
	// reads no catalog and leaves it alone.
	DroppedViews []string
	// RetypedColumns lists the columns the statements retype, for the same
	// check.
	RetypedColumns []diff.RetypedColumn
	// DroppedConstraints (<table>.<constraint>), DroppedIndexes and
	// DroppedForeignKeys name what the statements drop, for the same check.
	DroppedConstraints []droppedObject
	DroppedIndexes     []droppedObject
	DroppedForeignKeys []string
	// RecreatedRoutines lists the current routines the statements drop and
	// create again.
	RecreatedRoutines []*model.Routine
	// DroppedAtomicRoutines names the routines with a SQL-standard body the
	// statements drop, in the form a dependent is named. They are dropped
	// with the views, so they block none of the checks either.
	DroppedAtomicRoutines []string
	// StateHash fingerprints the current side the statements were computed
	// against. Empty unless the run asked for it.
	StateHash string
	// IgnoredObjects names what the desired schema marked -- pista:ignore, by
	// the key the current side holds it under. Ignored is the same list as the
	// comments the output carries; the plan file records these so apply-from
	// can drop them from its read before it hashes it.
	IgnoredObjects []string
	// InvalidIndexes warns about each managed index whose build failed or
	// has not finished.
	InvalidIndexes []string
}

// ignoredObjectComments renders the -- ignored: line of each name. plan writes
// them from the diff and apply-from from the plan file, so both spell it the
// same way.
func ignoredObjectComments(names []string) []string {
	comments := make([]string, len(names))
	for i, name := range names {
		comments[i] = "-- ignored: " + name
	}
	return comments
}

// schemaObjects holds one side of a diff: one map per object kind. On the
// current side diffAll reads it from the system catalogs and Diff fills it
// from a parsed schema file; the desired side comes from the desired schema,
// filtered.
//
// The two sides have the same shape, so a call that takes them as maps takes
// fourteen of them, seven pairs a reader counts out by position. The struct
// names each side instead.
type schemaObjects struct {
	Tables         *orderedmap.Map[string, *model.Table]
	Views          *orderedmap.Map[string, *model.View]
	Enums          *orderedmap.Map[string, *model.Enum]
	Domains        *orderedmap.Map[string, *model.Domain]
	CompositeTypes *orderedmap.Map[string, *model.CompositeType]
	Sequences      *orderedmap.Map[string, *model.Sequence]
	Routines       *orderedmap.Map[string, *model.Routine]
}

// objectDiffs holds what one diff produced, one result per object kind.
type objectDiffs struct {
	Tables         *diff.TableDiffResult
	Views          *diff.ViewDiffResult
	Enums          *diff.EnumDiffResult
	Domains        *diff.DomainDiffResult
	CompositeTypes *diff.CompositeTypeDiffResult
	Sequences      *diff.SequenceDiffResult
	Routines       *diff.RoutineDiffResult
}

// diffAll performs the common catalog fetch, parse, diff, and statement
// ordering logic shared by Plan and Apply.
func (client *Client) diffAll(ctx context.Context, conn *pgx.Conn, options *diffAllOptions) (*diffAllResult, error) {
	cat, err := catalog.NewCatalog(conn, client.Schemas)
	if err != nil {
		return nil, fmt.Errorf("failed to create catalog: %w", err)
	}

	current, err := readCurrent(ctx, cat, &options.FilterOptions)
	if err != nil {
		return nil, err
	}

	if options.EvaluateLiterals {
		options.printLiterals = func(exprs []string) map[string]string {
			return printLiterals(ctx, conn, exprs)
		}
	}

	options.SearchPath = splitSearchPath(client.searchPath())
	result, err := client.diffObjects(current, options)
	if err != nil {
		return nil, err
	}

	// Only a plan that drops a view pays for the dependent read, so the
	// common run makes no extra query.
	if len(result.DroppedViews) > 0 {
		if err := checkViewDependents(ctx, cat, result.DroppedViews, result.earlyDrops()); err != nil {
			return nil, err
		}
	}
	if len(result.RetypedColumns) > 0 {
		if err := checkColumnDependents(ctx, cat, result.RetypedColumns, result.earlyDrops()); err != nil {
			return nil, err
		}
	}
	if len(result.DroppedConstraints) > 0 || len(result.DroppedIndexes) > 0 {
		if err := checkKeyDependents(ctx, cat, result); err != nil {
			return nil, err
		}
	}
	if len(result.RecreatedRoutines) > 0 {
		if err := checkRoutineDependents(ctx, cat, result.RecreatedRoutines, result.earlyDrops()); err != nil {
			return nil, err
		}
	}

	return result, nil
}

// readCurrent reads every object kind the diff compares out of the system
// catalogs. apply-from reads the same way for its state hash, so the two see
// one schema rather than two readings of it.
func readCurrent(ctx context.Context, cat *catalog.Catalog, filter *FilterOptions) (*schemaObjects, error) {
	current := &schemaObjects{}
	var err error

	current.Tables, err = cat.Tables(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch tables: %w", err)
	}

	current.Views, err = cat.Views(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch views: %w", err)
	}

	current.Enums, err = cat.Enums(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch enums: %w", err)
	}

	current.Domains, err = cat.Domains(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch domains: %w", err)
	}

	current.CompositeTypes, err = cat.CompositeTypes(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch composite types: %w", err)
	}

	current.Sequences, err = cat.Sequences(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch sequences: %w", err)
	}

	// pg_proc is read only when --manage-routine asked for it. Skipping the
	// query keeps the extra round trip off every other run.
	current.Routines = orderedmap.New[string, *model.Routine]()
	if filter.ManageRoutine {
		current.Routines, err = cat.Routines(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to fetch routines: %w", err)
		}
	}

	return current, nil
}

// count reports how many objects of each kind a run inspected, for the line
// plan and apply write above their output. The routine slot is left out
// unless routines are managed, so the line reads as it did before they were.
func (o *schemaObjects) count(schemas []string, manageRoutine bool) ObjectCount {
	count := ObjectCount{
		Schemas:        schemas,
		Tables:         o.Tables.Len(),
		Views:          o.Views.Len(),
		Enums:          o.Enums.Len(),
		Domains:        o.Domains.Len(),
		CompositeTypes: o.CompositeTypes.Len(),
		Sequences:      o.Sequences.Len(),
	}
	if manageRoutine {
		n := o.Routines.Len()
		count.Routines = &n
	}
	return count
}

// diffObjects diffs the desired schema against an already-loaded current side
// and orders the statements. diffAll hands it the catalog's view of the
// database; Diff hands it a parsed schema file.
func (client *Client) diffObjects(current *schemaObjects, options *diffAllOptions) (*diffAllResult, error) {
	currentTables := current.Tables

	desired := options.Desired.schema

	filterDesiredBySchemas(desired, client.Schemas, client.SchemaMap)

	narrowed := options.currentSide(current)
	filteredTables := narrowed.Tables
	filteredViews := narrowed.Views
	filteredEnums := narrowed.Enums
	filteredDomains := narrowed.Domains
	filteredCompositeTypes := narrowed.CompositeTypes
	filteredSequences := narrowed.Sequences
	filteredRoutines := narrowed.Routines

	desiredEnums := options.filterEnums(client.reverseRemapEnumSchemas(desired.Enums))
	desiredDomains := options.filterDomains(client.reverseRemapDomainSchemas(desired.Domains))
	desiredCompositeTypes := options.filterCompositeTypes(client.reverseRemapCompositeTypeSchemas(desired.CompositeTypes))
	// The directives are read before the filters, so a partition takes the
	// directive of a parent a filter leaves out, and a statement on the
	// parent is refused by the directive of a partition left out.
	remappedTables := client.reverseRemapTableSchemas(desired.Tables)
	refuse := refuseDirectives(remappedTables)
	desiredTables := options.filterTables(remappedTables)
	desiredViews := options.filterViews(client.reverseRemapViewSchemas(desired.Views))
	desiredSequences := options.filterSequences(client.reverseRemapSequenceSchemas(desired.Sequences))
	desiredRoutines := options.filterRoutines(client.reverseRemapRoutineSchemas(desired.Routines))

	// Objects marked -- pista:ignore are unmanaged: drop them from both the
	// desired and current sides so no create, alter, or drop is generated.
	// Their FQNs are surfaced as -- ignored: comments.
	ignored := slices.Concat(
		removeIgnored(desiredTables, filteredTables, func(t *model.Table) bool { return t.Ignore }),
		removeIgnored(desiredViews, filteredViews, func(v *model.View) bool { return v.Ignore }),
		removeIgnored(desiredEnums, filteredEnums, func(e *model.Enum) bool { return e.Ignore }),
		removeIgnored(desiredDomains, filteredDomains, func(d *model.Domain) bool { return d.Ignore }),
		removeIgnored(desiredCompositeTypes, filteredCompositeTypes, func(ct *model.CompositeType) bool { return ct.Ignore }),
		removeIgnored(desiredSequences, filteredSequences, func(s *model.Sequence) bool { return s.Ignore }),
		removeIgnored(desiredRoutines, filteredRoutines, func(r *model.Routine) bool { return r.Ignore }),
	)
	slices.Sort(ignored)

	// Hashed here: after removeIgnored, so an object the desired schema
	// ignores is out of it, and before the transforms below, which reach into
	// the current side too (--assume-validated, --force-index-concurrently).
	// The plan file records the ignored names, and apply-from drops them from
	// its own read before hashing, so the two see the same objects.
	var currentStateHash string
	if options.StateHash {
		var err error
		if currentStateHash, err = narrowed.stateHash(); err != nil {
			return nil, err
		}
	}

	count := narrowed.count(client.Schemas, options.ManageRoutine)

	// The current side is cleared by currentSide, above, so that the state
	// hash reads what the diff compares.
	if !options.ManageStorageParam {
		clearStorageParams(desiredTables)
		clearMatViewStorageParams(desiredViews)
	}

	switch {
	case options.DisableIndexConcurrently:
		// The current side is cleared too. The catalog never sets the flag,
		// so this is a no-op for plan and apply, but Diff parses the current
		// side from a file, where a -- pista:concurrently would otherwise
		// reach a pure drop.
		setConcurrentlyDirectives(filteredTables, filteredViews, false)
		setConcurrentlyDirectives(desiredTables, desiredViews, false)
	case options.ForceIndexConcurrently:
		// The current side is set too so that a pure DROP INDEX (index absent
		// from desired) picks up the flag, since catalog-derived indexes don't
		// carry the directive.
		setConcurrentlyDirectives(filteredTables, filteredViews, true)
		setConcurrentlyDirectives(desiredTables, desiredViews, true)
	}

	if options.CreateIndexBeforeDrop {
		setDropAfterCreate(filteredTables, filteredViews, desiredTables)
	}

	if options.DropInvalidIndex {
		setDropInvalid(filteredTables, filteredViews)
	}

	if err := setNotNullRoute(desiredTables, options); err != nil {
		return nil, err
	}

	if options.AssumeValidated {
		assumeValidatedConstraints(filteredTables, desiredTables, filteredDomains, desiredDomains)
	}

	// After the state hash, which apply-from takes over a read it does not
	// normalize.
	if client.Engine.isDSQL() {
		dsql.NormalizeCurrent(filteredTables)
		dsql.NormalizeDesired(desiredTables)
	}

	// This runs after the state hash, which must depend on the database only.
	// A sequence it adds back for a drop goes through the same filters and
	// ignore list as the rest.
	ignoredSet := nameSet(ignored)
	admit := func(seqs *orderedmap.Map[string, *model.Sequence]) *orderedmap.Map[string, *model.Sequence] {
		return options.filterSequences(seqs).Filter(func(k string, _ *model.Sequence) bool { return !ignoredSet[k] })
	}
	var detached map[columnRef]bool
	filteredSequences, desiredSequences, detached = reconcileOwnedSequences(filteredSequences, desiredSequences, filteredTables, desiredTables, admit)
	filteredTables = withoutSerialSequence(filteredTables, detached)

	// The Diff* functions below read the current side with renamed types and
	// sequences carried into their references. orderStatements keeps the
	// catalog's names, which the drop order of the current side is built on.
	diffTables, diffDomains, diffCompositeTypes := filteredTables, filteredDomains, filteredCompositeTypes
	refs := &referenceRenames{
		types: slices.Concat(
			collectRenames(filteredEnums, desiredEnums, func(e *model.Enum) (string, string, *string) { return e.Schema, e.Name, e.RenameFrom }),
			collectRenames(filteredDomains, desiredDomains, func(d *model.Domain) (string, string, *string) { return d.Schema, d.Name, d.RenameFrom }),
			collectRenames(filteredCompositeTypes, desiredCompositeTypes, func(ct *model.CompositeType) (string, string, *string) {
				return ct.Schema, ct.Name, ct.RenameFrom
			}),
		),
		sequences:  collectRenames(filteredSequences, desiredSequences, func(s *model.Sequence) (string, string, *string) { return s.Schema, s.Name, s.RenameFrom }),
		searchPath: options.SearchPath,
	}
	if len(refs.types) > 0 || len(refs.sequences) > 0 {
		diffTables = refs.applyTables(filteredTables)
		diffDomains = refs.applyDomains(filteredDomains)
		diffCompositeTypes = refs.applyCompositeTypes(filteredCompositeTypes)
	}

	if options.IsDropAllowed("enum") {
		diffTables = newDroppedEnums(filteredEnums, desiredEnums, refs).markDefaults(diffTables)
	}

	if options.printLiterals != nil {
		diffTables, diffDomains = evaluateLiterals(options.printLiterals, diffTables, desiredTables, diffDomains, desiredDomains)
	}

	enumDiff, err := diff.DiffEnums(filteredEnums, desiredEnums, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff enums: %w", err)
	}

	sequenceDiff, err := diff.DiffSequences(filteredSequences, desiredSequences, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff sequences: %w", err)
	}
	if options.IsDropAllowed("column") {
		sequenceDiff.DisownStmts = append(sequenceDiff.DisownStmts,
			detachMovedSequences(filteredSequences, desiredSequences, filteredTables, desiredTables)...)
	}

	domainDiff, err := diff.DiffDomains(diffDomains, desiredDomains, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff domains: %w", err)
	}

	compositeTypeDiff, err := diff.DiffCompositeTypes(diffCompositeTypes, desiredCompositeTypes, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff composite types: %w", err)
	}

	tableDiff, err := diff.DiffTables(diffTables, desiredTables, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff tables: %w", err)
	}
	const setExpressionMinVersion = 17
	if cols := tableDiff.ExpressionChangedColumns; len(cols) > 0 && options.ServerVersion > 0 && options.ServerVersion < setExpressionMinVersion {
		return nil, fmt.Errorf("column %s: changing a GENERATED expression requires PostgreSQL %d or later (the server is %d)",
			cols[0], setExpressionMinVersion, options.ServerVersion)
	}
	// Read before --bulk-alter merges the statements. A check or a not-null
	// constraint has nothing depending on it, so its drop is left out.
	tableRenames, indexRenames := renamedTablesAndIndexes(diffTables, desiredTables)
	droppedConstraintNames, droppedIndexNames := droppedKeys(tableDiff.Stmts, func(table, name string) bool {
		keep := true
		if t, ok := diffTables.GetOk(renamedFrom(tableRenames, table)); ok {
			if con, ok := t.Constraints.GetOk(name); ok {
				keep = !con.Type.IsCheckConstraint() && !con.Type.IsNotNullConstraint()
			}
		}
		return keep
	})
	var droppedConstraints, droppedIndexes []droppedObject
	for _, k := range droppedConstraintNames {
		table, name := splitConstraintKey(k)
		droppedConstraints = append(droppedConstraints, droppedObject{Name: k, Current: renamedFrom(tableRenames, table) + "." + name})
	}
	for _, k := range droppedIndexNames {
		droppedIndexes = append(droppedIndexes, droppedObject{Name: k, Current: renamedFrom(indexRenames, k)})
	}
	droppedForeignKeys, _ := droppedKeys(tableDiff.FKDropStmts, nil)

	// --bulk-alter merges every table; the -- pista:bulk-alter directive
	// opts in individual tables.
	bulkAlterTables := make(map[string]bool)
	for t := range desiredTables.Values() {
		if t.BulkAlter {
			bulkAlterTables[t.FQTN()] = true
		}
	}
	if client.Engine.isDSQL() {
		if len(bulkAlterTables) > 0 {
			return nil, errors.New("-- pista:bulk-alter cannot be used with --engine dsql")
		}
		if len(refuse) > 0 {
			return nil, errors.New("-- pista:refuse-hazard cannot be used with --engine dsql")
		}
		tableDiff.Stmts = dsql.Split(tableDiff.Stmts)
	}
	if options.BulkAlter || len(bulkAlterTables) > 0 {
		tableDiff.Stmts = mergeAlterTable(tableDiff.Stmts, func(fqtn string) bool {
			return options.BulkAlter || bulkAlterTables[fqtn]
		}, tableDiff.StandaloneStmts)
	}

	viewDiff, err := diff.DiffViews(filteredViews, desiredViews, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff views: %w", err)
	}

	routineDiff, err := diff.DiffRoutines(filteredRoutines, desiredRoutines, &options.DropPolicy)
	if err != nil {
		return nil, fmt.Errorf("failed to diff routines: %w", err)
	}

	desiredObjects := &schemaObjects{
		Tables:         desiredTables,
		Views:          desiredViews,
		Enums:          desiredEnums,
		Domains:        desiredDomains,
		CompositeTypes: desiredCompositeTypes,
		Sequences:      desiredSequences,
		Routines:       desiredRoutines,
	}
	stmts := orderStatements(
		narrowed,
		desiredObjects,
		&objectDiffs{
			Tables:         tableDiff,
			Views:          viewDiff,
			Enums:          enumDiff,
			Domains:        domainDiff,
			CompositeTypes: compositeTypeDiff,
			Sequences:      sequenceDiff,
			Routines:       routineDiff,
		},
	)

	if client.Engine.isDSQL() {
		if stmts, err = dsql.Finish(stmts); err != nil {
			return nil, err
		}
	}

	disallowed := slices.Concat(
		viewDiff.DisallowedDropStmts,
		tableDiff.DisallowedDropStmts,
		domainDiff.DisallowedDropStmts,
		compositeTypeDiff.DisallowedDropStmts,
		enumDiff.DisallowedDropStmts,
		sequenceDiff.DisallowedDropStmts,
		routineDiff.DisallowedDropStmts,
	)

	return &diffAllResult{
		Stmts:                 stmts,
		DisallowedDrops:       disallowed,
		Ignored:               ignoredObjectComments(ignored),
		InvalidIndexes:        invalidIndexWarnings(filteredTables, filteredViews),
		IgnoredObjects:        ignored,
		PreSQL:                options.Desired.preSQL,
		ConcurrentlyPreSQL:    options.Desired.concurrentlyPreSQL,
		Count:                 count,
		ExecuteStmts:          desired.ExecuteStmts,
		HasConcurrentlyIndex:  tableDiff.HasConcurrently || viewDiff.HasConcurrently,
		HasNotNullViaCheck:    tableDiff.HasNotNullViaCheck,
		HasNotNullViaNotValid: tableDiff.HasNotNullViaNotValid,
		CurrentTables:         currentTables,
		DesiredTables:         desiredTables,
		DesiredDomains:        desiredDomains,
		Current:               narrowed,
		Desired:               desiredObjects,
		RefuseDirectives:      refuse,
		DroppedViews:          viewDiff.DroppedViews,
		RetypedColumns:        tableDiff.RetypedColumns,
		DroppedConstraints:    droppedConstraints,
		DroppedIndexes:        droppedIndexes,
		DroppedForeignKeys:    droppedForeignKeys,
		RecreatedRoutines:     routineDiff.Recreated,
		DroppedAtomicRoutines: routineDiff.DroppedAtomic,
		StateHash:             currentStateHash,
	}, nil
}

// checkViewDependents fails the plan when it would drop a view or
// materialized view that another object still reads. PostgreSQL refuses that
// DROP instead of cascading, so without this the plan reads as fine and apply
// fails on it.
//
// Dependents come from the catalog, not from the desired schema, which cannot
// see a view a filter or an unmanaged schema hides.
//
// A dependent the same plan drops is no obstacle: drops run deepest first.
func checkViewDependents(ctx context.Context, cat *catalog.Catalog, dropped []string, skip map[string]bool) error {
	dependents, err := cat.ViewDependents(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch view dependents: %w", err)
	}
	return blockedError("cannot drop", dropped, dependents, skip)
}

// earlyDrops names what the plan drops before anything else changes: the
// views, and the routines with a SQL-standard body, which go with them. A
// dependent among them blocks none of the checks.
func (r *diffAllResult) earlyDrops() map[string]bool {
	return nameSet(slices.Concat(r.DroppedViews, r.DroppedAtomicRoutines))
}

// checkColumnDependents fails the plan when a column it retypes has a
// dependent that makes PostgreSQL refuse the change. A view the same plan
// drops does not block, since view drops run first.
func checkColumnDependents(ctx context.Context, cat *catalog.Catalog, retyped []diff.RetypedColumn, skip map[string]bool) error {
	dependents, err := cat.ColumnDependents(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch column dependents: %w", err)
	}
	// Look up by the catalog's name and report the desired one.
	names := make([]string, 0, len(retyped))
	byName := make(map[string][]catalog.Dependent, len(retyped))
	for _, col := range retyped {
		names = append(names, col.Name)
		byName[col.Name] = dependents[col.Current]
	}
	return blockedError("cannot change the type of", names, byName, skip)
}

// checkKeyDependents fails the plan when a key or an index it drops, including
// one it recreates, has a dependent that makes PostgreSQL refuse the drop. A
// foreign key or a view the same plan drops does not block, since those drops
// run first.
func checkKeyDependents(ctx context.Context, cat *catalog.Catalog, result *diffAllResult) error {
	constraints, indexes, err := cat.KeyDependents(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch key dependents: %w", err)
	}
	// Look up by the catalog's name and report the desired one.
	var targets []string
	byTarget := map[string][]catalog.Dependent{}
	for _, obj := range result.DroppedConstraints {
		table, name := splitConstraintKey(obj.Name)
		target := "constraint " + name + " on " + table
		targets = append(targets, target)
		byTarget[target] = constraints[obj.Current]
	}
	for _, obj := range result.DroppedIndexes {
		target := "index " + obj.Name
		targets = append(targets, target)
		byTarget[target] = indexes[obj.Current]
	}
	skip := nameSet(slices.Concat(result.DroppedViews, result.DroppedForeignKeys))
	return blockedError("cannot drop", targets, byTarget, skip)
}

// checkRoutineDependents fails the plan when a routine it recreates has a
// dependent, since PostgreSQL refuses the DROP. The recreate runs before the
// table changes, so only what earlyDrops names is skipped.
func checkRoutineDependents(ctx context.Context, cat *catalog.Catalog, recreated []*model.Routine, skip map[string]bool) error {
	dependents, err := cat.RoutineDependents(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch routine dependents: %w", err)
	}
	targets := make([]string, 0, len(recreated))
	byTarget := make(map[string][]catalog.Dependent, len(recreated))
	for _, r := range recreated {
		target := strings.ToLower(r.Kind()) + " " + r.Signature()
		targets = append(targets, target)
		byTarget[target] = dependents[r.OID]
	}
	return blockedError("cannot drop", targets, byTarget, skip)
}

// droppedObject is a constraint or an index a statement drops. Name is how the
// statement names it, and Current how the catalog does, before any rename in
// the plan.
type droppedObject struct {
	Name    string
	Current string
}

// renamedTablesAndIndexes maps the new name of each table and index the plan
// renames to its current name. An index is named with its schema.
func renamedTablesAndIndexes(current, desired *orderedmap.Map[string, *model.Table]) (tables, indexes map[string]string) {
	tables = map[string]string{}
	indexes = map[string]string{}
	for k, t := range desired.All() {
		currentTable := k
		if t.RenameFrom != nil && current.Has(*t.RenameFrom) {
			tables[k] = *t.RenameFrom
			currentTable = *t.RenameFrom
		}
		ct, ok := current.GetOk(currentTable)
		if !ok {
			continue
		}
		for name, idx := range t.Indexes.All() {
			if idx.RenameFrom == nil {
				continue
			}
			if old, ok := ct.Indexes.GetOk(*idx.RenameFrom); ok {
				indexes[model.Ident(idx.Schema, name)] = model.Ident(old.Schema, old.Name)
			}
		}
	}
	return tables, indexes
}

// renamedFrom returns the current name of a table, an index or a column
// renamed in the plan, or the name itself.
func renamedFrom(renames map[string]string, name string) string {
	if old, ok := renames[name]; ok {
		return old
	}
	return name
}

// droppedKeys reads the constraints, as <table>.<constraint>, and the indexes
// the statements drop. keep, when set, decides which constraints to list.
func droppedKeys(stmts []string, keep func(table, name string) bool) (constraints, indexes []string) {
	for _, stmt := range stmts {
		if !strings.Contains(stmt, " DROP CONSTRAINT ") && !strings.HasPrefix(stmt, "DROP INDEX ") {
			continue
		}
		node := parseOneStmt(stmt)
		if node == nil {
			continue
		}
		if as := node.GetAlterTableStmt(); as != nil {
			table := rangeVarIdent(as.GetRelation())
			for _, cmd := range as.GetCmds() {
				c := cmd.GetAlterTableCmd()
				if c.GetSubtype() == pg_query.AlterTableType_AT_DropConstraint && (keep == nil || keep(table, c.GetName())) {
					constraints = append(constraints, table+"."+model.Ident(c.GetName()))
				}
			}
		}
		if ds := node.GetDropStmt(); ds != nil && ds.GetRemoveType() == pg_query.ObjectType_OBJECT_INDEX {
			for _, obj := range ds.GetObjects() {
				indexes = append(indexes, objectIdent(obj))
			}
		}
	}
	return constraints, indexes
}

// splitConstraintKey splits <table>.<constraint> at the last dot outside
// double quotes.
func splitConstraintKey(key string) (table, name string) {
	inQuote := false
	last := -1
	for i, r := range key {
		switch {
		case r == '"':
			inQuote = !inQuote
		case r == '.' && !inQuote:
			last = i
		}
	}
	return key[:last], key[last+1:]
}

// nameSet turns a list of names into a set.
func nameSet(names []string) map[string]bool {
	set := make(map[string]bool, len(names))
	for _, k := range names {
		set[k] = true
	}
	return set
}

// blockedError lists the dependents that block each target, leaving out the
// views, foreign keys and routines in skip, and reports every blocked target
// at once. A routine is matched by its full dependent name.
func blockedError(prefix string, targets []string, dependents map[string][]catalog.Dependent, skip map[string]bool) error {
	var msgs []string
	for _, k := range targets {
		var blockers []string
		for _, dep := range dependents[k] {
			if (dep.Relation != "" && skip[dep.Relation]) || (dep.Constraint != "" && skip[dep.Constraint]) || skip[dep.String()] {
				continue
			}
			blockers = append(blockers, dep.String())
		}
		if len(blockers) == 0 {
			continue
		}
		verb := "depends"
		if len(blockers) > 1 {
			verb = "depend"
		}
		msgs = append(msgs, fmt.Sprintf("%s %s: %s %s on it", prefix, k, strings.Join(blockers, ", "), verb))
	}

	if len(msgs) > 0 {
		return errors.New(strings.Join(msgs, "; "))
	}

	return nil
}

// reconcileOwnedSequences matches the sequences that columns own on the two
// sides. It returns copies and does not change its arguments.
//
//   - A current sequence that the desired schema does not declare is removed
//     from the current side, so no DROP SEQUENCE is planned, when:
//     the desired schema drops the owning table or column (PostgreSQL drops
//     the sequence with it); the desired column is a serial type; or the
//     desired column keeps the nextval default or has none. Schemas written
//     for earlier versions rely on the last two.
//   - A desired sequence is removed when the database reads it as a serial
//     column's sequence. This is how pg_dump writes a serial.
//   - A current owner is moved through a table or column rename, so the
//     rename alone plans no OWNED BY.
//   - When a column that takes its default from an owned sequence becomes an
//     identity column, the old sequence stays on the current side, or is
//     added to it for a serial, so that it is dropped. ADD IDENTITY creates a
//     new sequence. This is skipped when the desired schema declares the old
//     one. The same goes for a serial column given another default. admit
//     applies the sequence filters and the ignore list to what is added.
//
// It also returns the current columns whose sequence the plan detaches or
// moves. Such a column no longer keeps a default the desired schema leaves
// out.
func reconcileOwnedSequences(
	current, desired *orderedmap.Map[string, *model.Sequence],
	currentTables, desiredTables *orderedmap.Map[string, *model.Table],
	admit func(*orderedmap.Map[string, *model.Sequence]) *orderedmap.Map[string, *model.Sequence],
) (*orderedmap.Map[string, *model.Sequence], *orderedmap.Map[string, *model.Sequence], map[columnRef]bool) {
	current, desired = current.Clone(), desired.Clone()

	// Keyed by the current name, so a renamed sequence is found too.
	declared := map[string]*model.Sequence{}
	for k, seq := range desired.All() {
		declared[k] = seq
		if seq.RenameFrom != nil {
			declared[*seq.RenameFrom] = seq
		}
	}
	detached := map[columnRef]bool{}

	for _, e := range current.Entries() {
		k, seq := e.Key, e.Value
		if !seq.Owned() {
			continue
		}
		table, col := renamedColumn(desiredTables, seq.OwnerFQTN(), *seq.OwnerColumn)
		desiredSeq, ok := declared[k]
		if !ok {
			if col == nil || model.IsSerialType(col.TypeName) {
				current.Delete(k)
				continue
			}
			if drawsFrom(currentTables, seq, col) && !col.Identity.IsIdentityColumn() {
				current.Delete(k)
			}
			continue
		}
		ownerTable, ownerColumn := *seq.OwnerTable, *seq.OwnerColumn
		if col != nil {
			ownerTable, ownerColumn = table.Name, col.Name
		}
		if !desiredSeq.Owned() || *desiredSeq.OwnerTable != ownerTable || *desiredSeq.OwnerColumn != ownerColumn {
			detached[columnRef{seq.OwnerFQTN(), *seq.OwnerColumn}] = true
		}
		if ownerTable != *seq.OwnerTable || ownerColumn != *seq.OwnerColumn {
			renamed := *seq
			renamed.OwnerTable, renamed.OwnerColumn = &ownerTable, &ownerColumn
			current.Set(k, &renamed)
		}
	}

	retired := orderedmap.New[string, *model.Sequence]()
	for t := range currentTables.Values() {
		for col := range t.Columns.Values() {
			// A serial column's sequence has the default name and is not on
			// the current side.
			if col.SerialSequence == nil || !model.IsSerialType(col.TypeName) {
				continue
			}
			seq := &model.Sequence{Schema: t.Schema, Name: t.Name + "_" + col.Name + "_seq"}
			if _, ok := declared[seq.FQN()]; ok {
				continue
			}
			_, desiredCol := renamedColumn(desiredTables, t.FQTN(), col.Name)
			if desiredCol == nil {
				continue
			}
			replaced := desiredCol.Default != nil && !diff.EqualDefault(col.Default, desiredCol.Default)
			if !desiredCol.Identity.IsIdentityColumn() && !replaced {
				continue
			}
			retired.Set(seq.FQN(), seq)
		}
	}
	for k, seq := range admit(retired).All() {
		current.Set(k, seq)
	}

	for _, e := range desired.Entries() {
		k, seq := e.Key, e.Value
		if !seq.Owned() {
			continue
		}
		if current.Has(k) {
			continue
		}
		col := currentColumn(currentTables, desiredTables, seq.OwnerFQTN(), *seq.OwnerColumn)
		if col != nil && col.SerialSequence != nil && *col.SerialSequence == k {
			desired.Delete(k)
		}
	}

	return current, desired, detached
}

// detachMovedSequences returns an OWNED BY NONE for every sequence that moves
// from a column the plan drops to another column. DROP COLUMN drops the
// sequences the column owns, and the new owner is set only after the table
// statements. The current side comes from reconcileOwnedSequences. The
// statements run before a sequence rename, so they use the current name.
func detachMovedSequences(
	current, desired *orderedmap.Map[string, *model.Sequence],
	currentTables, desiredTables *orderedmap.Map[string, *model.Table],
) []string {
	var stmts []string
	for k, desiredSeq := range desired.All() {
		if from := desiredSeq.RenameFrom; from != nil && current.Has(*from) {
			k = *from
		}
		seq, ok := current.GetOk(k)
		// DiffSequences detaches a sequence that ends up with no owner.
		if !ok || !seq.Owned() || !desiredSeq.Owned() {
			continue
		}
		if dropsColumn(currentTables, desiredTables, seq.OwnerFQTN(), *seq.OwnerColumn) {
			stmts = append(stmts, "ALTER SEQUENCE "+k+" OWNED BY NONE;")
		}
	}
	return stmts
}

// dropsColumn reports whether an ALTER TABLE ... DROP COLUMN takes away the
// current column fqtn.column. A partition's columns are dropped on its parent,
// and so is a column an INHERITS child does not declare. A dropped table does
// not count.
func dropsColumn(currentTables, desiredTables *orderedmap.Map[string, *model.Table], fqtn, column string) bool {
	t, ok := currentTables.GetOk(fqtn)
	if !ok {
		return false
	}
	if t.IsPartitionChild() || t.IsInheritsChild() && !t.Columns.Has(column) {
		return dropsColumn(currentTables, desiredTables, *t.PartitionOf, column)
	}
	desired, col := renamedColumn(desiredTables, fqtn, column)
	return desired != nil && col == nil
}

// columnRef names a column by its table's qualified name.
type columnRef struct {
	table  string
	column string
}

// currentColumn returns the current column that the desired column
// fqtn.column is, following a table or column rename in the desired schema.
func currentColumn(currentTables, desiredTables *orderedmap.Map[string, *model.Table], fqtn, column string) *model.Column {
	if dt, ok := desiredTables.GetOk(fqtn); ok {
		if dt.RenameFrom != nil && currentTables.Has(*dt.RenameFrom) {
			fqtn = *dt.RenameFrom
		}
		if dc, ok := dt.Columns.GetOk(column); ok && dc.RenameFrom != nil {
			column = *dc.RenameFrom
		}
	}
	t, ok := currentTables.GetOk(fqtn)
	if !ok {
		return nil
	}
	return t.Columns.Get(column)
}

// withoutSerialSequence returns tables with SerialSequence cleared on the given
// columns, copying only the tables it changes.
func withoutSerialSequence(tables *orderedmap.Map[string, *model.Table], cols map[columnRef]bool) *orderedmap.Map[string, *model.Table] {
	if len(cols) == 0 {
		return tables
	}
	out := tables.Clone()
	for ref := range cols {
		t, ok := out.GetOk(ref.table)
		if !ok {
			continue
		}
		col, ok := t.Columns.GetOk(ref.column)
		if !ok || col.SerialSequence == nil {
			continue
		}
		copiedTable := *t
		copiedTable.Columns = t.Columns.Clone()
		copiedCol := *col
		copiedCol.SerialSequence = nil
		copiedTable.Columns.Set(ref.column, &copiedCol)
		out.Set(ref.table, &copiedTable)
	}
	return out
}

// drawsFrom reports whether the current column that owns seq takes its default
// from seq, and the desired column keeps that default. No default in the
// desired column counts as keeping it, as in the column diff.
func drawsFrom(currentTables *orderedmap.Map[string, *model.Table], seq *model.Sequence, desired *model.Column) bool {
	t, ok := currentTables.GetOk(seq.OwnerFQTN())
	if !ok {
		return false
	}
	col, ok := t.Columns.GetOk(*seq.OwnerColumn)
	if !ok || col.SerialSequence == nil || *col.SerialSequence != seq.FQN() {
		return false
	}
	return desired.Default == nil || diff.EqualDefault(col.Default, desired.Default)
}

// renamedColumn returns the desired table and column for the current column
// fqtn.column, following a table or column rename. The column is nil when the
// desired table does not have it, and both are nil when the table is gone.
func renamedColumn(tables *orderedmap.Map[string, *model.Table], fqtn, column string) (*model.Table, *model.Column) {
	// A rename comes first, so that a new object under the old name does not
	// take its place. A directive left after the rename was applied names a
	// source that is gone, and the name matches instead.
	var t *model.Table
	for candidate := range tables.Values() {
		if candidate.RenameFrom != nil && *candidate.RenameFrom == fqtn {
			t = candidate
			break
		}
	}
	if t == nil {
		var ok bool
		if t, ok = tables.GetOk(fqtn); !ok {
			return nil, nil
		}
	}
	for col := range t.Columns.Values() {
		if col.RenameFrom != nil && *col.RenameFrom == column {
			return t, col
		}
	}
	if col, ok := t.Columns.GetOk(column); ok {
		return t, col
	}
	return t, nil
}

// removeIgnored deletes every entry the ignored predicate matches from the
// desired map and the same key from the current map, so ignored objects
// produce no create, alter, or drop. It returns the removed keys (the object
// FQNs). Keys are collected first to avoid mutating the map while ranging.
func removeIgnored[V any](desired, current *orderedmap.Map[string, V], ignored func(V) bool) []string {
	var keys []string
	for k, v := range desired.All() {
		if ignored(v) {
			keys = append(keys, k)
		}
	}
	for _, k := range keys {
		desired.Delete(k)
		current.Delete(k)
	}
	return keys
}

// setConcurrentlyDirectives sets the per-index Concurrently flag on every
// table and materialized view index in the given maps, used to implement
// --disable-index-concurrently and --force-index-concurrently.
func setConcurrentlyDirectives(
	tables *orderedmap.Map[string, *model.Table],
	views *orderedmap.Map[string, *model.View],
	on bool,
) {
	for t := range tables.Values() {
		for idx := range t.Indexes.Values() {
			idx.Concurrently = on
		}
	}
	for v := range views.Values() {
		for idx := range v.Indexes.Values() {
			idx.Concurrently = on
		}
	}
}

// setDropAfterCreate marks every current table and materialized view index so
// that its drop, when the desired schema no longer declares it, comes after
// the index creations on its relation. It implements
// --create-index-before-drop.
//
// An index whose name a desired primary key, unique or exclusion constraint of
// its table takes is left unmarked. Such a constraint builds an index of that
// name, the constraint statements run before the index statements, and the
// ADD CONSTRAINT fails while the old index still holds the name.
func setDropAfterCreate(
	tables *orderedmap.Map[string, *model.Table],
	views *orderedmap.Map[string, *model.View],
	desiredTables *orderedmap.Map[string, *model.Table],
) {
	for k, t := range tables.All() {
		desired, _ := desiredTables.GetOk(k)
		for name, idx := range t.Indexes.All() {
			if desired != nil {
				if con, ok := desired.Constraints.GetOk(name); ok && con.Type.IsIndexBacked() {
					continue
				}
			}
			idx.DropAfterCreate = true
		}
	}
	for v := range views.Values() {
		for idx := range v.Indexes.Values() {
			idx.DropAfterCreate = true
		}
	}
}

// setDropInvalid marks every current table and materialized view index that is
// invalid, so that the plan drops it. It implements --drop-invalid-index.
//
// The index of a partitioned table is left out: it is invalid until every
// partition has a matching index attached, not because a build failed. An
// attached index is left out since PostgreSQL rejects a DROP of one.
func setDropInvalid(tables *orderedmap.Map[string, *model.Table], views *orderedmap.Map[string, *model.View]) {
	for t := range tables.Values() {
		if t.Partitioned {
			continue
		}
		for idx := range t.Indexes.Values() {
			idx.DropInvalid = idx.Invalid && !idx.Attached
		}
	}
	for v := range views.Values() {
		for idx := range v.Indexes.Values() {
			idx.DropInvalid = idx.Invalid
		}
	}
}

// clearStorageParams drops the storage parameters off every table in the
// given map, used when --manage-storage-param was not passed. Clearing both
// sides is what leaves them unmanaged: no SET or RESET is planned, a WITH
// clause a desired schema writes is not carried into the CREATE TABLE, and
// dump does not write one.
//
// The map is emptied rather than dropped, so a JSON dump writes {} for a table
// whose parameters were not read, the way it writes {} for the routines it did
// not read. The SQL is the same either way: the renderer and the diff both
// take a nil map for an empty one.
func clearStorageParams(tables *orderedmap.Map[string, *model.Table]) {
	for t := range tables.Values() {
		t.StorageParams = orderedmap.New[string, string]()
	}
}

// clearMatViewStorageParams does the same for a materialized view, which
// carries the parameters a table carries and is left unmanaged with it. A plain
// view is not touched: it holds only security_barrier and security_invoker,
// which decide what the view means rather than how it is stored.
func clearMatViewStorageParams(views *orderedmap.Map[string, *model.View]) {
	for v := range views.Values() {
		if v.Materialized {
			v.StorageParams = orderedmap.New[string, string]()
		}
	}
}

// assumeValidatedConstraints marks every table constraint, domain constraint,
// and foreign key as validated on both the current and desired sides, used to
// implement --assume-validated. Forcing the validation state to true means NOT
// VALID is never emitted and validation-state differences produce no VALIDATE
// CONSTRAINT, keeping the validated flag out of the diff entirely.
func assumeValidatedConstraints(
	currentTables *orderedmap.Map[string, *model.Table],
	desiredTables *orderedmap.Map[string, *model.Table],
	currentDomains *orderedmap.Map[string, *model.Domain],
	desiredDomains *orderedmap.Map[string, *model.Domain],
) {
	for _, tables := range []*orderedmap.Map[string, *model.Table]{currentTables, desiredTables} {
		for t := range tables.Values() {
			for con := range t.Constraints.Values() {
				con.Validated = true
			}
			for fk := range t.ForeignKeys.Values() {
				fk.Validated = true
			}
			for col := range t.Columns.Values() {
				col.NotNullNotValid = false
			}
		}
	}
	for _, domains := range []*orderedmap.Map[string, *model.Domain]{currentDomains, desiredDomains} {
		for d := range domains.Values() {
			for _, c := range d.Constraints {
				c.Validated = true
			}
		}
	}
}

// setNotNullRoute applies --not-null-via-check and --not-null-via-not-valid to
// every desired column, and refuses a column that would take both routes. The
// NOT VALID route needs PostgreSQL 18, so on an older server it refuses the
// flag and the directive, and a NOT NULL the desired side writes NOT VALID.
func setNotNullRoute(desiredTables *orderedmap.Map[string, *model.Table], options *diffAllOptions) error {
	const notValidMinVersion = 18
	oldServer := options.ServerVersion > 0 && options.ServerVersion < notValidMinVersion
	if options.NotNullViaNotValid && oldServer {
		return fmt.Errorf("--not-null-via-not-valid requires PostgreSQL %d or later (the server is %d)", notValidMinVersion, options.ServerVersion)
	}
	for t := range desiredTables.Values() {
		for col := range t.Columns.Values() {
			where := "column " + t.FQTN() + "." + model.Ident(col.Name)
			switch {
			case options.NotNullViaCheck && col.NotNullViaNotValid:
				return fmt.Errorf("%s: -- pista:not-null-via-not-valid cannot be used with --not-null-via-check", where)
			case options.NotNullViaNotValid && col.NotNullViaCheck:
				return fmt.Errorf("%s: -- pista:not-null-via-check cannot be used with --not-null-via-not-valid", where)
			case col.NotNullViaNotValid && oldServer:
				return fmt.Errorf("%s: -- pista:not-null-via-not-valid requires PostgreSQL %d or later (the server is %d)", where, notValidMinVersion, options.ServerVersion)
			case col.NotNullNotValid && oldServer:
				return fmt.Errorf("%s: a NOT VALID NOT NULL requires PostgreSQL %d or later (the server is %d)", where, notValidMinVersion, options.ServerVersion)
			}
			if options.NotNullViaCheck {
				col.NotNullViaCheck = true
			}
			if options.NotNullViaNotValid {
				col.NotNullViaNotValid = true
			}
		}
	}
	return nil
}

// orderStatements uses topological sort to determine the correct execution
// order for diff statements based on object dependencies.
// Falls back to the default category-based ordering if topological sort fails.
func orderStatements(current, desired *schemaObjects, diffs *objectDiffs) []string {
	// Build topological order from desired schema for creates
	createOrder, err := toposort.OrderFromSchema(
		desired.Enums, desired.Domains, desired.CompositeTypes, desired.Tables, desired.Views, desired.Sequences, desired.Routines,
	)
	if err != nil {
		return fallbackOrder(current, desired, diffs)
	}

	createPosMap := positions(createOrder)
	addIndexPositions(createPosMap, desired.Tables, desired.Views)

	// Build topological order from current schema for drops.
	// Dropped objects are not in the desired schema, so we need the current
	// schema's dependency graph to determine correct drop order.
	dropOrder, err := toposort.OrderFromSchema(
		current.Enums, current.Domains, current.CompositeTypes, current.Tables, current.Views, current.Sequences, current.Routines,
	)
	if err != nil {
		return fallbackOrder(current, desired, diffs)
	}

	dropPosMap := positions(dropOrder)
	addIndexPositions(dropPosMap, current.Tables, current.Views)

	// Phase 1: Creates/modifications in topological order.
	// Statements whose owning object cannot be identified (pos < 0) are placed
	// before all topo-ordered statements, preserving their original relative order.
	var createStmts []taggedStmt
	createStmts = append(createStmts, tagStatements(diffs.Enums.Stmts, createPosMap)...)
	createStmts = append(createStmts, tagStatements(diffs.Domains.Stmts, createPosMap)...)
	createStmts = append(createStmts, tagStatements(diffs.CompositeTypes.Stmts, createPosMap)...)
	createStmts = append(createStmts, tagStatements(diffs.Sequences.Stmts, createPosMap)...)
	createStmts = append(createStmts, tagStatements(diffs.Routines.Stmts, createPosMap)...)
	createStmts = append(createStmts, placeLateIndexDrops(tagStatements(diffs.Tables.Stmts, createPosMap), diffs.Tables.LateIndexDrops, createPosMap)...)

	// Phase 2: Pre-create drops in reverse topological order.
	// View drops must happen before table/column changes (views may depend on
	// columns being dropped).
	var preDropStmts []taggedStmt
	preDropStmts = append(preDropStmts, tagStatements(diffs.Views.DropStmts, dropPosMap)...)
	preDropStmts = append(preDropStmts, tagStatements(diffs.Routines.AtomicDropStmts, dropPosMap)...)

	// Phase 3: Post-create drops in reverse dependency order.
	// Table drops must come after table creates/alters (column type changes may
	// remove references to domains/enums). Domain/enum drops come after table
	// drops (tables must stop referencing them first).
	var postDropStmts []taggedStmt
	postDropStmts = append(postDropStmts, tagStatements(diffs.Tables.DropStmts, dropPosMap)...)
	postDropStmts = append(postDropStmts, tagStatements(diffs.Sequences.DropStmts, dropPosMap)...)
	postDropStmts = append(postDropStmts, tagStatements(diffs.Routines.DropStmts, dropPosMap)...)
	postDropStmts = append(postDropStmts, tagStatements(diffs.CompositeTypes.DropStmts, dropPosMap)...)
	postDropStmts = append(postDropStmts, tagStatements(diffs.Domains.DropStmts, dropPosMap)...)
	postDropStmts = append(postDropStmts, tagStatements(diffs.Enums.DropStmts, dropPosMap)...)

	// Phase 4: View creates in topological order. A routine with a
	// SQL-standard body goes with them, since PostgreSQL parses the body at
	// creation time; its drop goes with the view drops in phase 2.
	var viewCreateStmts []taggedStmt
	viewCreateStmts = append(viewCreateStmts, placeLateIndexDrops(tagStatements(diffs.Views.CreateStmts, createPosMap), diffs.Views.LateIndexDrops, createPosMap)...)
	viewCreateStmts = append(viewCreateStmts, tagStatements(diffs.Routines.AtomicStmts, createPosMap)...)

	// Assemble:
	// FK drops -> view drops -> creates/alters -> table/domain/enum drops -> FK adds -> view creates -> policy creates
	var stmts []string
	stmts = append(stmts, diffs.Tables.FKDropStmts...)
	stmts = append(stmts, sortedSQL(preDropStmts, true)...)
	stmts = append(stmts, diffs.Sequences.DisownStmts...)
	stmts = append(stmts, sortedSQL(createStmts, false)...)
	stmts = append(stmts, diffs.Tables.PartitionedIndexStmts...)
	// The logged <-> unlogged transitions carry their own order, so they are
	// appended rather than tagged and sorted. They sit after the creates, which
	// puts them after any rename, and before the FK adds, which together with
	// the FK drops above leaves exactly the keys that stay in place.
	stmts = append(stmts, diffs.Tables.PersistenceStmts...)
	stmts = append(stmts, diffs.Sequences.OwnedByStmts...)
	stmts = append(stmts, sortedSQL(postDropStmts, true)...)
	stmts = append(stmts, diffs.Tables.FKAddStmts...)
	stmts = append(stmts, sortedSQL(viewCreateStmts, false)...)
	// A policy can read any table or view, so it is created once all exist.
	stmts = append(stmts, diffs.Tables.PolicyStmts...)

	return stmts
}

// fallbackOrder is the original hardcoded ordering logic used as fallback.
//
// The view statements are still sorted among themselves. A view chain has to
// come apart deepest first and go back together base first, whatever made the
// whole-schema sort fail, and checkViewDependents counts on that when it lets
// a dependent the same plan drops through.
func fallbackOrder(current, desired *schemaObjects, diffs *objectDiffs) []string {
	var stmts []string
	stmts = append(stmts, diffs.Enums.Stmts...)
	stmts = append(stmts, diffs.Domains.Stmts...)
	stmts = append(stmts, diffs.CompositeTypes.Stmts...)
	stmts = append(stmts, diffs.Sequences.DisownStmts...)
	stmts = append(stmts, diffs.Sequences.Stmts...)
	stmts = append(stmts, diffs.Routines.AtomicDropStmts...)
	stmts = append(stmts, sortViewStmts(diffs.Views.DropStmts, current.Views, true)...)
	stmts = append(stmts, diffs.Routines.Stmts...)
	stmts = append(stmts, diffs.Tables.FKDropStmts...)
	stmts = append(stmts, diffs.Tables.Stmts...)
	stmts = append(stmts, diffs.Tables.PartitionedIndexStmts...)
	stmts = append(stmts, diffs.Tables.PersistenceStmts...)
	stmts = append(stmts, diffs.Sequences.OwnedByStmts...)
	stmts = append(stmts, diffs.Tables.DropStmts...)
	stmts = append(stmts, diffs.Sequences.DropStmts...)
	stmts = append(stmts, diffs.Routines.DropStmts...)
	stmts = append(stmts, diffs.CompositeTypes.DropStmts...)
	stmts = append(stmts, diffs.Domains.DropStmts...)
	stmts = append(stmts, diffs.Enums.DropStmts...)
	stmts = append(stmts, diffs.Tables.FKAddStmts...)
	stmts = append(stmts, sortViewStmts(diffs.Views.CreateStmts, desired.Views, false)...)
	stmts = append(stmts, diffs.Routines.AtomicStmts...)
	stmts = append(stmts, diffs.Tables.PolicyStmts...)
	return stmts
}

// sortViewStmts orders statements by the dependency order of the views alone,
// reversed for drops. It is the fallback's stand-in for the whole-schema sort,
// which can fail on a cycle the views are not part of.
//
// A sort that fails even so leaves the statements as they were, the way the
// fallback left every statement before.
func sortViewStmts(stmts []string, views *orderedmap.Map[string, *model.View], reverse bool) []string {
	if len(stmts) == 0 || views == nil {
		return stmts
	}

	order, err := toposort.OrderViews(views)
	if err != nil {
		return stmts
	}

	posMap := positions(order)
	addIndexPositions(posMap, orderedmap.New[string, *model.Table](), views)

	return sortedSQL(tagStatements(stmts, posMap), reverse)
}

// positions maps each name in a topological order to its index.
func positions(order []string) map[string]int {
	posMap := make(map[string]int, len(order))
	for i, name := range order {
		posMap[name] = i
	}
	return posMap
}

// addIndexPositions gives every index the position of the relation it sits on.
// COMMENT ON INDEX names the index alone, so without this it would sort as an
// unidentified statement and run before the CREATE INDEX it comments on.
func addIndexPositions(
	posMap map[string]int,
	tables *orderedmap.Map[string, *model.Table],
	views *orderedmap.Map[string, *model.View],
) {
	add := func(key string, indexes *orderedmap.Map[string, *model.Index]) {
		pos, ok := posMap[key]
		if !ok || indexes == nil {
			return
		}
		for idx := range indexes.Values() {
			posMap[model.Ident(idx.Schema, idx.Name)] = pos
		}
	}
	for k, t := range tables.All() {
		add(k, t.Indexes)
	}
	for k, v := range views.All() {
		add(k, v.Indexes)
	}
}

// placeLateIndexDrops gives each DROP INDEX that follows the creations the
// position of the relation its index sits on. A DROP INDEX is otherwise
// unplaced and sorts before every placed statement; placed, the stable sort
// keeps it after the creations the diff put ahead of it.
func placeLateIndexDrops(tagged []taggedStmt, late map[string]string, posMap map[string]int) []taggedStmt {
	for i, ts := range tagged {
		if rel, ok := late[ts.sql]; ok {
			if pos, ok := posMap[rel]; ok {
				tagged[i].pos = pos
			}
		}
	}
	return tagged
}

// taggedStmt pairs a SQL statement with a sort position derived from
// the topological order of the object it affects.
type taggedStmt struct {
	sql string
	pos int
}

// compareTaggedPos compares two tagged statement positions for sorting.
// Unknown positions (pos < 0) are placed before all known positions,
// preserving their original relative order via the stable sort.
// This ensures RENAME and INDEX statements (which can't be mapped to a
// posMap entry) execute before dependent creates/modifications.
func compareTaggedPos(posI, posJ int, reverse bool) int {
	switch iUnknown, jUnknown := posI < 0, posJ < 0; {
	case iUnknown && jUnknown:
		return 0 // preserve original order
	case iUnknown:
		return -1 // unknown before known
	case jUnknown:
		return 1
	case reverse:
		return cmp.Compare(posJ, posI)
	default:
		return cmp.Compare(posI, posJ)
	}
}

// sortedSQL stable-sorts tagged statements by position, reversed for drops,
// and returns their SQL.
func sortedSQL(tagged []taggedStmt, reverse bool) []string {
	slices.SortStableFunc(tagged, func(a, b taggedStmt) int {
		return compareTaggedPos(a.pos, b.pos, reverse)
	})
	sorted := make([]string, len(tagged))
	for i, ts := range tagged {
		sorted[i] = ts.sql
	}
	return sorted
}

// tagStatements extracts object names from SQL statements and assigns
// topological positions. Statements whose object can't be identified
// get position -1.
func tagStatements(stmts []string, posMap map[string]int) []taggedStmt {
	tagged := make([]taggedStmt, len(stmts))
	for i, sql := range stmts {
		name := extractObjectName(sql)
		pos := -1
		if p, ok := posMap[name]; ok {
			pos = p
		}
		tagged[i] = taggedStmt{sql: sql, pos: pos}
	}
	return tagged
}

// extractObjectName names the object a DDL statement belongs to, the way
// model.Ident names it, which is how the position maps are keyed. An empty
// string means no object the order knows about, and tagStatements leaves such
// a statement at position -1.
//
// The name comes from the parse tree, not from a list of statement prefixes.
// A prefix the list leaves out sorts the statement as unknown in silence:
// CREATE UNIQUE INDEX did once, CREATE UNLOGGED SEQUENCE until this.
func extractObjectName(sql string) string {
	// A statement PostgreSQL cannot read has no place in the order. These
	// are pistachio's own statements, so the run fails on it anyway.
	result, err := pg_query.Parse(sql, pg_query.ParseDefault)
	if err != nil || len(result.GetStmts()) == 0 {
		return ""
	}

	return stmtObjectName(result.GetStmts()[0].GetStmt())
}

// stmtObjectName names the object one parsed statement belongs to. An index,
// a trigger and a policy belong to the relation they sit on, and a routine to
// its name without the argument list, which is the key the graph gives it.
//
// A rename or a drop that names an index alone stays unplaced, as before:
// both run before the statements that follow them, which is what position -1
// gives them. COMMENT ON INDEX does take the position of the relation the
// index sits on, which addIndexPositions adds.
func stmtObjectName(node *pg_query.Node) string {
	switch {
	case node.GetCreateStmt() != nil:
		return rangeVarIdent(node.GetCreateStmt().GetRelation())
	case node.GetCreateSeqStmt() != nil:
		return rangeVarIdent(node.GetCreateSeqStmt().GetSequence())
	case node.GetAlterSeqStmt() != nil:
		return rangeVarIdent(node.GetAlterSeqStmt().GetSequence())
	case node.GetViewStmt() != nil:
		return rangeVarIdent(node.GetViewStmt().GetView())
	case node.GetCreateTableAsStmt() != nil:
		return rangeVarIdent(node.GetCreateTableAsStmt().GetInto().GetRel())
	case node.GetIndexStmt() != nil:
		return rangeVarIdent(node.GetIndexStmt().GetRelation())
	case node.GetCreateTrigStmt() != nil:
		return rangeVarIdent(node.GetCreateTrigStmt().GetRelation())
	case node.GetCreatePolicyStmt() != nil:
		return rangeVarIdent(node.GetCreatePolicyStmt().GetTable())
	case node.GetAlterPolicyStmt() != nil:
		return rangeVarIdent(node.GetAlterPolicyStmt().GetTable())
	case node.GetCompositeTypeStmt() != nil:
		return rangeVarIdent(node.GetCompositeTypeStmt().GetTypevar())
	case node.GetCreateEnumStmt() != nil:
		return nameIdent(node.GetCreateEnumStmt().GetTypeName())
	case node.GetAlterEnumStmt() != nil:
		return nameIdent(node.GetAlterEnumStmt().GetTypeName())
	case node.GetCreateDomainStmt() != nil:
		return nameIdent(node.GetCreateDomainStmt().GetDomainname())
	case node.GetAlterDomainStmt() != nil:
		return nameIdent(node.GetAlterDomainStmt().GetTypeName())
	case node.GetCreateFunctionStmt() != nil:
		return toposort.RoutineNode(nameIdent(node.GetCreateFunctionStmt().GetFuncname()))
	case node.GetAlterTableStmt() != nil:
		// ALTER TABLE, and the ALTER on a view, a materialized view, a
		// sequence or a composite type, all arrive here.
		return rangeVarIdent(node.GetAlterTableStmt().GetRelation())
	case node.GetRenameStmt() != nil:
		return renameObjectName(node.GetRenameStmt())
	case node.GetDropStmt() != nil:
		return dropObjectName(node.GetDropStmt())
	case node.GetCommentStmt() != nil:
		return commentObjectName(node.GetCommentStmt())
	}

	return ""
}

// renameObjectName names the object a RENAME belongs to. A rename on a
// relation, and one on a trigger, a policy, a column or a constraint, carries
// the relation; a rename on a type or a domain carries the name alone.
func renameObjectName(rs *pg_query.RenameStmt) string {
	if rs.GetRenameType() == pg_query.ObjectType_OBJECT_INDEX {
		return ""
	}

	if rs.GetRelation() != nil {
		return rangeVarIdent(rs.GetRelation())
	}

	return objectIdent(rs.GetObject())
}

// dropObjectName names the object a DROP belongs to.
func dropObjectName(ds *pg_query.DropStmt) string {
	objects := ds.GetObjects()
	if len(objects) == 0 {
		return ""
	}

	switch ds.GetRemoveType() {
	case pg_query.ObjectType_OBJECT_INDEX:
		return ""
	case pg_query.ObjectType_OBJECT_FUNCTION, pg_query.ObjectType_OBJECT_PROCEDURE:
		return toposort.RoutineNode(objectIdent(objects[0]))
	case pg_query.ObjectType_OBJECT_POLICY, pg_query.ObjectType_OBJECT_TRIGGER:
		// DROP POLICY p ON t names the policy after the relation.
		return ownerIdent(objects[0])
	default:
		return objectIdent(objects[0])
	}
}

// commentObjectName names the object a COMMENT belongs to.
func commentObjectName(cs *pg_query.CommentStmt) string {
	switch cs.GetObjtype() {
	case pg_query.ObjectType_OBJECT_COLUMN,
		pg_query.ObjectType_OBJECT_TABCONSTRAINT,
		pg_query.ObjectType_OBJECT_TRIGGER,
		pg_query.ObjectType_OBJECT_POLICY:
		// COMMENT ON COLUMN names the column after the table or the
		// composite type that holds it, and the comment on a constraint, a
		// trigger or a policy names the object after its relation.
		return ownerIdent(cs.GetObject())
	case pg_query.ObjectType_OBJECT_DOMCONSTRAINT:
		// The domain arrives as a type name ahead of the constraint's name.
		return objectIdent(cs.GetObject().GetList().GetItems()[0])
	case pg_query.ObjectType_OBJECT_FUNCTION, pg_query.ObjectType_OBJECT_PROCEDURE:
		return toposort.RoutineNode(objectIdent(cs.GetObject()))
	default:
		return objectIdent(cs.GetObject())
	}
}

// objectIdent names the object a DROP, a COMMENT or a RENAME carries. A type
// arrives as a type name, a routine as a name with an argument list, and
// everything else as a list of name parts.
func objectIdent(node *pg_query.Node) string {
	switch {
	case node.GetTypeName() != nil:
		return nameIdent(node.GetTypeName().GetNames())
	case node.GetObjectWithArgs() != nil:
		return nameIdent(node.GetObjectWithArgs().GetObjname())
	case node.GetList() != nil:
		return nameIdent(node.GetList().GetItems())
	}

	return ""
}

// ownerIdent names what holds the object, by dropping the last part of a name
// that ends in the held object's own: a column after its table, a policy
// after the relation it is on.
func ownerIdent(node *pg_query.Node) string {
	items := node.GetList().GetItems()
	if len(items) < 2 {
		return ""
	}

	return nameIdent(items[:len(items)-1])
}

// rangeVarIdent names a relation the way model.Ident names it.
func rangeVarIdent(rv *pg_query.RangeVar) string {
	return model.Ident(rv.GetSchemaname(), rv.GetRelname())
}

// nameIdent joins the parts a qualified name arrives in, each a string node,
// into one model.Ident name.
func nameIdent(names []*pg_query.Node) string {
	parts := make([]string, 0, len(names))
	for _, n := range names {
		parts = append(parts, n.GetString_().GetSval())
	}

	return model.Ident(parts...)
}

// invalidIndexWarnings returns a warning for each index of the current side
// that is invalid. Such an index matches its definition, so the diff leaves it
// alone, but it is not used. A build that failed leaves it behind, and it has
// to be dropped by hand or with --drop-invalid-index.
func invalidIndexWarnings(tables *orderedmap.Map[string, *model.Table], views *orderedmap.Map[string, *model.View]) []string {
	var warnings []string
	add := func(indexes *orderedmap.Map[string, *model.Index]) {
		for idx := range indexes.Values() {
			if idx.Invalid {
				warnings = append(warnings, "-- Warning: index "+model.Ident(idx.Schema, idx.Name)+" is invalid")
			}
		}
	}
	for t := range tables.Values() {
		add(t.Indexes)
	}
	for v := range views.Values() {
		add(v.Indexes)
	}
	return warnings
}
