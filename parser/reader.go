package parser

import (
	"errors"
	"fmt"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/model"
)

// schemaReader reads the statements of the desired schema into result, one
// read method per statement type.
type schemaReader struct {
	sql           string
	defaultSchema string
	loc           *locator
	postfix       map[int][]postfixComment
	directives    *stmtDirectives
	result        *ParseResult
}

func newSchemaReader(sql, defaultSchema string, loc *locator, postfix map[int][]postfixComment, directives *stmtDirectives) *schemaReader {
	return &schemaReader{
		sql:           sql,
		defaultSchema: defaultSchema,
		loc:           loc,
		postfix:       postfix,
		directives:    directives,
		result: &ParseResult{
			Tables:         orderedmap.New[string, *model.Table](),
			Views:          orderedmap.New[string, *model.View](),
			Enums:          orderedmap.New[string, *model.Enum](),
			Domains:        orderedmap.New[string, *model.Domain](),
			CompositeTypes: orderedmap.New[string, *model.CompositeType](),
			Sequences:      orderedmap.New[string, *model.Sequence](),
			Routines:       orderedmap.New[string, *model.Routine](),
			LintIgnores:    map[LintTarget][]string{},
			Positions:      map[LintTarget]Position{},
			AutoNamed:      map[AutoNamedObject]bool{},
			Meta:           map[MetaObject]map[string]string{},
		},
	}
}

// stmtDirectives holds the directives written before a statement, by the
// location of the statement.
type stmtDirectives struct {
	renamedFrom  map[int32]string
	replaces     map[int32]string
	concurrently map[int32]bool
	bulkAlter    map[int32]bool
	ignore       map[int32]bool
	lintIgnore   map[int32][]string
	refuseHazard map[int32][]string
	meta         map[int32]map[string]string
}

func readStmtDirectives(sql string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) (*stmtDirectives, error) {
	meta, err := extractMetaDirectives(sql, stmts, postfix)
	if err != nil {
		return nil, err
	}
	return &stmtDirectives{
		renamedFrom:  extractStmtDirectives(sql, stmts, postfix),
		replaces:     extractReplacesDirectives(sql, stmts, postfix),
		concurrently: extractConcurrentlyDirectives(sql, stmts, postfix),
		bulkAlter:    extractBulkAlterDirectives(sql, stmts, postfix),
		ignore:       extractIgnoreDirectives(sql, stmts, postfix),
		lintIgnore:   extractLintIgnoreDirectives(sql, stmts, postfix),
		refuseHazard: extractRefuseHazardDirectives(sql, stmts, postfix),
		meta:         meta,
	}, nil
}

// schemaStmt is one statement with the directives written before it.
type schemaStmt struct {
	raw *pg_query.RawStmt
	// offset is where a duplicate-name error points when the repeat is the
	// statement itself rather than a part of one.
	offset       int32
	renamedFrom  string
	replaces     string
	concurrently bool
	bulkAlter    bool
	ignore       bool
	lintIgnore   []string
	refuseHazard []string
	meta         map[string]string
}

func (r *schemaReader) newStmt(raw *pg_query.RawStmt) *schemaStmt {
	at := raw.StmtLocation
	return &schemaStmt{
		raw:          raw,
		offset:       stmtStart(r.sql, raw),
		renamedFrom:  r.directives.renamedFrom[at],
		replaces:     r.directives.replaces[at],
		concurrently: r.directives.concurrently[at],
		bulkAlter:    r.directives.bulkAlter[at],
		ignore:       r.directives.ignore[at],
		lintIgnore:   r.directives.lintIgnore[at],
		refuseHazard: r.directives.refuseHazard[at],
		meta:         r.directives.meta[at],
	}
}

// errorf returns an error that points at the statement.
func (s *schemaStmt) errorf(format string, args ...any) error {
	return &locatedError{msg: fmt.Sprintf(format, args...), offset: int(s.offset)}
}

// qualifiedRenameFrom returns the old name of an object that stands on its own
// in a schema, or nil when the statement has no -- pista:renamed-from.
func (r *schemaReader) qualifiedRenameFrom(s *schemaStmt) *string {
	if s.renamedFrom == "" {
		return nil
	}
	name := qualifyRenameFrom(s.renamedFrom, r.defaultSchema)
	return &name
}

// unqualifiedRenameFrom returns the old name of an object that belongs to a
// table, or nil when the statement has no -- pista:renamed-from.
func (s *schemaStmt) unqualifiedRenameFrom() *string {
	if s.renamedFrom == "" {
		return nil
	}
	name := normalizeUnqualifiedDirective(s.renamedFrom)
	return &name
}

func (r *schemaReader) addLintIgnores(targets []LintTarget, rules []string) {
	if len(rules) == 0 || len(targets) == 0 {
		return
	}
	for _, target := range targets {
		r.result.LintIgnores[target] = append(r.result.LintIgnores[target], rules...)
	}
	r.result.LintIgnoreDirectives = append(r.result.LintIgnoreDirectives, LintIgnoreDirective{Targets: targets, Rules: rules})
}

func (r *schemaReader) addPosition(target LintTarget, offset int32) {
	if pos, ok := r.loc.locate(int(offset)); ok {
		r.result.Positions[target] = Position{File: pos.path, Line: pos.line, Column: pos.col}
	}
}

func (r *schemaReader) addMeta(object MetaObject, s *schemaStmt) {
	if s.meta != nil {
		r.result.Meta[object] = s.meta
	}
}

func (r *schemaReader) warnIgnored(s *schemaStmt) {
	warnIgnoredStmt(r.sql, r.loc, s.raw)
}

func (r *schemaReader) read(s *schemaStmt) error {
	res := r.result
	node := s.raw.Stmt

	switch {
	case node.GetCreateEnumStmt() != nil:
		return r.readEnum(s, node.GetCreateEnumStmt())
	case node.GetCreateDomainStmt() != nil:
		return r.readDomain(s, node.GetCreateDomainStmt())
	case node.GetCompositeTypeStmt() != nil:
		return r.readCompositeType(s, node.GetCompositeTypeStmt())
	case node.GetCreateStmt() != nil:
		return r.readTable(s, node.GetCreateStmt())
	case node.GetViewStmt() != nil:
		return r.readView(s, node.GetViewStmt())
	case node.GetCreateTableAsStmt() != nil:
		return r.readMatView(s, node.GetCreateTableAsStmt())
	case node.GetIndexStmt() != nil:
		return r.readIndex(s, node.GetIndexStmt())
	case node.GetAlterTableStmt() != nil:
		return r.readAlterTable(s, node.GetAlterTableStmt())
	case node.GetCreatePolicyStmt() != nil:
		return r.readPolicy(s, node.GetCreatePolicyStmt())
	case node.GetCreateTrigStmt() != nil:
		return r.readTrigger(s, node.GetCreateTrigStmt())
	case node.GetCreateSeqStmt() != nil:
		return r.readSequence(s, node.GetCreateSeqStmt())
	case node.GetAlterSeqStmt() != nil:
		return r.readAlterSequence(s, node.GetAlterSeqStmt())
	case node.GetCreateFunctionStmt() != nil:
		return r.readRoutine(s, node.GetCreateFunctionStmt())
	case node.GetAlterDomainStmt() != nil:
		return r.readAlterDomain(s, node.GetAlterDomainStmt())
	case node.GetCommentStmt() != nil && commentTargetSupported[node.GetCommentStmt().Objtype]:
		parseCommentStmt(node.GetCommentStmt(), r.defaultSchema, res.Tables, res.Views, res.Enums, res.Domains, res.CompositeTypes, res.Sequences, res.Routines)
	default:
		// A statement no case above handles. It is dropped from the desired
		// schema, so warn instead of failing silently.
		r.warnIgnored(s)
	}
	return nil
}

func (r *schemaReader) readEnum(s *schemaStmt, stmt *pg_query.CreateEnumStmt) error {
	enum := parseCreateEnumStmt(stmt, r.defaultSchema)
	enum.RenameFrom = r.qualifiedRenameFrom(s)

	// Extract value-level rename directives from raw SQL
	valueDirectives, err := extractEnumValueDirectives(stmtRegion(r.sql, s.raw), s.raw.StmtLocation, r.postfix)
	if err != nil {
		return err
	}
	for idx, oldVal := range valueDirectives {
		if idx < len(enum.Values) {
			if enum.ValueRenameFrom == nil {
				enum.ValueRenameFrom = make(map[string]string)
			}
			enum.ValueRenameFrom[enum.Values[idx]] = oldVal
		}
	}

	enum.Ignore = s.ignore
	return setUnique(r.result.Enums, enum.FQEN(), "enum", enum, "", s.offset)
}

func (r *schemaReader) readDomain(s *schemaStmt, stmt *pg_query.CreateDomainStmt) error {
	domain, err := parseCreateDomainStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	domain.RenameFrom = r.qualifiedRenameFrom(s)
	domain.Ignore = s.ignore
	return setUnique(r.result.Domains, domain.FQDN(), "domain", domain, "", s.offset)
}

func (r *schemaReader) readAlterDomain(s *schemaStmt, stmt *pg_query.AlterDomainStmt) error {
	ok, err := parseAlterDomainAddCheck(stmt, r.defaultSchema, r.result.Domains, s.offset)
	if err != nil {
		return err
	}
	if !ok {
		r.warnIgnored(s)
	}
	return nil
}

func (r *schemaReader) readCompositeType(s *schemaStmt, stmt *pg_query.CompositeTypeStmt) error {
	compositeType, err := parseCompositeTypeStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	compositeType.RenameFrom = r.qualifiedRenameFrom(s)

	// Extract attribute-level rename directives from raw SQL. The
	// composite type body is a column-like list, so the CREATE TABLE
	// inline-directive scanner applies unchanged.
	attrDirectives := extractInlineDirectives(stmtRegion(r.sql, s.raw), s.raw.StmtLocation, r.postfix)
	for _, attr := range compositeType.Attributes {
		if oldName, ok := attrDirectives.Columns[attr.Name]; ok {
			attr.RenameFrom = &oldName
		}
	}

	compositeType.Ignore = s.ignore
	return setUnique(r.result.CompositeTypes, compositeType.FQCN(), "composite type", compositeType, "", s.offset)
}

func (r *schemaReader) readTable(s *schemaStmt, stmt *pg_query.CreateStmt) error {
	unnamed := unnamedConstraints(stmt)
	table, err := parseCreateStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	fqtn := table.FQTN()
	addAutoNamed(r.result.AutoNamed, fqtn, unnamed)
	table.RenameFrom = r.qualifiedRenameFrom(s)
	table.BulkAlter = s.bulkAlter
	table.RefuseHazard = s.refuseHazard

	// Extract column/constraint-level directives from raw SQL
	rawStmtSQL := stmtRegion(r.sql, s.raw)
	if err := applyInlineDirectives(stmt, table, extractInlineDirectives(rawStmtSQL, s.raw.StmtLocation, r.postfix)); err != nil {
		return err
	}

	r.addLintIgnores([]LintTarget{{Kind: LintTable, Table: fqtn}}, s.lintIgnore)
	addCreateTablePositions(r.addPosition, stmt, table, s.offset)
	addInlineLintIgnores(r.addLintIgnores, stmt, table, extractInlineLintIgnores(rawStmtSQL, s.raw.StmtLocation, r.postfix))

	r.addMeta(MetaObject{Name: fqtn}, s)
	inlineMeta, err := extractInlineMeta(rawStmtSQL, s.raw.StmtLocation, r.postfix)
	if err != nil {
		return err
	}
	addInlineMeta(r.result.Meta, stmt, fqtn, inlineMeta)

	table.Ignore = s.ignore
	if !table.Ignore {
		if err := createTableCopyError(stmt, fqtn, s.offset); err != nil {
			return err
		}
	}
	return setUnique(r.result.Tables, fqtn, "table", table, "", s.offset)
}

// applyInlineDirectives sets the directives written inside a CREATE TABLE on
// the columns and constraints they are written before.
func applyInlineDirectives(cs *pg_query.CreateStmt, table *model.Table, directives *inlineDirectives) error {
	for colName, oldName := range directives.Columns {
		if col, ok := table.Columns.GetOk(colName); ok {
			col.RenameFrom = &oldName
		}
	}
	if err := applyRetypeUsing(cs, table, directives.RetypeUsing); err != nil {
		return err
	}
	if err := applyNotNullVia(cs, table, directives); err != nil {
		return err
	}
	if err := applyBackfill(cs, table, directives.Backfill); err != nil {
		return err
	}
	for conName, oldName := range directives.Constraints {
		if con, ok := table.Constraints.GetOk(conName); ok {
			con.RenameFrom = &oldName
		} else if fk, ok := table.ForeignKeys.GetOk(conName); ok {
			fk.RenameFrom = &oldName
		}
	}
	return nil
}

// applyRetypeUsing sets the -- pista:retype-using expressions on the table's
// columns.
func applyRetypeUsing(cs *pg_query.CreateStmt, table *model.Table, retypeUsing map[string]string) error {
	// The columns go in the table's order, so the error names the same
	// column on every run.
	for colName, col := range table.Columns.All() {
		value, ok := retypeUsing[colName]
		if !ok {
			continue
		}
		expr, ok := parseDirectiveExpr(value)
		if !ok {
			return &locatedError{
				msg:    "-- pista:retype-using: column " + table.FQTN() + "." + model.Ident(colName) + ": " + value + " is not a single expression",
				offset: int(columnDefLocation(cs, colName)),
			}
		}
		col.RetypeUsing = &expr
	}
	return nil
}

// applyNotNullVia sets -- pista:not-null-via-check and
// -- pista:not-null-via-not-valid on the table's columns. A column takes one
// of them at most.
func applyNotNullVia(cs *pg_query.CreateStmt, table *model.Table, directives *inlineDirectives) error {
	for colName, col := range table.Columns.All() {
		col.NotNullViaCheck = directives.NotNullViaCheck[colName]
		col.NotNullViaNotValid = directives.NotNullViaNotValid[colName]
		if col.NotNullViaCheck && col.NotNullViaNotValid {
			return &locatedError{
				msg:    "column " + table.FQTN() + "." + model.Ident(colName) + ": -- pista:not-null-via-check and -- pista:not-null-via-not-valid cannot be used together",
				offset: int(columnDefLocation(cs, colName)),
			}
		}
	}
	return nil
}

func (r *schemaReader) readView(s *schemaStmt, stmt *pg_query.ViewStmt) error {
	view, err := parseViewStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	return r.addView(s, view, "view")
}

func (r *schemaReader) readMatView(s *schemaStmt, stmt *pg_query.CreateTableAsStmt) error {
	// CREATE TABLE AS shares this statement type and is not read.
	if stmt.Objtype != pg_query.ObjectType_OBJECT_MATVIEW {
		r.warnIgnored(s)
		return nil
	}
	view, err := parseCreateMatViewStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	return r.addView(s, view, "materialized view")
}

func (r *schemaReader) addView(s *schemaStmt, view *model.View, kind string) error {
	fqvn := view.FQVN()
	view.RenameFrom = r.qualifiedRenameFrom(s)
	view.Ignore = s.ignore
	r.addMeta(MetaObject{View: true, Name: fqvn}, s)
	target := LintTarget{Kind: LintView, Table: fqvn}
	r.addLintIgnores([]LintTarget{target}, s.lintIgnore)
	r.addPosition(target, s.offset)
	return setUnique(r.result.Views, fqvn, kind, view, "", s.offset)
}

func (r *schemaReader) readIndex(s *schemaStmt, stmt *pg_query.IndexStmt) error {
	// Parsing the statement fills in the name.
	unnamed := stmt.Idxname == ""
	idx, err := parseIndexStmt(stmt, s.raw, r.defaultSchema)
	if err != nil {
		return err
	}
	fqtn := idx.FQTN()
	if unnamed {
		r.result.AutoNamed[AutoNamedObject{Index: true, Table: fqtn, Name: idx.Name}] = true
	}
	idx.RenameFrom = s.unqualifiedRenameFrom()
	if s.replaces != "" {
		if s.renamedFrom != "" {
			return s.errorf("-- pista:replaces cannot be combined with -- pista:renamed-from")
		}
		replaces := normalizeUnqualifiedDirective(s.replaces)
		if replaces == idx.Name {
			return s.errorf("index %s cannot replace itself", model.Ident(idx.Name))
		}
		idx.Replaces = &replaces
	}
	if s.concurrently {
		idx.Concurrently = true
	}
	target := LintTarget{Kind: LintIndex, Table: fqtn, Name: idx.Name}
	r.addLintIgnores([]LintTarget{target}, s.lintIgnore)
	r.addPosition(target, s.offset)

	if t, ok := r.result.Tables.GetOk(fqtn); ok {
		return setUnique(t.Indexes, idx.Name, "index", idx, fqtn, s.offset)
	}
	v, ok := r.result.Views.GetOk(fqtn)
	if !ok {
		return undeclared("CREATE INDEX "+idx.Name, "table or materialized view", fqtn, s.offset)
	}
	// PostgreSQL refuses an index on a plain view.
	if !v.Materialized {
		return s.errorf("CREATE INDEX %s: %s is a view, which cannot hold an index", idx.Name, fqtn)
	}
	return setUnique(v.Indexes, idx.Name, "index", idx, fqtn, s.offset)
}

func (r *schemaReader) readAlterTable(s *schemaStmt, stmt *pg_query.AlterTableStmt) error {
	schema := stmt.Relation.Schemaname
	if schema == "" {
		schema = r.defaultSchema
	}
	fqtn := model.Ident(schema, stmt.Relation.Relname)
	table, ok := r.result.Tables.GetOk(fqtn)
	if !ok {
		// ALTER INDEX, ALTER VIEW and ALTER MATERIALIZED VIEW share
		// this statement type, name no table, and are not read. Nor
		// is ALTER TABLE on a view, a materialized view or a
		// sequence, which PostgreSQL accepts and pg_dump writes for
		// a view column's default. IF EXISTS is about the database,
		// not the file, so it does not excuse a missing declaration.
		if stmt.Objtype != pg_query.ObjectType_OBJECT_TABLE || r.result.Views.Has(fqtn) || r.result.Sequences.Has(fqtn) {
			r.warnIgnored(s)
			return nil
		}
		return undeclared("ALTER TABLE "+fqtn, "table", fqtn, s.offset)
	}

	// A table marked -- pista:ignore is out of the diff, so an
	// action dropped from it, or a trigger or column it does not
	// declare, cannot mislead the plan.
	if !table.Ignore {
		if err := checkAlterTableTargets(stmt, table, fqtn, s.offset); err != nil {
			return err
		}
		warnIgnoredAlterTableCmds(r.sql, r.loc, s.raw, stmt)
	}

	// RLS toggles, trigger states, column storage and constraint
	// subcommands can coexist in one ALTER TABLE statement. Each
	// helper picks up only its own subtypes and walks the cmd list
	// independently, so run them all.
	applyAlterTableRLS(stmt, table)
	applyAlterTableTriggerState(stmt, table)
	applyAlterTableColumnStorage(stmt, table)
	if !table.Ignore {
		if err := foldAlterTableNotNulls(stmt, table); err != nil {
			return err
		}
	}
	return r.addAlterTableConstraints(s, stmt, table)
}

func (r *schemaReader) addAlterTableConstraints(s *schemaStmt, stmt *pg_query.AlterTableStmt, table *model.Table) error {
	fqtn := table.FQTN()
	unnamed := unnamedConstraints(stmt)
	cons, fks, err := parseAlterTableConstraints(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	addAutoNamed(r.result.AutoNamed, fqtn, unnamed)
	// A rename directive names a single old object, so it cannot be
	// applied when one statement declares several constraints.
	if s.renamedFrom != "" && len(cons)+len(fks) > 1 {
		return fmt.Errorf("pista:renamed-from is ambiguous: ALTER TABLE %s adds %d constraints in one statement", fqtn, len(cons)+len(fks))
	}
	var fkTargets []LintTarget
	for _, fk := range fks {
		fk.RenameFrom = s.unqualifiedRenameFrom()
		if err := setUnique(table.ForeignKeys, fk.Name, "foreign key", fk, fqtn, s.offset); err != nil {
			return err
		}
		target := LintTarget{Kind: LintForeignKey, Table: fqtn, Name: fk.Name}
		fkTargets = append(fkTargets, target)
		r.addPosition(target, s.offset)
	}
	r.addLintIgnores(fkTargets, s.lintIgnore)
	for _, con := range cons {
		con.RenameFrom = s.unqualifiedRenameFrom()
		if err := setUnique(table.Constraints, con.Name, "constraint", con, fqtn, s.offset); err != nil {
			return err
		}
		applyPrimaryKeyNotNull(table, con)
	}
	return nil
}

func (r *schemaReader) readPolicy(s *schemaStmt, stmt *pg_query.CreatePolicyStmt) error {
	policy, err := parseCreatePolicyStmt(stmt, r.defaultSchema, r.result.Tables, s.offset)
	if err != nil {
		return err
	}
	policy.RenameFrom = s.unqualifiedRenameFrom()
	return nil
}

func (r *schemaReader) readTrigger(s *schemaStmt, stmt *pg_query.CreateTrigStmt) error {
	trg, err := parseCreateTrigStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	trg.RenameFrom = s.unqualifiedRenameFrom()
	return attachTrigger(trg, r.result.Tables, r.result.Views, s.offset)
}

func (r *schemaReader) readSequence(s *schemaStmt, stmt *pg_query.CreateSeqStmt) error {
	seq, err := parseCreateSeqStmt(stmt, r.defaultSchema)
	if err != nil {
		return err
	}
	seq.RenameFrom = r.qualifiedRenameFrom(s)
	seq.Ignore = s.ignore
	return setUnique(r.result.Sequences, seq.FQN(), "sequence", seq, "", s.offset)
}

func (r *schemaReader) readAlterSequence(s *schemaStmt, stmt *pg_query.AlterSeqStmt) error {
	seq, err := applyAlterSeqOwnedBy(stmt, r.defaultSchema, r.result.Sequences, s.offset)
	if err != nil {
		return err
	}
	// A sequence marked -- pista:ignore is out of the diff, so an
	// option dropped from it cannot mislead the plan.
	if seq != nil && !seq.Ignore {
		warnIgnoredAlterSeqOptions(r.sql, r.loc, s.raw, stmt)
	}
	return nil
}

func (r *schemaReader) readRoutine(s *schemaStmt, stmt *pg_query.CreateFunctionStmt) error {
	routine, err := parseCreateFunctionStmt(stmt, r.defaultSchema)
	if errors.Is(err, ErrUnsupportedRoutine) {
		// A routine pistachio reads but does not manage. The catalog
		// skips the same ones, so warning and dropping it here keeps
		// both sides of the diff in step.
		r.warnIgnored(s)
		return nil
	}
	if err != nil {
		return err
	}
	// The parser sets Ignore itself for a routine it reads but cannot
	// compare, so this must not clear it.
	routine.Ignore = routine.Ignore || s.ignore
	return setUnique(r.result.Routines, routine.FQRN(), "routine", routine, "", s.offset)
}
