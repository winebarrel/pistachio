package pistachio

import (
	"os"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/lint"
	"github.com/winebarrel/pistachio/model"
)

// --plan-rules checks each statement of the plan against rules the user
// writes in CEL, and refuses the plan as --refuse-hazard does when a rule is
// false. What a rule reads comes from the parse tree of the statement and the
// classification --explain makes, so a rename or a -- pista:replaces is
// already resolved to the statements it runs. A skipped drop, the pre-SQL and
// a -- pista:execute statement are not checked.

// loadPlanRules reads the files --plan-rules names, or returns nil when it
// names none. Each command calls it before it connects, so a rule that does
// not compile fails without a database.
func loadPlanRules(paths []string) (*lint.PlanLinter, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	return lint.LoadPlan(paths, os.Stderr)
}

// lintStmts checks the statements against the plan rules and returns the
// violations by the position of the statement.
func lintStmts(rules *lint.PlanLinter, result *diffAllResult, parsed []*pg_query.Node, effects []explainEffect) (map[int][]lint.PlanViolation, error) {
	if rules == nil {
		return nil, nil
	}

	indexTables := indexTableNames(result.Current, result.Desired)
	stmts := make([]lint.Statement, len(parsed))
	created := map[string]bool{}
	for i, node := range parsed {
		s := describeStmt(node)
		s.SQL = result.Stmts[i]
		s.Touch = strings.ReplaceAll(effects[i].touch.String(), " ", "_")
		if s.Touch == "" {
			s.Touch = "none"
		}
		s.Blocks = blocksName(effects[i].block)
		if s.Kind == "index" && s.Table == "" {
			s.Table = indexTables[model.Ident(s.Schema, s.Name)]
		}
		if s.Kind == "type" {
			s.Kind = typeKind(result, model.Ident(s.Schema, s.Name))
		}
		if s.Action == "create" && (s.Kind == "table" || s.Kind == "materialized_view") {
			created[model.Ident(s.Schema, s.Table)] = true
		}
		stmts[i] = s
	}
	for i := range stmts {
		stmts[i].NewTable = created[model.Ident(stmts[i].Schema, stmts[i].Table)]
	}

	found, err := rules.Run(stmts)
	if err != nil {
		return nil, err
	}
	violations := map[int][]lint.PlanViolation{}
	for _, v := range found {
		violations[v.Index] = append(violations[v.Index], v)
	}
	return violations, nil
}

// planViolationComment renders the line written above a statement a rule
// refuses. A message written over several lines is folded into one, since a
// second line would end the comment and run as SQL.
func planViolationComment(v lint.PlanViolation) string {
	return "-- refused: " + v.Rule + ": " + strings.Join(strings.Fields(v.Message), " ")
}

func blocksName(k blockKind) string {
	switch k {
	case blockWrites:
		return "writes"
	case blockAll:
		return "reads_and_writes"
	}
	return "nothing"
}

// typeKind tells an enum from a composite type for a statement that says TYPE
// alone, such as DROP TYPE.
func typeKind(result *diffAllResult, key string) string {
	if result.Current.Enums.Has(key) || result.Desired.Enums.Has(key) {
		return "enum"
	}
	return "composite_type"
}

// indexTableNames maps each index to the name of the relation it is on. A
// statement such as DROP INDEX names the index alone. The renames run first,
// so a relation of the current side goes under its new name, and an index
// renamed by the plan is found on the desired side.
func indexTableNames(current, desired *schemaObjects) map[string]string {
	names := map[string]string{}
	add := func(indexes *orderedmap.Map[string, *model.Index], table string) {
		for idx := range indexes.Values() {
			names[model.Ident(idx.Schema, idx.Name)] = table
		}
	}

	renamed := map[string]string{}
	for t := range desired.Tables.Values() {
		add(t.Indexes, t.Name)
		if t.RenameFrom != nil {
			renamed[*t.RenameFrom] = t.Name
		}
	}
	for v := range desired.Views.Values() {
		add(v.Indexes, v.Name)
		if v.RenameFrom != nil {
			renamed[*v.RenameFrom] = v.Name
		}
	}
	nameOf := func(key, name string) string {
		if to, ok := renamed[key]; ok {
			return to
		}
		return name
	}
	for key, t := range current.Tables.All() {
		add(t.Indexes, nameOf(key, t.Name))
	}
	for key, v := range current.Views.All() {
		add(v.Indexes, nameOf(key, v.Name))
	}
	return names
}

// describeStmt reads the fields of a plan rule's stmt that the statement
// itself holds. Kind is "type" where the statement says TYPE alone.
func describeStmt(node *pg_query.Node) lint.Statement {
	relation := func(action, kind string, rv *pg_query.RangeVar) lint.Statement {
		s := lint.Statement{Action: action, Kind: kind, Schema: rv.GetSchemaname(), Name: rv.GetRelname()}
		if isTableKind(kind) {
			s.Table = s.Name
		}
		return s
	}
	member := func(action, kind string, rv *pg_query.RangeVar, name string) lint.Statement {
		return lint.Statement{Action: action, Kind: kind, Schema: rv.GetSchemaname(), Table: rv.GetRelname(), Name: name}
	}
	named := func(action, kind string, names []*pg_query.Node) lint.Statement {
		return namedStmt(action, kind, nameParts(names))
	}

	switch {
	case node.GetCreateStmt() != nil:
		return relation("create", "table", node.GetCreateStmt().GetRelation())
	case node.GetViewStmt() != nil:
		return relation("create", "view", node.GetViewStmt().GetView())
	case node.GetCreateTableAsStmt() != nil:
		return relation("create", "materialized_view", node.GetCreateTableAsStmt().GetInto().GetRel())
	case node.GetCreateSeqStmt() != nil:
		return relation("create", "sequence", node.GetCreateSeqStmt().GetSequence())
	case node.GetAlterSeqStmt() != nil:
		return relation("alter", "sequence", node.GetAlterSeqStmt().GetSequence())
	case node.GetIndexStmt() != nil:
		is := node.GetIndexStmt()
		s := member("create", "index", is.GetRelation(), is.GetIdxname())
		s.Concurrently = is.GetConcurrent()
		return s
	case node.GetCreateTrigStmt() != nil:
		return member("create", "trigger", node.GetCreateTrigStmt().GetRelation(), node.GetCreateTrigStmt().GetTrigname())
	case node.GetCreatePolicyStmt() != nil:
		return member("create", "policy", node.GetCreatePolicyStmt().GetTable(), node.GetCreatePolicyStmt().GetPolicyName())
	case node.GetAlterPolicyStmt() != nil:
		return member("alter", "policy", node.GetAlterPolicyStmt().GetTable(), node.GetAlterPolicyStmt().GetPolicyName())
	case node.GetCompositeTypeStmt() != nil:
		return relation("create", "composite_type", node.GetCompositeTypeStmt().GetTypevar())
	case node.GetCreateEnumStmt() != nil:
		return named("create", "enum", node.GetCreateEnumStmt().GetTypeName())
	case node.GetAlterEnumStmt() != nil:
		return named("alter", "enum", node.GetAlterEnumStmt().GetTypeName())
	case node.GetCreateDomainStmt() != nil:
		return named("create", "domain", node.GetCreateDomainStmt().GetDomainname())
	case node.GetAlterDomainStmt() != nil:
		return named("alter", "domain", node.GetAlterDomainStmt().GetTypeName())
	case node.GetCreateFunctionStmt() != nil:
		return named("create", "routine", node.GetCreateFunctionStmt().GetFuncname())
	case node.GetAlterTableStmt() != nil:
		as := node.GetAlterTableStmt()
		kind := objectKinds[as.GetObjtype()]
		if kind == "type" {
			// ALTER TYPE with these actions takes a composite type only.
			kind = "composite_type"
		}
		s := relation("alter", kind, as.GetRelation())
		for _, n := range as.GetCmds() {
			s.Actions = append(s.Actions, describeAction(n.GetAlterTableCmd()))
		}
		return s
	case node.GetRenameStmt() != nil:
		rs := node.GetRenameStmt()
		kind := objectKinds[rs.GetRenameType()]
		var s lint.Statement
		switch {
		case rs.GetRelation() == nil:
			s = namedStmt("rename", kind, objectParts(rs.GetObject()))
			// A constraint of a domain comes with the domain as the object.
			if rs.GetSubname() != "" {
				s.Name = rs.GetSubname()
			}
		case rs.GetSubname() != "":
			s = member("rename", kind, rs.GetRelation(), rs.GetSubname())
		default:
			s = relation("rename", kind, rs.GetRelation())
		}
		s.NewName = rs.GetNewname()
		return s
	case node.GetDropStmt() != nil:
		// The diff drops one object per statement.
		ds := node.GetDropStmt()
		s := namedStmt("drop", objectKinds[ds.GetRemoveType()], objectParts(ds.GetObjects()[0]))
		s.Concurrently = ds.GetConcurrent()
		return s
	case node.GetCommentStmt() != nil:
		cs := node.GetCommentStmt()
		return namedStmt("comment", objectKinds[cs.GetObjtype()], objectParts(cs.GetObject()))
	}
	return lint.Statement{}
}

// objectKinds names the object types pistachio writes statements for.
var objectKinds = map[pg_query.ObjectType]string{
	pg_query.ObjectType_OBJECT_TABLE:         "table",
	pg_query.ObjectType_OBJECT_VIEW:          "view",
	pg_query.ObjectType_OBJECT_MATVIEW:       "materialized_view",
	pg_query.ObjectType_OBJECT_INDEX:         "index",
	pg_query.ObjectType_OBJECT_SEQUENCE:      "sequence",
	pg_query.ObjectType_OBJECT_TYPE:          "type",
	pg_query.ObjectType_OBJECT_DOMAIN:        "domain",
	pg_query.ObjectType_OBJECT_FUNCTION:      "routine",
	pg_query.ObjectType_OBJECT_PROCEDURE:     "routine",
	pg_query.ObjectType_OBJECT_TRIGGER:       "trigger",
	pg_query.ObjectType_OBJECT_POLICY:        "policy",
	pg_query.ObjectType_OBJECT_COLUMN:        "column",
	pg_query.ObjectType_OBJECT_ATTRIBUTE:     "attribute",
	pg_query.ObjectType_OBJECT_TABCONSTRAINT: "constraint",
	pg_query.ObjectType_OBJECT_DOMCONSTRAINT: "domain_constraint",
}

func isTableKind(kind string) bool {
	return kind == "table" || kind == "view" || kind == "materialized_view"
}

// namedStmt describes a statement that names its object by the parts of a
// qualified name. The name of an object on a table comes after the table's.
func namedStmt(action, kind string, parts []string) lint.Statement {
	s := lint.Statement{Action: action, Kind: kind}
	if n := len(parts); n > 0 {
		s.Name = parts[n-1]
		parts = parts[:n-1]
	}
	switch kind {
	case "column", "constraint", "trigger", "policy":
		if n := len(parts); n > 0 {
			s.Table = parts[n-1]
			parts = parts[:n-1]
		}
	}
	if n := len(parts); n > 0 {
		s.Schema = parts[n-1]
	}
	if isTableKind(kind) {
		s.Table = s.Name
	}
	return s
}

// objectParts returns the parts of the name a DROP, a COMMENT or a RENAME
// carries, which objectIdent joins.
func objectParts(node *pg_query.Node) []string {
	switch {
	case node.GetTypeName() != nil:
		return nameParts(node.GetTypeName().GetNames())
	case node.GetObjectWithArgs() != nil:
		return nameParts(node.GetObjectWithArgs().GetObjname())
	}

	items := node.GetList().GetItems()
	// COMMENT ON CONSTRAINT ... ON DOMAIN puts the domain ahead of the name as
	// a type name.
	if len(items) == 2 && items[0].GetTypeName() != nil {
		schema := nameParts(items[0].GetTypeName().GetNames())
		return append(schema[:len(schema)-1], items[1].GetString_().GetSval())
	}
	return nameParts(items)
}

func nameParts(names []*pg_query.Node) []string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = n.GetString_().GetSval()
	}
	return parts
}

// alterActions names the actions of ALTER TABLE that pistachio writes.
var alterActions = map[pg_query.AlterTableType]string{
	pg_query.AlterTableType_AT_AddColumn:          "add_column",
	pg_query.AlterTableType_AT_DropColumn:         "drop_column",
	pg_query.AlterTableType_AT_AlterColumnType:    "set_type",
	pg_query.AlterTableType_AT_SetNotNull:         "set_not_null",
	pg_query.AlterTableType_AT_DropNotNull:        "drop_not_null",
	pg_query.AlterTableType_AT_SetExpression:      "set_expression",
	pg_query.AlterTableType_AT_AddIdentity:        "add_identity",
	pg_query.AlterTableType_AT_SetIdentity:        "set_identity",
	pg_query.AlterTableType_AT_DropIdentity:       "drop_identity",
	pg_query.AlterTableType_AT_SetStorage:         "set_storage",
	pg_query.AlterTableType_AT_SetCompression:     "set_compression",
	pg_query.AlterTableType_AT_AddConstraint:      "add_constraint",
	pg_query.AlterTableType_AT_AlterConstraint:    "alter_constraint",
	pg_query.AlterTableType_AT_ValidateConstraint: "validate_constraint",
	pg_query.AlterTableType_AT_DropConstraint:     "drop_constraint",
	pg_query.AlterTableType_AT_EnableRowSecurity:  "enable_row_security",
	pg_query.AlterTableType_AT_DisableRowSecurity: "disable_row_security",
	pg_query.AlterTableType_AT_ForceRowSecurity:   "force_row_security",
	pg_query.AlterTableType_AT_NoForceRowSecurity: "no_force_row_security",
	pg_query.AlterTableType_AT_EnableTrig:         "enable_trigger",
	pg_query.AlterTableType_AT_EnableAlwaysTrig:   "enable_always_trigger",
	pg_query.AlterTableType_AT_EnableReplicaTrig:  "enable_replica_trigger",
	pg_query.AlterTableType_AT_DisableTrig:        "disable_trigger",
	pg_query.AlterTableType_AT_SetLogged:          "set_logged",
	pg_query.AlterTableType_AT_SetUnLogged:        "set_unlogged",
	pg_query.AlterTableType_AT_SetRelOptions:      "set_storage_params",
	pg_query.AlterTableType_AT_ResetRelOptions:    "reset_storage_params",
}

func describeAction(cmd *pg_query.AlterTableCmd) lint.Action {
	a := lint.Action{Action: alterActions[cmd.GetSubtype()], Name: cmd.GetName()}
	switch cmd.GetSubtype() {
	case pg_query.AlterTableType_AT_ColumnDefault:
		a.Action = "set_default"
		if cmd.GetDef() == nil {
			a.Action = "drop_default"
		}
	case pg_query.AlterTableType_AT_AddColumn:
		a.Name = cmd.GetDef().GetColumnDef().GetColname()
	case pg_query.AlterTableType_AT_AddConstraint:
		a.Name = cmd.GetDef().GetConstraint().GetConname()
	case pg_query.AlterTableType_AT_AlterConstraint:
		a.Name = cmd.GetDef().GetAtalterConstraint().GetConname()
	}
	return a
}
