package parser

import (
	"fmt"
	"regexp"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/pistachio/internal/pgast"
)

// ObjectSQL is the text of the statements that define one object, in the
// order they were written.
type ObjectSQL struct {
	Schema string
	Name   string
	SQL    string
}

// splitKind separates the namespaces an object's file is keyed in. A routine
// can share its name with a relation; a type cannot, since a relation has a
// row type of the same name.
type splitKind int

const (
	splitRelation splitKind = iota
	splitRoutine
)

type splitKey struct {
	kind   splitKind
	schema string
	name   string
}

type splitStmt struct {
	key  splitKey
	text string
}

// sameLineComment matches a "--" comment on the line a statement's semicolon
// ends. The parser counts it in the next statement, but it belongs to the
// one before.
var sameLineComment = regexp.MustCompile(`^[ \t]*--[^\n]*`)

// SplitObjects groups the statements of sources by the object they define or
// change: a table with its indexes, constraints, triggers, policies and
// comments, a sequence with its OWNED BY, and so on. Each statement keeps the
// text it was written with, comments and directives included. A statement
// that belongs to no object is an error.
func SplitObjects(sources []Source, defaultSchema string) ([]*ObjectSQL, error) {
	var stmts []*splitStmt
	indexes := map[splitKey]splitKey{}

	for _, source := range sources {
		ss, err := splitSource(source, defaultSchema, indexes)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, ss...)
	}

	var objs []*ObjectSQL
	byKey := map[splitKey]*ObjectSQL{}
	texts := map[*ObjectSQL][]string{}

	for _, s := range stmts {
		key := s.key
		// COMMENT ON INDEX and ALTER INDEX name the index alone. The index
		// goes with the relation it is built on.
		if owner, ok := indexes[key]; ok {
			key = owner
		}
		obj, ok := byKey[key]
		if !ok {
			obj = &ObjectSQL{Schema: key.schema, Name: key.name}
			byKey[key] = obj
			objs = append(objs, obj)
		}
		texts[obj] = append(texts[obj], s.text)
	}

	for _, obj := range objs {
		obj.SQL = strings.Join(texts[obj], "\n\n") + "\n"
	}

	return objs, nil
}

func splitSource(source Source, defaultSchema string, indexes map[splitKey]splitKey) ([]*splitStmt, error) {
	sql := source.SQL
	if end := unterminatedEnd(sql); end >= 0 {
		return nil, annotateError(&locatedError{msg: "statement must end with a semicolon", offset: end}, sql, []fileSpan{{path: source.Name}})
	}

	tree, err := pgast.Parse(sql)
	if err != nil {
		return nil, annotateError(err, sql, []fileSpan{{path: source.Name}})
	}

	stmts := make([]*splitStmt, 0, len(tree.Stmts))

	for i, raw := range tree.Stmts {
		// Every statement ends with a semicolon, checked above, so none
		// runs to the end of the input with a length of 0.
		start := int(raw.StmtLocation)
		end := start + int(raw.StmtLen)
		text := sql[start:end]

		if i > 0 {
			if m := sameLineComment.FindString(text); m != "" {
				stmts[len(stmts)-1].text += strings.TrimRight(m, " \t\r")
				text = text[len(m):]
			}
		}

		key, ok := splitTarget(raw.Stmt, defaultSchema, indexes)
		if !ok {
			return nil, annotateError(&locatedError{
				msg:    "statement belongs to no object: " + ignoredStmtSnippet(sql, raw),
				offset: int(stmtStart(sql, raw)),
			}, sql, []fileSpan{{path: source.Name}})
		}

		text = strings.TrimSpace(text) + ";"
		stmts = append(stmts, &splitStmt{key: key, text: text})

		// Text after the last statement holds only comments. It stays at the
		// end of that statement's file.
		if i == len(tree.Stmts)-1 {
			rest := strings.TrimLeft(sql[end:], ";")
			if m := sameLineComment.FindString(rest); m != "" {
				stmts[len(stmts)-1].text += strings.TrimRight(m, " \t\r")
				rest = rest[len(m):]
			}
			if rest = strings.TrimSpace(rest); rest != "" {
				stmts[len(stmts)-1].text += "\n\n" + rest
			}
		}
	}

	if len(tree.Stmts) == 0 && strings.TrimSpace(sql) != "" {
		return nil, fmt.Errorf("%s: no statement to split", source.Name)
	}

	return stmts, nil
}

// splitTarget returns the object a statement defines or changes. An index
// is recorded in indexes, so a later statement that names it alone finds the
// relation it is built on.
func splitTarget(node *pg_query.Node, defaultSchema string, indexes map[splitKey]splitKey) (splitKey, bool) {
	rel := func(rv *pg_query.RangeVar) (splitKey, bool) {
		if rv == nil {
			return splitKey{}, false
		}
		schema := rv.Schemaname
		if schema == "" {
			schema = defaultSchema
		}
		return splitKey{kind: splitRelation, schema: schema, name: rv.Relname}, true
	}
	typ := func(names []*pg_query.Node) (splitKey, bool) {
		schema, name := splitTypeName(names, defaultSchema)
		return splitKey{kind: splitRelation, schema: schema, name: name}, name != ""
	}
	routine := func(names []*pg_query.Node) (splitKey, bool) {
		schema, name, err := splitFuncName(names, defaultSchema)
		return splitKey{kind: splitRoutine, schema: schema, name: name}, err == nil
	}

	switch n := node.Node.(type) {
	case *pg_query.Node_CreateStmt:
		return rel(n.CreateStmt.Relation)
	case *pg_query.Node_IndexStmt:
		key, ok := rel(n.IndexStmt.Relation)
		if ok && n.IndexStmt.Idxname != "" {
			indexes[splitKey{kind: splitRelation, schema: key.schema, name: n.IndexStmt.Idxname}] = key
		}
		return key, ok
	case *pg_query.Node_AlterTableStmt:
		return rel(n.AlterTableStmt.Relation)
	case *pg_query.Node_CreateTrigStmt:
		return rel(n.CreateTrigStmt.Relation)
	case *pg_query.Node_CreatePolicyStmt:
		return rel(n.CreatePolicyStmt.Table)
	case *pg_query.Node_ViewStmt:
		return rel(n.ViewStmt.View)
	case *pg_query.Node_CreateTableAsStmt:
		return rel(n.CreateTableAsStmt.GetInto().GetRel())
	case *pg_query.Node_CreateSeqStmt:
		return rel(n.CreateSeqStmt.Sequence)
	case *pg_query.Node_AlterSeqStmt:
		return rel(n.AlterSeqStmt.Sequence)
	case *pg_query.Node_CreateEnumStmt:
		return typ(n.CreateEnumStmt.TypeName)
	case *pg_query.Node_CreateDomainStmt:
		return typ(n.CreateDomainStmt.Domainname)
	case *pg_query.Node_AlterDomainStmt:
		return typ(n.AlterDomainStmt.TypeName)
	case *pg_query.Node_CompositeTypeStmt:
		return rel(n.CompositeTypeStmt.Typevar)
	case *pg_query.Node_CreateFunctionStmt:
		return routine(n.CreateFunctionStmt.Funcname)
	case *pg_query.Node_CommentStmt:
		return commentTarget(n.CommentStmt, defaultSchema, typ, routine)
	}

	return splitKey{}, false
}

func commentTarget(cs *pg_query.CommentStmt, defaultSchema string, typ, routine func([]*pg_query.Node) (splitKey, bool)) (splitKey, bool) {
	relation := func(names []string) (splitKey, bool) {
		if len(names) == 0 {
			return splitKey{}, false
		}
		schema, name := schemaName(names, defaultSchema)
		return splitKey{kind: splitRelation, schema: schema, name: name}, true
	}

	switch cs.Objtype {
	case pg_query.ObjectType_OBJECT_TYPE, pg_query.ObjectType_OBJECT_DOMAIN:
		return typ(cs.Object.GetTypeName().GetNames())
	case pg_query.ObjectType_OBJECT_DOMCONSTRAINT:
		items := cs.Object.GetList().GetItems()
		if len(items) == 0 {
			return splitKey{}, false
		}
		return typ(items[0].GetTypeName().GetNames())
	case pg_query.ObjectType_OBJECT_FUNCTION, pg_query.ObjectType_OBJECT_PROCEDURE:
		return routine(cs.Object.GetObjectWithArgs().GetObjname())
	}

	names := stringVals(cs.Object.GetList().GetItems())

	switch cs.Objtype {
	case pg_query.ObjectType_OBJECT_TABLE, pg_query.ObjectType_OBJECT_VIEW, pg_query.ObjectType_OBJECT_MATVIEW,
		pg_query.ObjectType_OBJECT_SEQUENCE, pg_query.ObjectType_OBJECT_INDEX:
		return relation(names)
	case pg_query.ObjectType_OBJECT_COLUMN, pg_query.ObjectType_OBJECT_TABCONSTRAINT,
		pg_query.ObjectType_OBJECT_TRIGGER, pg_query.ObjectType_OBJECT_POLICY:
		if len(names) < 2 {
			return splitKey{}, false
		}
		return relation(names[:len(names)-1])
	}

	return splitKey{}, false
}
