package pgast_test

import (
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/internal/pgast"
)

func TestParseConstraintDef_Unique(t *testing.T) {
	con := pgast.ParseConstraintDef("UNIQUE (email)")
	require.NotNil(t, con)
	require.Len(t, con.Keys, 1)
	assert.Equal(t, "email", con.Keys[0].GetString_().Sval)
}

func TestParseConstraintDef_Invalid(t *testing.T) {
	assert.Nil(t, pgast.ParseConstraintDef("not a valid def"))
	assert.Nil(t, pgast.ParseConstraintDef(""))
}

func TestParseConstraintDefStrict_Error(t *testing.T) {
	_, _, err := pgast.ParseConstraintDefStrict("not a valid def")
	require.Error(t, err)
}

func TestDeparseConstraintDef_RoundTrip(t *testing.T) {
	result, _, err := pgast.ParseConstraintDefStrict("UNIQUE (email)")
	require.NoError(t, err)
	got, err := pgast.DeparseConstraintDef(result)
	require.NoError(t, err)
	assert.Equal(t, "UNIQUE (email)", got)
}

func TestParse_LeadingCommentsBelongToStatement(t *testing.T) {
	sql := "-- a\nSELECT 1;\n\n-- b\nSELECT 2 /* c */ ;\n/* d */ SELECT 3"
	result, err := pgast.Parse(sql)
	require.NoError(t, err)
	require.Len(t, result.Stmts, 3)

	var got []string
	for _, stmt := range result.Stmts {
		end := stmt.StmtLocation + stmt.StmtLen
		if stmt.StmtLen == 0 {
			end = int32(len(sql))
		}
		got = append(got, sql[stmt.StmtLocation:end])
	}
	assert.Equal(t, []string{
		"-- a\nSELECT 1",
		"\n\n-- b\nSELECT 2 /* c */ ",
		"\n/* d */ SELECT 3",
	}, got)
}

// libpg_query does not count an empty statement in the one before it, so a
// statement after ";;" would otherwise start at the second semicolon.
func TestParse_EmptyStatement(t *testing.T) {
	sql := ";SELECT 1;;\n-- a\nSELECT 2 /* ; */;\n;-- b\nSELECT 3"
	result, err := pgast.Parse(sql)
	require.NoError(t, err)
	require.Len(t, result.Stmts, 3)

	var got []string
	for _, stmt := range result.Stmts {
		end := stmt.StmtLocation + stmt.StmtLen
		if stmt.StmtLen == 0 {
			end = int32(len(sql))
		}
		got = append(got, sql[stmt.StmtLocation:end])
	}
	assert.Equal(t, []string{
		"SELECT 1",
		"\n-- a\nSELECT 2 /* ; */",
		"-- b\nSELECT 3",
	}, got)
}

func TestParse_Error(t *testing.T) {
	_, err := pgast.Parse("SELEC 1")
	require.Error(t, err)
}

func TestWalkExprColumnRefs_CollectsAndMutates(t *testing.T) {
	con := pgast.ParseConstraintDef("CHECK ((qty > 0 AND qty < 1000))")
	require.NotNil(t, con)

	var seen []string
	pgast.WalkExprColumnRefs(con.RawExpr, func(s *pg_query.String) {
		seen = append(seen, s.Sval)
	})
	assert.Equal(t, []string{"qty", "qty"}, seen)

	// Mutate via visitor.
	pgast.WalkExprColumnRefs(con.RawExpr, func(s *pg_query.String) {
		if s.Sval == "qty" {
			s.Sval = "quantity"
		}
	})
	var after []string
	pgast.WalkExprColumnRefs(con.RawExpr, func(s *pg_query.String) {
		after = append(after, s.Sval)
	})
	assert.Equal(t, []string{"quantity", "quantity"}, after)
}

// collectRefs is a small helper that returns all unqualified column refs
// in the RawExpr of a CHECK constraint definition.
func collectRefs(t *testing.T, def string) []string {
	t.Helper()
	con := pgast.ParseConstraintDef(def)
	require.NotNil(t, con)
	var refs []string
	pgast.WalkExprColumnRefs(con.RawExpr, func(s *pg_query.String) {
		refs = append(refs, s.Sval)
	})
	return refs
}

func TestWalkExprColumnRefs_TypeCast(t *testing.T) {
	assert.Equal(t, []string{"col"}, collectRefs(t, "CHECK ((col::text = 'x'))"))
}

func TestWalkExprColumnRefs_FuncCall(t *testing.T) {
	assert.Equal(t, []string{"col"}, collectRefs(t, "CHECK ((lower(col) = 'x'))"))
}

func TestWalkExprColumnRefs_NullTest(t *testing.T) {
	assert.Equal(t, []string{"col"}, collectRefs(t, "CHECK ((col IS NULL))"))
}

func TestWalkExprColumnRefs_Coalesce(t *testing.T) {
	assert.Equal(t, []string{"col"}, collectRefs(t, "CHECK ((COALESCE(col, 0) > 0))"))
}

func TestWalkExprColumnRefs_CaseExpr(t *testing.T) {
	assert.Equal(t, []string{"col"}, collectRefs(t,
		"CHECK (((CASE WHEN col > 0 THEN 1 ELSE 0 END) = 1))"))
}

func TestWalkExprColumnRefs_AnyArray(t *testing.T) {
	assert.Equal(t, []string{"status"}, collectRefs(t,
		"CHECK ((status = ANY (ARRAY['a'::text, 'b'::text])))"))
}

func TestWalkExprColumnRefs_InList(t *testing.T) {
	assert.Equal(t, []string{"status"}, collectRefs(t,
		"CHECK ((status IN ('a', 'b')))"))
}

// PostgreSQL names a CHECK constraint after the column its expression
// references, so a node kind the walker skips costs the constraint its column
// name. Each of these forms is named t_a_check by the server.
func TestWalkExprColumnRefs_Indirection(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((a[1] > 0))"))
}

func TestWalkExprColumnRefs_MinMaxExpr(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((GREATEST(a, 1) > 0))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((LEAST(a, 1) > 0))"))
}

func TestWalkExprColumnRefs_RowExpr(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((ROW(a) IS NOT NULL))"))
	assert.Equal(t, []string{"a", "b"}, collectRefs(t, "CHECK (((a, b) IS NOT NULL))"))
}

func TestWalkExprColumnRefs_BooleanTest(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((a IS TRUE))"))
}

func TestWalkExprColumnRefs_CollateClause(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, `CHECK (((a COLLATE "C") > 'x'))`))
}

func TestWalkExprColumnRefs_NamedArgExpr(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((f(x => a, y => 1) > 0))"))
}

func TestWalkExprColumnRefs_XmlExpr(t *testing.T) {
	// The element name lives in XmlExpr.Name, so only the column comes back.
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((xmlelement(name e, a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((xmlelement(name e, xmlattributes(a AS x)) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((xmlforest(a AS x) IS NOT NULL))"))
}

// An element name, an attribute alias and an argument name are written where
// a column name could be, so a walk that picked them up would name a
// constraint after the wrong one. Each of these has a column of that name on
// the same table.
func TestWalkExprColumnRefs_NamesAreNotColumns(t *testing.T) {
	assert.Equal(t, []string{"b"}, collectRefs(t, "CHECK ((xmlelement(name a, b) IS NOT NULL))"))
	assert.Equal(t, []string{"b"}, collectRefs(t, "CHECK ((xmlelement(name e, xmlattributes(b AS a)) IS NOT NULL))"))
	assert.Equal(t, []string{"b"}, collectRefs(t, "CHECK ((xmlforest(b AS a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((f(x => a, y => 1) > 0))"))
}

func TestWalkExprColumnRefs_XmlSerialize(t *testing.T) {
	// xmlserialize is its own node kind, not an XmlExpr. TypeName is a type,
	// so only the serialized expression is walked.
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((xmlserialize(content a AS text) > ''))"))
}

func TestWalkExprColumnRefs_NilSafe(t *testing.T) {
	pgast.WalkExprColumnRefs(nil, func(s *pg_query.String) {
		t.Fatal("visitor should not be invoked on nil node")
	})
}

func TestWalkExprColumnRefs_SkipsQualifiedRefs(t *testing.T) {
	// `t.col` should not be visited because the diff scope is local.
	con := pgast.ParseConstraintDef("CHECK ((t.col > 0))")
	require.NotNil(t, con)
	called := false
	pgast.WalkExprColumnRefs(con.RawExpr, func(s *pg_query.String) {
		called = true
	})
	assert.False(t, called)
}

// PostgreSQL 16 added the SQL/JSON constructors and 17 the query functions.
// pg_query parses both on any server, so these run everywhere; the names the
// server actually generates for the same expressions are pinned by
// testdata/plan/no_diff_json_constructors.yml.
func TestWalkExprColumnRefs_JSONConstructors(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_OBJECT('k': a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_ARRAY(a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_SCALAR(a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_SERIALIZE(a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON(a) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((a IS JSON))"))
}

// A JSON_OBJECT key is an expression too, so this reaches two columns and the
// generated name drops the column part, which is what the server does.
func TestWalkExprColumnRefs_JSONObjectKeyIsAColumn(t *testing.T) {
	assert.Equal(t, []string{"a", "b"}, collectRefs(t, "CHECK ((JSON_OBJECT(a: b) IS NOT NULL))"))
}

func TestWalkExprColumnRefs_JSONAggregates(t *testing.T) {
	assert.Equal(t, []string{"a", "b"}, collectRefs(t, "CHECK ((JSON_OBJECTAGG(a: b) IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_ARRAYAGG(a) IS NOT NULL))"))
}

func TestWalkExprColumnRefs_JSONQueryFunctions(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_VALUE(a, '$.x') IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((JSON_QUERY(a, '$.x') IS NOT NULL))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK (JSON_EXISTS(a, '$.x'))"))
}

// A PASSING argument's label sits where a column name could go, and the path
// is a string constant rather than a reference. Neither is a column.
func TestWalkExprColumnRefs_JSONPassingLabelIsNotAColumn(t *testing.T) {
	assert.Equal(t, []string{"a", "b"}, collectRefs(t,
		"CHECK ((JSON_VALUE(a, '$.x' PASSING b AS c) IS NOT NULL))"))
}

// The left-hand side of a sub-query predicate is in the local scope, so it is
// walked; the columns of the contained SELECT belong to another table and are
// not. A CHECK cannot hold one, but a view body can, and the walk is shared.
func TestWalkExprColumnRefs_SubLink(t *testing.T) {
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((a IN (SELECT b FROM other)))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((a = ANY (SELECT b FROM other)))"))
	assert.Equal(t, []string{"a"}, collectRefs(t, "CHECK ((COALESCE(a, 0) IN (SELECT b FROM other)))"))
}

func TestParseExpr_ParseError(t *testing.T) {
	_, _, err := pgast.ParseExpr(")))INVALID(((")
	require.Error(t, err)
}

func TestParseExpr_ReturnsTarget(t *testing.T) {
	result, target, err := pgast.ParseExpr("42")
	require.NoError(t, err)
	require.NotNil(t, result)
	require.NotNil(t, target)
	require.NotNil(t, target.Val)
}

func TestParseExpr_TargetIsMutable(t *testing.T) {
	// Callers rewrite target.Val in place and deparse the result, so the
	// target has to point into the tree the result holds.
	result, target, err := pgast.ParseExpr("qty * 2")
	require.NoError(t, err)
	target.Val.GetAExpr().Lexpr.GetColumnRef().Fields[0].GetString_().Sval = "quantity"
	sql, err := pg_query.Deparse(result)
	require.NoError(t, err)
	assert.Contains(t, sql, "quantity * 2")
}

func TestParseExpr_NoTarget(t *testing.T) {
	// SELECT FROM t parses with an empty target list, so the trailing error
	// is the one path that reports it.
	_, _, err := pgast.ParseExpr("FROM t")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected parse result for expression")
}

func TestDeparseConstraintDef_NotAConstraintResult(t *testing.T) {
	// A ParseResult that did not come from ParseConstraintDefStrict deparses
	// without the wrapper prefix and is rejected.
	result, err := pg_query.Parse("SELECT 1", pg_query.ParseDefault)
	require.NoError(t, err)
	_, err = pgast.DeparseConstraintDef(result)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected deparsed form")
}

func TestParseTreeVersion(t *testing.T) {
	stmt := parseStmt(t, "SELECT 1")

	result, err := pg_query.Parse("SELECT 1", pg_query.ParseDefault)
	require.NoError(t, err)
	assert.Equal(t, result.Version, pgast.ParseTreeVersion)

	out, err := pg_query.Deparse(&pg_query.ParseResult{
		Version: pgast.ParseTreeVersion,
		Stmts:   []*pg_query.RawStmt{{Stmt: stmt}},
	})
	require.NoError(t, err)
	assert.Equal(t, "SELECT 1", out)
}
