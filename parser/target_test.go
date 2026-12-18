package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parseFile parses sql as a file named schema.sql, so an error carries the
// line and column it points at.
func parseFile(sql string) (*ParseResult, error) {
	return ParseSQLSourcesWithSchema([]Source{{Name: "schema.sql", SQL: sql}}, "public")
}

func TestPostfix_Table(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TABLE public.users (  --< pista:bulk-alter
    id           bigint NOT NULL,
    mail_address text NOT NULL,  --< pista:renamed-from email
    age          integer,        --< pista:retype-using age::integer
    name         text NOT NULL   --< pista:not-null-via-check
    , note       text NOT NULL   --< pista:backfill ''
    , CONSTRAINT users_pkey PRIMARY KEY (id)  --< pista:renamed-from users_pk
);`)
	require.NoError(t, err)

	tbl := result.Tables.Get("public.users")
	assert.True(t, tbl.BulkAlter)
	assert.Equal(t, "email", *tbl.Columns.Get("mail_address").RenameFrom)
	assert.Equal(t, "age::int", *tbl.Columns.Get("age").RetypeUsing)
	assert.True(t, tbl.Columns.Get("name").NotNullViaCheck)
	assert.Equal(t, "''", *tbl.Columns.Get("note").Backfill)
	assert.Equal(t, "users_pk", *tbl.Constraints.Get("users_pkey").RenameFrom)
	assert.Nil(t, tbl.Columns.Get("id").RenameFrom)
}

// The postfix directive of a column comes after its prefix ones, so where a
// directive takes one argument, the postfix one is used.
func TestPostfix_AfterPrefix(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TABLE public.users (
    -- pista:renamed-from a
    c text  --< pista:renamed-from b
);`)
	require.NoError(t, err)
	assert.Equal(t, "b", *result.Tables.Get("public.users").Columns.Get("c").RenameFrom)
}

func TestPostfix_Meta(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
-- pista:meta owner=team-a
CREATE TABLE public.users (  --< pista:meta retention=30d
    id    bigint NOT NULL,
    -- pista:meta pii
    email text NOT NULL,  --< pista:meta note='shown on the profile page'
    name  text DEFAULT '--< pista:meta no=1'
);
CREATE VIEW public.v AS SELECT id FROM public.users;  --< pista:meta kind=report
`)
	require.NoError(t, err)
	assert.Equal(t, map[MetaObject]map[string]string{
		{Name: "public.users"}:                  {"owner": "team-a", "retention": "30d"},
		{Name: "public.users", Column: "email"}: {"pii": "", "note": "shown on the profile page"},
		{View: true, Name: "public.v"}:          {"kind": "report"},
	}, result.Meta)
}

func TestPostfix_MetaDuplicateKey(t *testing.T) {
	_, err := parseFile(`CREATE TABLE public.users (
    -- pista:meta pii
    email text  --< pista:meta pii
);`)
	assert.ErrorContains(t, err, "-- pista:meta: duplicate key pii\n --> schema.sql:3:32")
}

func TestPostfix_LintIgnore(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TABLE public.logs (  --< pista:lint-ignore require-primary-key
    at timestamp NOT NULL  --< pista:lint-ignore prefer-timestamptz -- written by an external system
);
CREATE INDEX logs_at_idx ON public.logs (at);  --< pista:lint-ignore a
`)
	require.NoError(t, err)
	assert.Equal(t, map[LintTarget][]string{
		{Kind: LintTable, Table: "public.logs"}:                      {"require-primary-key"},
		{Kind: LintColumn, Table: "public.logs", Name: "at"}:         {"prefer-timestamptz"},
		{Kind: LintIndex, Table: "public.logs", Name: "logs_at_idx"}: {"a"},
	}, result.LintIgnores)
}

func TestPostfix_Statements(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TABLE public.users (  --< pista:renamed-from old_users
    id integer
);
CREATE INDEX users_id_idx ON public.users (id);  --< pista:concurrently
CREATE SEQUENCE public.s;  --< pista:ignore
CREATE EXTENSION pgcrypto;  --< pista:execute SELECT true
`)
	require.NoError(t, err)

	tbl := result.Tables.Get("public.users")
	assert.Equal(t, "public.old_users", *tbl.RenameFrom)
	assert.True(t, tbl.Indexes.Get("users_id_idx").Concurrently)
	assert.True(t, result.Sequences.Get("public.s").Ignore)
	require.Len(t, result.ExecuteStmts, 1)
	assert.Equal(t, "SELECT true", result.ExecuteStmts[0].CheckSQL)
}

func TestPostfix_EnumAndComposite(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TYPE public.status AS ENUM (
    'enabled',  --< pista:renamed-from 'active'
    'disabled'
);
CREATE TYPE public.pair AS (
    l integer,  --< pista:renamed-from a
    r integer
);`)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"enabled": "active"}, result.Enums.Get("public.status").ValueRenameFrom)
	assert.Equal(t, "a", *result.CompositeTypes.Get("public.pair").Attributes[0].RenameFrom)
	assert.Nil(t, result.CompositeTypes.Get("public.pair").Attributes[1].RenameFrom)
}

// The text of a statement ends before its semicolon, so a postfix directive
// after the closing parenthesis and the semicolon of the last element is not
// in it. It still applies to that element.
func TestPostfix_AfterClosingParen(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
CREATE TABLE public.users (
    id integer,
    new_col integer);  --< pista:renamed-from old_col
CREATE TABLE public.notes (
    body text);  --< pista:meta pii
CREATE TABLE public.logs (
    at timestamp);  --< pista:lint-ignore prefer-timestamptz
CREATE TYPE public.pair AS (
    l integer,
    r integer);  --< pista:renamed-from b
CREATE TYPE public.status AS ENUM (
    'enabled');  --< pista:renamed-from 'active'
`)
	require.NoError(t, err)

	assert.Equal(t, "old_col", *result.Tables.Get("public.users").Columns.Get("new_col").RenameFrom)
	assert.Equal(t, map[string]string{"pii": ""}, result.Meta[MetaObject{Name: "public.notes", Column: "body"}])
	assert.Equal(t, []string{"prefer-timestamptz"}, result.LintIgnores[LintTarget{Kind: LintColumn, Table: "public.logs", Name: "at"}])
	assert.Equal(t, "b", *result.CompositeTypes.Get("public.pair").Attributes[1].RenameFrom)
	assert.Equal(t, map[string]string{"enabled": "active"}, result.Enums.Get("public.status").ValueRenameFrom)
}

func TestPostfix_Errors(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		err  string
	}{
		{
			name: "two elements start on the line",
			sql:  "CREATE TABLE public.t (id int);  CREATE INDEX i ON public.t (id);  --< pista:concurrently\n",
			err:  "--< pista:concurrently: more than one element starts on this line\n --> schema.sql:1:68",
		},
		{
			name: "table and column on one line",
			sql:  "CREATE TABLE public.t (id int);  --< pista:ignore\n",
			err:  "--< pista:ignore: more than one element starts on this line\n --> schema.sql:1:34",
		},
		{
			name: "statement and column on one line",
			sql:  "CREATE TABLE public.t (id int,  --< pista:meta a\n  name text\n);",
			err:  "--< pista:meta: more than one element starts on this line\n --> schema.sql:1:33",
		},
		{
			name: "closing parenthesis",
			sql:  "CREATE TABLE public.t (\n  id int\n);  --< pista:bulk-alter\n",
			err:  "--< pista:bulk-alter: nothing starts on this line for it to apply to\n --> schema.sql:3:5",
		},
		{
			name: "line of its own",
			sql:  "CREATE TABLE public.t (\n  --< pista:meta a\n  id int\n);",
			err:  "--< pista:meta: nothing starts on this line for it to apply to\n --> schema.sql:2:3",
		},
		{
			name: "continuation of an element",
			sql:  "CREATE TABLE public.t (\n  id int\n    NOT NULL  --< pista:meta a\n);",
			err:  "--< pista:meta: nothing starts on this line for it to apply to\n --> schema.sql:3:15",
		},
		{
			name: "does not apply",
			sql:  "CREATE TABLE public.t (\n  id int  --< pista:concurrently\n);",
			err:  "--< pista:concurrently does not apply to a column\n --> schema.sql:2:11",
		},
		{
			name: "unknown name",
			sql:  "CREATE TABLE public.t (\n  id int  --< pista:metadata a\n);",
			err:  "unknown directive: --< pista:metadata\n --> schema.sql:2:21",
		},
		{
			name: "missing argument",
			sql:  "CREATE TABLE public.t (\n  id int  --< pista:renamed-from\n);",
			err:  "--< pista:renamed-from requires an argument\n --> schema.sql:2:11",
		},
		{
			name: "execute on its statement",
			sql:  "GRANT SELECT ON public.t TO PUBLIC;  --< pista:execute\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseFile(tt.sql)
			if tt.err == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.err)
		})
	}
}

// A comment that starts with --< but holds no directive is an ordinary
// comment.
func TestPostfix_OrdinaryComment(t *testing.T) {
	_, err := parseSQLWithPublicSchema(`
--<<<<<<<< users
CREATE TABLE public.users (
    id int  --<- the key
);`)
	assert.NoError(t, err)
}

func TestDirectiveTargets_Prefix(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		err  string
	}{
		{
			name: "after a leading comma",
			sql:  "CREATE TABLE public.t (\n  id int\n  -- pista:meta a\n  , name text\n);",
		},
		{
			name: "before the closing parenthesis",
			sql:  "CREATE TABLE public.t (\n  id int\n  -- pista:meta a\n);",
			err:  "-- pista:meta: not followed by anything it can apply to\n --> schema.sql:3:3",
		},
		{
			name: "inside a view",
			sql:  "CREATE VIEW public.v AS\nSELECT 1 AS a\n-- pista:meta a\nWHERE true;",
			err:  "-- pista:meta: not followed by anything it can apply to\n --> schema.sql:3:1",
		},
		{
			name: "meta before an index",
			sql:  "CREATE TABLE public.t (id int);\n-- pista:meta a\nCREATE INDEX i ON public.t (id);",
			err:  "-- pista:meta does not apply to CREATE INDEX\n --> schema.sql:2:1",
		},
		{
			name: "meta before a table constraint",
			sql:  "CREATE TABLE public.t (\n  id int,\n  -- pista:meta a\n  CONSTRAINT t_pkey PRIMARY KEY (id)\n);",
			err:  "-- pista:meta does not apply to a table constraint\n --> schema.sql:3:3",
		},
		{
			name: "retype-using before a composite type attribute",
			sql:  "CREATE TYPE public.c AS (\n  -- pista:retype-using a::int\n  a int\n);",
			err:  "-- pista:retype-using does not apply to a composite type attribute\n --> schema.sql:2:3",
		},
		{
			name: "renamed-from before an ALTER TABLE that adds no constraint",
			sql:  "CREATE TABLE public.t (id int);\n-- pista:renamed-from x\nALTER TABLE public.t ENABLE ROW LEVEL SECURITY;",
			err:  "-- pista:renamed-from does not apply to an ALTER TABLE that adds no constraint\n --> schema.sql:2:1",
		},
		{
			name: "lint-ignore before an ALTER TABLE that adds a check",
			sql:  "CREATE TABLE public.t (id int);\n-- pista:lint-ignore\nALTER TABLE public.t ADD CONSTRAINT c CHECK (id > 0);",
			err:  "-- pista:lint-ignore does not apply to an ALTER TABLE that adds no foreign key\n --> schema.sql:2:1",
		},
		{
			name: "ignore before an unmanaged statement",
			sql:  "-- pista:ignore\nCREATE EXTENSION pgcrypto;",
			err:  "-- pista:ignore does not apply to this statement\n --> schema.sql:1:1",
		},
		{
			name: "execute with another directive",
			sql:  "-- pista:execute\n-- pista:ignore\nCREATE TABLE public.t (id int);",
			err:  "-- pista:ignore does not apply to a statement marked -- pista:execute\n --> schema.sql:2:1",
		},
		{
			name: "execute before a column",
			sql:  "CREATE TABLE public.t (\n  -- pista:execute\n  id int\n);",
			err:  "-- pista:execute does not apply to a column\n --> schema.sql:2:3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseFile(tt.sql)
			if tt.err == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.err)
		})
	}
}
