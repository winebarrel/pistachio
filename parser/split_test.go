package parser_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/parser"
)

func splitObjects(t *testing.T, sqls ...string) map[string]string {
	t.Helper()

	sources := make([]parser.Source, 0, len(sqls))
	for i, sql := range sqls {
		sources = append(sources, parser.Source{Name: string(rune('a'+i)) + ".sql", SQL: sql})
	}

	objs, err := parser.SplitObjects(sources, "public")
	require.NoError(t, err)

	got := map[string]string{}
	for _, obj := range objs {
		got[obj.Schema+"."+obj.Name] = obj.SQL
	}

	return got
}

func TestSplitObjects_Table(t *testing.T) {
	got := splitObjects(t, `
-- users
CREATE TABLE users (id integer PRIMARY KEY, name text); -- note
CREATE TABLE posts (id integer, user_id integer);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users (name);
COMMENT ON INDEX idx_users_name IS 'name';
ALTER INDEX idx_users_name SET (fillfactor = 90);
ALTER TABLE posts ADD CONSTRAINT posts_user_fk FOREIGN KEY (user_id) REFERENCES users (id);
COMMENT ON TABLE users IS 't';
COMMENT ON COLUMN public.users.name IS 'c';
COMMENT ON CONSTRAINT posts_user_fk ON posts IS 'fk';
CREATE TRIGGER trg BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION f();
COMMENT ON TRIGGER trg ON users IS 'trg';
CREATE POLICY p ON posts USING (true);
COMMENT ON POLICY p ON posts IS 'p';
-- end
`)

	assert.Equal(t, map[string]string{
		"public.users": `-- users
CREATE TABLE users (id integer PRIMARY KEY, name text); -- note

-- pista:concurrently
CREATE INDEX idx_users_name ON public.users (name);

COMMENT ON INDEX idx_users_name IS 'name';

ALTER INDEX idx_users_name SET (fillfactor = 90);

COMMENT ON TABLE users IS 't';

COMMENT ON COLUMN public.users.name IS 'c';

CREATE TRIGGER trg BEFORE INSERT ON users FOR EACH ROW EXECUTE FUNCTION f();

COMMENT ON TRIGGER trg ON users IS 'trg';
`,
		"public.posts": `CREATE TABLE posts (id integer, user_id integer);

ALTER TABLE posts ADD CONSTRAINT posts_user_fk FOREIGN KEY (user_id) REFERENCES users (id);

COMMENT ON CONSTRAINT posts_user_fk ON posts IS 'fk';

CREATE POLICY p ON posts USING (true);

COMMENT ON POLICY p ON posts IS 'p';

-- end
`,
	}, got)
}

func TestSplitObjects_OtherObjects(t *testing.T) {
	got := splitObjects(t, `
CREATE TYPE s.status AS ENUM ('a', 'b');
COMMENT ON TYPE s.status IS 'e';
CREATE DOMAIN pos AS integer CHECK (VALUE > 0);
ALTER DOMAIN pos ADD CONSTRAINT pos_check2 CHECK (VALUE < 10);
COMMENT ON DOMAIN pos IS 'd';
COMMENT ON CONSTRAINT pos_check2 ON DOMAIN pos IS 'dc';
CREATE TYPE pair AS (a integer, b integer);
COMMENT ON COLUMN pair.a IS 'a';
CREATE SEQUENCE seq;
ALTER SEQUENCE seq OWNED BY t.id;
COMMENT ON SEQUENCE seq IS 's';
CREATE FUNCTION f(a integer) RETURNS integer LANGUAGE sql AS $$ SELECT a $$;
CREATE PROCEDURE f(a text) LANGUAGE sql AS $$ SELECT a $$;
COMMENT ON FUNCTION f(integer) IS 'f';
COMMENT ON PROCEDURE f(text) IS 'p';
CREATE VIEW v AS SELECT 1 AS a;
COMMENT ON VIEW v IS 'v';
CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;
CREATE INDEX mv_a ON mv (a);
COMMENT ON MATERIALIZED VIEW mv IS 'mv';
`)

	assert.Equal(t, map[string]string{
		"s.status":    "CREATE TYPE s.status AS ENUM ('a', 'b');\n\nCOMMENT ON TYPE s.status IS 'e';\n",
		"public.pos":  "CREATE DOMAIN pos AS integer CHECK (VALUE > 0);\n\nALTER DOMAIN pos ADD CONSTRAINT pos_check2 CHECK (VALUE < 10);\n\nCOMMENT ON DOMAIN pos IS 'd';\n\nCOMMENT ON CONSTRAINT pos_check2 ON DOMAIN pos IS 'dc';\n",
		"public.pair": "CREATE TYPE pair AS (a integer, b integer);\n\nCOMMENT ON COLUMN pair.a IS 'a';\n",
		"public.seq":  "CREATE SEQUENCE seq;\n\nALTER SEQUENCE seq OWNED BY t.id;\n\nCOMMENT ON SEQUENCE seq IS 's';\n",
		"public.f":    "CREATE FUNCTION f(a integer) RETURNS integer LANGUAGE sql AS $$ SELECT a $$;\n\nCREATE PROCEDURE f(a text) LANGUAGE sql AS $$ SELECT a $$;\n\nCOMMENT ON FUNCTION f(integer) IS 'f';\n\nCOMMENT ON PROCEDURE f(text) IS 'p';\n",
		"public.v":    "CREATE VIEW v AS SELECT 1 AS a;\n\nCOMMENT ON VIEW v IS 'v';\n",
		"public.mv":   "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;\n\nCREATE INDEX mv_a ON mv (a);\n\nCOMMENT ON MATERIALIZED VIEW mv IS 'mv';\n",
	}, got)
}

// A routine may share its name with a relation. The two stay apart.
func TestSplitObjects_RoutineAndTableShareName(t *testing.T) {
	sources := []parser.Source{{Name: "a.sql", SQL: `
CREATE TABLE t (id integer);
CREATE FUNCTION t() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;
`}}

	objs, err := parser.SplitObjects(sources, "public")
	require.NoError(t, err)
	require.Len(t, objs, 2)
	assert.Equal(t, "CREATE TABLE t (id integer);\n", objs[0].SQL)
	assert.Equal(t, "CREATE FUNCTION t() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;\n", objs[1].SQL)
}

// An index defined in one file collects a comment written in another.
func TestSplitObjects_SeveralSources(t *testing.T) {
	got := splitObjects(
		t,
		"COMMENT ON INDEX idx IS 'i';\n",
		"CREATE TABLE t (id integer);\nCREATE INDEX idx ON t (id);\n",
	)

	assert.Equal(t, map[string]string{
		"public.t": "COMMENT ON INDEX idx IS 'i';\n\nCREATE TABLE t (id integer);\n\nCREATE INDEX idx ON t (id);\n",
	}, got)
}

func TestSplitObjects_NoObject(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "CREATE TABLE t (id integer);\nSET search_path = x;\n"}}, "public")
	require.ErrorContains(t, err, "statement belongs to no object: SET search_path TO x")
	require.ErrorContains(t, err, "a.sql:2:1")
}

func TestSplitObjects_NoObjectInComment(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "COMMENT ON SCHEMA public IS 's';\n"}}, "public")
	require.ErrorContains(t, err, "statement belongs to no object")
}

func TestSplitObjects_SyntaxError(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "CREATE TABEL t (id integer);\n"}}, "public")
	require.ErrorContains(t, err, "a.sql:1:8")
}

func TestSplitObjects_MissingSemicolon(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "CREATE TABLE t (id integer)\n"}}, "public")
	require.ErrorContains(t, err, "statement must end with a semicolon")
}

func TestSplitObjects_CommentsOnly(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "-- nothing\n"}}, "public")
	require.ErrorContains(t, err, "a.sql: no statement to split")
}

func TestSplitObjects_Empty(t *testing.T) {
	objs, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "\n"}}, "public")
	require.NoError(t, err)
	assert.Empty(t, objs)
}

func TestSplitObjects_RoutineNameTooLong(t *testing.T) {
	_, err := parser.SplitObjects([]parser.Source{{Name: "a.sql", SQL: "CREATE FUNCTION a.b.c() RETURNS integer LANGUAGE sql AS $$ SELECT 1 $$;\n"}}, "public")
	require.ErrorContains(t, err, "statement belongs to no object")
}
