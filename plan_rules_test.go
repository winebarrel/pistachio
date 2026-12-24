package pistachio

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/lint"
	"github.com/winebarrel/pistachio/test/testutil"
	"gopkg.in/yaml.v3"
)

const planRulesInit = `
CREATE TABLE public.posts (
    id integer NOT NULL,
    a integer,
    b integer
);
CREATE INDEX posts_idx ON public.posts USING btree (a);`

const planRulesDesired = `
CREATE TABLE public.posts (
    id integer NOT NULL,
    a integer,
    b integer,
    c integer
);
CREATE INDEX posts_idx ON public.posts USING btree (a, b);`

const planRulesRefused = `-- refused: no-redefine-index: create the index under a new name with -- pista:replaces
DROP INDEX public.posts_idx;`

// The rule set the repository ships.
var repoPlanRules = []string{filepath.Join("rules", "plan")}

func TestPlan_PlanRulesWritesNoPlanFile(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, planRulesInit)

	dir := t.TempDir()
	desiredFile := filepath.Join(dir, "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(planRulesDesired), 0o644))
	out := filepath.Join(dir, "plan.json")

	client := NewClient(&Options{ConnString: testutil.ConnString(), Schemas: []string{"public"}})
	result, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}, PlanRules: repoPlanRules, Out: out})
	require.NoError(t, err)
	require.NotNil(t, result.Refused)
	assert.Equal(t, "1 statement refused by --plan-rules", result.Refused.Error())
	assert.Contains(t, result.SQL, planRulesRefused)
	assert.NoFileExists(t, out)
}

// apply runs nothing when a rule refuses a statement, and names it in the
// error.
func TestApply_PlanRules(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, planRulesInit)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(planRulesDesired), 0o644))
	client := NewClient(&Options{ConnString: testutil.ConnString(), Schemas: []string{"public"}})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}, PlanRules: repoPlanRules}, &buf)
	var refused *PlanRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "1 statement refused by --plan-rules:\n"+planRulesRefused, err.Error())
	assert.Empty(t, buf.String())

	var n int
	require.NoError(t, conn.QueryRow(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_name = 'posts' AND column_name = 'c'`).Scan(&n))
	assert.Equal(t, 0, n)

	// The replacement under a new name goes through.
	require.NoError(t, os.WriteFile(desiredFile, []byte(strings.Replace(planRulesDesired,
		"CREATE INDEX posts_idx", "-- pista:replaces posts_idx\nCREATE INDEX posts_a_b_idx", 1)), 0o644))
	result, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}, PlanRules: repoPlanRules}, &buf)
	require.NoError(t, err)
	assert.True(t, result.Applied)
}

// A rule that does not compile fails before anything connects or is read.
func TestPlanRules_LoadError(t *testing.T) {
	rules := writePlanRules(t, "rules:\n  - {name: r, on: statement, assert: stmt.knid == \"index\", message: m}\n")
	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(planRulesInit), 0o644))
	client := NewClient(&Options{ConnString: "invalid://connection", Schemas: []string{"public"}})
	ctx := context.Background()

	_, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}, PlanRules: rules})
	require.ErrorContains(t, err, "undefined field 'knid'")
	_, err = client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}, PlanRules: rules}, &bytes.Buffer{})
	require.ErrorContains(t, err, "undefined field 'knid'")
	_, err = client.Diff(&DiffOptions{Files: []string{desiredFile, desiredFile}, PlanRules: rules})
	require.ErrorContains(t, err, "undefined field 'knid'")
}

// A rule that fails while it runs is an error, not a pass.
func TestPlanRules_EvalError(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, planRulesInit)

	rules := writePlanRules(t, "rules:\n  - {name: r, on: statement, assert: 'stmt.actions[9].name == \"x\"', message: m}\n")
	dir := t.TempDir()
	currentFile := filepath.Join(dir, "current.sql")
	require.NoError(t, os.WriteFile(currentFile, []byte(planRulesInit), 0o644))
	desiredFile := filepath.Join(dir, "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(planRulesDesired), 0o644))
	client := NewClient(&Options{ConnString: testutil.ConnString(), Schemas: []string{"public"}})

	_, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}, PlanRules: rules})
	require.ErrorContains(t, err, "DROP INDEX public.posts_idx;: r: index out of bounds: 9")
	_, err = client.Diff(&DiffOptions{Files: []string{currentFile, desiredFile}, PlanRules: rules})
	require.ErrorContains(t, err, "index out of bounds: 9")
}

// What stmt holds for each statement pistachio writes, over every statement of
// the plan and diff fixtures: a statement the switch leaves out would have no
// kind, and a rule would pass it in silence.
func TestDescribeStmt_Fixtures(t *testing.T) {
	var files []string
	for _, dir := range []string{"plan", "diff"} {
		found, err := filepath.Glob(filepath.Join("testdata", dir, "*.yml"))
		require.NoError(t, err)
		files = append(files, found...)
	}
	require.NotEmpty(t, files)

	for _, file := range files {
		b, err := os.ReadFile(file)
		require.NoError(t, err)
		var tc struct {
			Plan string `yaml:"plan"`
			Diff string `yaml:"diff"`
		}
		require.NoError(t, yaml.Unmarshal(b, &tc))
		stmts, err := pg_query.SplitWithParser(tc.Plan+tc.Diff, true)
		require.NoError(t, err, file)
		for _, sql := range stmts {
			node := parseOneStmt(sql)
			require.NotNil(t, node, sql)
			// Pre-SQL and -- pista:execute statements are not checked.
			if node.GetVariableSetStmt() != nil || node.GetSelectStmt() != nil || node.GetGrantStmt() != nil {
				continue
			}
			s := describeStmt(node)
			assert.NotEmpty(t, s.Action, "%s: %s", file, sql)
			assert.NotEmpty(t, s.Kind, "%s: %s", file, sql)
			assert.NotEmpty(t, s.Name, "%s: %s", file, sql)
			assert.NotEmpty(t, s.Schema, "%s: %s", file, sql)
			if node.GetAlterTableStmt() != nil {
				require.NotEmpty(t, s.Actions, "%s: %s", file, sql)
				for _, a := range s.Actions {
					assert.NotEmpty(t, a.Action, "%s: %s", file, sql)
				}
			}
		}
	}
}

func TestDescribeStmt(t *testing.T) {
	for _, tt := range []struct {
		sql  string
		want lint.Statement
	}{
		{`CREATE TABLE public."T" (id int)`, lint.Statement{Action: "create", Kind: "table", Schema: "public", Table: "T", Name: "T"}},
		{`CREATE INDEX CONCURRENTLY i ON public.t (a)`, lint.Statement{Action: "create", Kind: "index", Schema: "public", Table: "t", Name: "i", Concurrently: true}},
		{`DROP INDEX CONCURRENTLY public.i`, lint.Statement{Action: "drop", Kind: "index", Schema: "public", Name: "i", Concurrently: true}},
		{`DROP TRIGGER g ON public.t`, lint.Statement{Action: "drop", Kind: "trigger", Schema: "public", Table: "t", Name: "g"}},
		{`DROP TABLE public.t`, lint.Statement{Action: "drop", Kind: "table", Schema: "public", Table: "t", Name: "t"}},
		{`DROP TYPE public.e`, lint.Statement{Action: "drop", Kind: "type", Schema: "public", Name: "e"}},
		{`DROP FUNCTION public.f(int)`, lint.Statement{Action: "drop", Kind: "routine", Schema: "public", Name: "f"}},
		{`ALTER TABLE public.t RENAME TO u`, lint.Statement{Action: "rename", Kind: "table", Schema: "public", Table: "t", Name: "t", NewName: "u"}},
		{`ALTER TABLE public.t RENAME COLUMN a TO b`, lint.Statement{Action: "rename", Kind: "column", Schema: "public", Table: "t", Name: "a", NewName: "b"}},
		{`ALTER TYPE public.e RENAME TO f`, lint.Statement{Action: "rename", Kind: "type", Schema: "public", Name: "e", NewName: "f"}},
		{`ALTER DOMAIN public.d RENAME CONSTRAINT c TO k`, lint.Statement{Action: "rename", Kind: "domain_constraint", Schema: "public", Name: "c", NewName: "k"}},
		{`COMMENT ON COLUMN public.t.a IS 'x'`, lint.Statement{Action: "comment", Kind: "column", Schema: "public", Table: "t", Name: "a"}},
		{`COMMENT ON CONSTRAINT c ON DOMAIN public.d IS 'x'`, lint.Statement{Action: "comment", Kind: "domain_constraint", Schema: "public", Name: "c"}},
		{`ALTER TYPE public.c ADD ATTRIBUTE a int`, lint.Statement{Action: "alter", Kind: "composite_type", Schema: "public", Name: "c", Actions: []lint.Action{{Action: "add_column", Name: "a"}}}},
		{
			`ALTER TABLE public.t ADD COLUMN a int, DROP COLUMN b, ALTER COLUMN c SET DEFAULT 1, ALTER COLUMN d DROP DEFAULT, ADD CONSTRAINT k CHECK (a > 0), DROP CONSTRAINT l, ALTER CONSTRAINT m DEFERRABLE`,
			lint.Statement{Action: "alter", Kind: "table", Schema: "public", Table: "t", Name: "t", Actions: []lint.Action{
				{Action: "add_column", Name: "a"},
				{Action: "drop_column", Name: "b"},
				{Action: "set_default", Name: "c"},
				{Action: "drop_default", Name: "d"},
				{Action: "add_constraint", Name: "k"},
				{Action: "drop_constraint", Name: "l"},
				{Action: "alter_constraint", Name: "m"},
			}},
		},
		{`SELECT 1`, lint.Statement{}},
	} {
		t.Run(tt.sql, func(t *testing.T) {
			assert.Equal(t, tt.want, describeStmt(parseOneStmt(tt.sql)))
		})
	}
}

// What a rule reads that the statement does not say: the table of an index
// named alone, on a renamed relation too, and which kind of type is dropped.
func TestDiff_PlanRulesLookups(t *testing.T) {
	for _, tt := range []struct {
		name, current, desired, stmt, want string
	}{
		{
			"drop index", `CREATE TABLE t (a int); CREATE INDEX i ON t (a);`, `CREATE TABLE t (a int);`,
			"DROP INDEX public.i;", `drop index t.i new=false`,
		},
		{
			"drop index on a renamed table", `CREATE TABLE t (a int); CREATE INDEX i ON t (a);`, "-- pista:renamed-from t\nCREATE TABLE u (a int);",
			"DROP INDEX public.i;", `drop index u.i new=false`,
		},
		{
			"drop index on a renamed view", `CREATE TABLE t (a int); CREATE MATERIALIZED VIEW v AS SELECT a FROM t; CREATE INDEX i ON v (a);`,
			"CREATE TABLE t (a int);\n-- pista:renamed-from v\nCREATE MATERIALIZED VIEW w AS SELECT a FROM t;",
			"DROP INDEX public.i;", `drop index w.i new=false`,
		},
		{
			"index renamed and changed", `CREATE TABLE t (a int, b int); CREATE INDEX i ON t (a);`, "CREATE TABLE t (a int, b int);\n-- pista:renamed-from i\nCREATE INDEX j ON t (b);",
			"DROP INDEX public.j;", `drop index t.j new=false`,
		},
		{
			"index on a new table", ``, `CREATE TABLE t (a int); CREATE INDEX i ON t (a);`,
			"CREATE INDEX i ON public.t USING btree (a);", `create index t.i new=true`,
		},
		{"drop enum", `CREATE TYPE e AS ENUM ('a');`, ``, "DROP TYPE public.e;", `drop enum .e new=false`},
		{"drop composite type", `CREATE TYPE c AS (a int);`, ``, "DROP TYPE public.c;", `drop composite_type .c new=false`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			currentFile := filepath.Join(dir, "current.sql")
			require.NoError(t, os.WriteFile(currentFile, []byte(tt.current), 0o644))
			desiredFile := filepath.Join(dir, "desired.sql")
			require.NoError(t, os.WriteFile(desiredFile, []byte(tt.desired), 0o644))
			rules := writePlanRules(t, fmt.Sprintf(`
rules:
  - name: r
    on: statement
    when: stmt.sql == %q
    assert: stmt.action + " " + stmt.kind + " " + stmt.table + "." + stmt.name + " new=" + string(stmt.new_table) != %q
    message: matched
`, tt.stmt, tt.want))

			client := NewClient(&Options{Schemas: []string{"public"}})
			got, err := client.Diff(&DiffOptions{
				Files:     []string{currentFile, desiredFile},
				AllowDrop: []string{"all"},
				PlanRules: rules,
			})
			require.NoError(t, err)
			assert.Contains(t, got.SQL, "-- refused: r: matched\n"+tt.stmt)
		})
	}
}
