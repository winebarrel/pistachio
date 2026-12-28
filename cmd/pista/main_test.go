package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/test/testutil"
)

// exitCode is what the exit function passed to run panics with, so that run
// stops where os.Exit would have.
type exitCode int

// runCLI runs the command line and returns the exit code and what was
// written to stderr. A run that returns without calling exit is 0.
func runCLI(t *testing.T, stdout io.Writer, args ...string) (code int, stderr string) {
	t.Helper()
	var errBuf bytes.Buffer
	func() {
		defer func() {
			if r := recover(); r != nil {
				c, ok := r.(exitCode)
				if !ok {
					panic(r)
				}
				code = int(c)
			}
		}()
		run(args, stdout, &errBuf, func(c int) { panic(exitCode(c)) })
	}()
	return code, errBuf.String()
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

const usersTable = `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
`

func TestRun_Plan(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, "")

	desired := writeFile(t, "desired.sql", usersTable)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "plan", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	assert.Contains(t, out.String(), "CREATE TABLE public.users")
}

// --refuse-hazard exits with 3, after plan has printed the plan, and ahead of
// the 2 --check would give it.
func TestRun_PlanRefuseHazard(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)

	desired := writeFile(t, "desired.sql", `CREATE TABLE public.users (id integer NOT NULL, name text NOT NULL);`)

	for _, args := range [][]string{
		{"plan", "--refuse-hazard", "scan", "-c", testutil.ConnString(), desired},
		{"plan", "--check", "--refuse-hazard", "scan", "-c", testutil.ConnString(), desired},
	} {
		var out bytes.Buffer
		code, stderr := runCLI(t, &out, args...)
		assert.Equal(t, 3, code)
		assert.Contains(t, stderr, "error: 1 statement refused by --refuse-hazard=scan\n")
		assert.Contains(t, out.String(), "-- refused: scan, blocks reads and writes: public.users\nALTER TABLE public.users ALTER COLUMN name SET NOT NULL;")
	}

	// PISTA_REFUSE_HAZARD takes the kinds separated by commas.
	t.Setenv("PISTA_REFUSE_HAZARD", "rewrite,scan")
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "plan", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "error: 1 statement refused by --refuse-hazard=rewrite,scan\n")
}

func TestRun_ApplyRefuseHazard(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)

	desired := writeFile(t, "desired.sql", `CREATE TABLE public.users (id integer NOT NULL, name text NOT NULL);`)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "apply", "--refuse-hazard", "blocks-reads", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "error: 1 statement refused by --refuse-hazard=blocks-reads:\n")
	assert.Contains(t, stderr, "-- refused: scan, blocks reads and writes: public.users\n")
	assert.Contains(t, stderr, "ALTER TABLE public.users ALTER COLUMN name SET NOT NULL;\n")
	assert.Empty(t, out.String())
}

// A plan --plan-rules refuses exits with 3 from each command, whichever way
// the rules are given, and ahead of the 2 --check would give it.
func TestRun_PlanRules(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	current := `CREATE TABLE public.users (id integer NOT NULL, name text);
CREATE INDEX users_idx ON public.users USING btree (id);`
	testutil.SetupDB(t, ctx, conn, current)

	currentFile := writeFile(t, "current.sql", current)
	desired := writeFile(t, "desired.sql", strings.Replace(current, "(id);", "(name);", 1))
	rules := filepath.Join("..", "..", "rules", "plan")
	refused := "-- refused: no-redefine-index: create the index under a new name with -- pista:replaces\nDROP INDEX public.users_idx;\n"

	for _, args := range [][]string{
		{"plan", "--check", "--plan-rules", rules, "-c", testutil.ConnString(), desired},
		{"diff", "--check", "--plan-rules", rules, currentFile, desired},
	} {
		var out bytes.Buffer
		code, stderr := runCLI(t, &out, args...)
		assert.Equal(t, 3, code)
		assert.Contains(t, stderr, "error: 1 statement refused by --plan-rules\n")
		assert.Contains(t, out.String(), refused)
	}

	config := writeFile(t, "pista.yml", "plan-rules:\n  - "+rules+"\n")
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "-C", config, "apply", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 3, code)
	assert.Contains(t, stderr, "error: 1 statement refused by --plan-rules:\n")
	assert.Contains(t, stderr, "DROP INDEX public.users_idx;\n")
	assert.Empty(t, out.String())

	t.Setenv("PISTA_PLAN_RULES", rules)
	code, _ = runCLI(t, &out, "plan", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 3, code)
}

// A kind --refuse-hazard does not know is a usage error.
func TestRun_RefuseHazardUnknownKind(t *testing.T) {
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "plan", "--refuse-hazard", "drop", writeFile(t, "desired.sql", usersTable))
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "--refuse-hazard")
}

func TestRun_PlanCheckDiff(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, "")

	desired := writeFile(t, "desired.sql", usersTable)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "plan", "--check", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 2, code)
	assert.Empty(t, stderr)
	assert.Contains(t, out.String(), "CREATE TABLE public.users")
}

func TestRun_FmtCheckDiff(t *testing.T) {
	path := writeFile(t, "schema.sql", "CREATE TABLE users (id integer NOT NULL, name text);\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "--check", path)
	assert.Equal(t, 2, code)
	assert.Empty(t, stderr)
	assert.Contains(t, out.String(), path)
}

// kong takes - as a file name, and pista fmt reads it from standard input.
func TestRun_FmtStdin(t *testing.T) {
	stdin := writeFile(t, "stdin.sql", "CREATE TABLE users (id integer NOT NULL, name text);\n")
	f, err := os.Open(stdin)
	require.NoError(t, err)
	defer f.Close() //nolint:errcheck
	orig := os.Stdin
	os.Stdin = f
	defer func() { os.Stdin = orig }()

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "-")
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	assert.Equal(t, "CREATE TABLE users (\n    id integer NOT NULL,\n    name text\n);\n", out.String())

	code, stderr = runCLI(t, &out, "fmt", "-", stdin)
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "- cannot be combined with other files")
}

// With --check, a file that could not be parsed makes the exit status 1 even
// when another file is not formatted.
func TestRun_FmtCheckParseError(t *testing.T) {
	broken := "CREATE TABLE (;\n"
	unformattedSQL := "CREATE TABLE users (id integer NOT NULL, name text);\n"
	path := writeFile(t, "broken.sql", broken)
	unformatted := writeFile(t, "unformatted.sql", unformattedSQL)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "--check", path, unformatted)
	assert.Equal(t, 1, code)
	assert.NotEmpty(t, stderr)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, broken, string(got))

	got, err = os.ReadFile(unformatted)
	require.NoError(t, err)
	assert.Equal(t, unformattedSQL, string(got))
}

func TestRun_Lint(t *testing.T) {
	rules := writeFile(t, "rules.yml", "rules:\n  - {name: require-primary-key, on: table, assert: 'table.constraints.values().exists(c, c.type == \"primary_key\")', message: no primary key}\n")
	bad := writeFile(t, "bad.sql", "CREATE TABLE public.logs (msg text);\n")
	good := writeFile(t, "good.sql", usersTable)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "lint", "-r", rules, bad)
	assert.Equal(t, 2, code, "a violated rule exits with 2")
	assert.Empty(t, stderr)
	assert.Equal(t, bad+":1:1: table public.logs: require-primary-key: no primary key\n", out.String())

	out.Reset()
	code, stderr = runCLI(t, &out, "lint", "-r", rules, good)
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	assert.Empty(t, out.String())

	// The rules can come from the config file, by the flag's name.
	config := writeFile(t, "pista.yml", "rules:\n  - "+rules+"\n")
	out.Reset()
	code, _ = runCLI(t, &out, "-C", config, "lint", bad)
	assert.Equal(t, 2, code)
}

// --rules takes several paths separated by commas, and so does
// PISTA_LINT_RULES.
func TestRun_LintSeveralRuleFiles(t *testing.T) {
	pk := writeFile(t, "pk.yml", "rules:\n  - {name: require-primary-key, on: table, assert: 'table.constraints.values().exists(c, c.type == \"primary_key\")', message: no primary key}\n")
	snake := writeFile(t, "snake.yml", "rules:\n  - {name: snake-case-table, on: table, assert: 'table.name.matches(\"^[a-z_]+$\")', message: not snake_case}\n")
	bad := writeFile(t, "bad.sql", "CREATE TABLE public.\"Logs\" (msg text);\n")
	want := bad + `:1:1: table public."Logs": require-primary-key: no primary key
` + bad + `:1:1: table public."Logs": snake-case-table: not snake_case
`

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "lint", "-r", pk+","+snake, bad)
	assert.Equal(t, 2, code)
	assert.Empty(t, stderr)
	assert.Equal(t, want, out.String())

	t.Setenv("PISTA_LINT_RULES", pk+","+snake)
	out.Reset()
	code, _ = runCLI(t, &out, "lint", bad)
	assert.Equal(t, 2, code)
	assert.Equal(t, want, out.String())
}

func TestRun_FmtStripRenamedFrom(t *testing.T) {
	path := writeFile(t, "schema.sql", "-- pista:renamed-from old_users\nCREATE TABLE users (id integer);\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "--strip-renamed-from", path)
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE users (\n    id integer\n);\n", string(got))
}

// --strip-renamed-from would remove directives not applied yet on every run,
// so the config file cannot set it.
func TestRun_StripRenamedFromInConfig(t *testing.T) {
	config := writeFile(t, "pista.yml", "strip-renamed-from: true\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "--config", config, "fmt", "schema.sql")
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "error: config key(s) only for the command line: strip-renamed-from")
}

func TestRun_Help(t *testing.T) {
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "--help")
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	assert.Contains(t, out.String(), "Usage:")
	for _, cmd := range []string{"apply", "plan", "dump", "fmt"} {
		assert.Contains(t, out.String(), cmd)
	}
}

func TestRun_Version(t *testing.T) {
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "--version")
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	// version is set by the linker and empty under go test. The pg_query_go
	// version comes from the build info, which go test fills in too.
	assert.Regexp(t, `\A\npg_query_go v\d+\.\d+\.\d+\n\z`, out.String())
}

func TestRun_ParseError(t *testing.T) {
	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "no-such-command")
	// kong exits with 80 on a usage error.
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "error: unexpected argument no-such-command")
}

func TestRun_RunError(t *testing.T) {
	desired := writeFile(t, "desired.sql", usersTable)

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "plan", "-c", "invalid://connection", desired)
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "error:")
	assert.Empty(t, out.String())
}

func TestRun_Pager(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	testutil.SetupDB(t, ctx, conn, "")

	desired := writeFile(t, "desired.sql", usersTable)

	// StartPager only wraps an *os.File, and --pager skips the TTY check.
	t.Setenv("PISTA_PAGER", "cat")
	f, err := os.CreateTemp(t.TempDir(), "out")
	require.NoError(t, err)
	defer f.Close()

	code, stderr := runCLI(t, f, "plan", "--pager", "-c", testutil.ConnString(), desired)
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)

	_, err = f.Seek(0, io.SeekStart)
	require.NoError(t, err)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(string(got), "-- Connected to "), "got: %q", got)
	assert.Contains(t, string(got), "CREATE TABLE public.users")
}

// The pager starts on the first write, so a command that writes nothing to
// stdout, whether it succeeds or fails, never starts it. The pager here
// writes as soon as it starts, so any output means it ran.
func TestRun_PagerNotStartedWithoutOutput(t *testing.T) {
	t.Setenv("PISTA_PAGER", "echo started; cat")
	desired := writeFile(t, "desired.sql", usersTable)

	tests := []struct {
		name string
		args []string
		code int
	}{
		{name: "fmt", args: []string{"fmt", "--pager", desired}, code: 0},
		{name: "plan error", args: []string{"plan", "--pager", "-c", "invalid://connection", desired}, code: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "out")
			require.NoError(t, err)
			defer f.Close()

			code, _ := runCLI(t, f, tt.args...)
			assert.Equal(t, tt.code, code)

			_, err = f.Seek(0, io.SeekStart)
			require.NoError(t, err)
			got, err := io.ReadAll(f)
			require.NoError(t, err)
			assert.Empty(t, string(got))
		})
	}
}

// The flags that lay SQL out have nothing to change in a JSON document, so
// kong refuses them alongside --json. The parser rejects them before a
// database is reached, so no connection is needed.
func TestRun_DumpJSONExclusiveFlags(t *testing.T) {
	for _, flag := range []string{"--split=/tmp", "--no-format", "--align", "--explain"} {
		t.Run(flag, func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, "dump", "--json", flag)
			// kong exits with 80 on a usage error.
			assert.Equal(t, 80, code)
			assert.Contains(t, stderr, "can't be used together")
			assert.Contains(t, stderr, "--json")
			assert.Empty(t, stdout.String())
		})
	}
}

// --skip-partition-child leaves the partitions out of the dump, so
// --omit-partition-child-index has nothing to leave out, and kong refuses the
// two together.
func TestRun_DumpSkipPartitionChildWithOmitPartitionChildIndex(t *testing.T) {
	var stdout bytes.Buffer
	code, stderr := runCLI(t, &stdout, "dump", "--skip-partition-child", "--omit-partition-child-index")
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "--skip-partition-child and --omit-partition-child-index can't be used together")
	assert.Empty(t, stdout.String())
}

// PISTA_DUMP_OMIT_PARTITION_CHILD_INDEX sets the flag, so kong refuses it with
// --skip-partition-child the same way.
func TestRun_DumpSkipPartitionChildWithOmitPartitionChildIndexEnv(t *testing.T) {
	t.Setenv("PISTA_DUMP_OMIT_PARTITION_CHILD_INDEX", "true")
	var stdout bytes.Buffer
	code, stderr := runCLI(t, &stdout, "dump", "--skip-partition-child")
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "--skip-partition-child and --omit-partition-child-index can't be used together")
	assert.Empty(t, stdout.String())
}

// The connection flags belong to the commands that open a connection, so they
// follow the command instead of preceding it. fmt reads no database and takes
// none of them; parse takes --schemas alone. kong rejects the rest before a
// database is reached, so no connection is needed.
func TestRun_ConnFlagPlacement(t *testing.T) {
	for _, args := range [][]string{
		{"-c", "postgres://postgres@localhost/postgres", "plan", "x.sql"},
		{"-n", "myschema", "dump"},
		{"fmt", "-c", "postgres://postgres@localhost/postgres", "x.sql"},
		{"fmt", "-n", "myschema", "x.sql"},
		{"parse", "-c", "postgres://postgres@localhost/postgres", "x.sql"},
		{"parse", "-m", "old=new", "x.sql"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, args...)
			// kong exits with 80 on a usage error.
			assert.Equal(t, 80, code)
			assert.Contains(t, stderr, "unknown flag")
			assert.Empty(t, stdout.String())
		})
	}
}

// parse keeps --schemas: it opens no connection, but the parser qualifies an
// unqualified name with it.
func TestRun_ParseSchemasFlag(t *testing.T) {
	path := writeFile(t, "schema.sql", "CREATE TABLE users (id integer);")

	var stdout bytes.Buffer
	code, stderr := runCLI(t, &stdout, "parse", "-n", "myschema", path)
	assert.Equal(t, 0, code)
	assert.Empty(t, stderr)
	assert.Contains(t, stdout.String(), `"myschema.users"`)
}

func TestRun_ForceInConfig(t *testing.T) {
	config := writeFile(t, "pista.yml", "force: true\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "--config", config, "apply-from", "plan.json")
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, "error: config key(s) only for the command line: force")
}

// The plan file records the options that decide what is read or what is run,
// so apply-from does not accept them on the command line. kong rejects them
// before the plan file or a database is reached.
func TestRun_ApplyFromRefusesPlanOptions(t *testing.T) {
	for _, args := range [][]string{
		{"apply-from", "--include", "users", "plan.json"},
		{"apply-from", "-n", "myschema", "plan.json"},
		{"apply-from", "--pre-sql", "SELECT 1", "plan.json"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, args...)
			assert.Equal(t, 80, code)
			assert.Contains(t, stderr, "unknown flag")
			assert.Empty(t, stdout.String())
		})
	}
}

// --engine dsql refuses the options DSQL cannot use. kong's xor tag looks at
// whether a flag was given rather than at its value, so the commands refuse
// them in a hook. The hook runs before a database is reached, so no
// connection is needed. Its error is not a kong usage error, so the exit code
// is 1, as for the other hooks.
func TestRun_EngineDSQLRefusesOptions(t *testing.T) {
	desired := writeFile(t, "desired.sql", usersTable)
	tests := []struct {
		args []string
		err  string
	}{
		{[]string{"plan", "--engine", "dsql", "--explain", desired}, "--explain cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--refuse-hazard", "scan", desired}, "--refuse-hazard cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--plan-rules", desired, desired}, "--plan-rules cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--bulk-alter", desired}, "--bulk-alter cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--force-index-concurrently", desired}, "--force-index-concurrently cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--drop-invalid-index", desired}, "--drop-invalid-index cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--drop-invalid-index", desired}, "--drop-invalid-index cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--disable-index-concurrently", desired}, "--disable-index-concurrently cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--concurrently-pre-sql", "SELECT 1", desired}, "--concurrently-pre-sql cannot be used with --engine dsql"},
		{[]string{"plan", "--engine", "dsql", "--concurrently-pre-sql-file", desired, desired}, "--concurrently-pre-sql-file cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--refuse-hazard", "scan", desired}, "--refuse-hazard cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--bulk-alter", desired}, "--bulk-alter cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--with-tx", desired}, "--with-tx cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--try-tx", desired}, "--try-tx cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--exclusive", desired}, "--exclusive cannot be used with --engine dsql"},
		{[]string{"apply", "--engine", "dsql", "--exclusive-wait", "1s", desired}, "--exclusive-wait cannot be used with --engine dsql"},
		{[]string{"apply", "--dsql-no-wait-job", desired}, "--dsql-no-wait-job requires --engine dsql"},
		{[]string{"dump", "--engine", "dsql", "--explain"}, "--explain cannot be used with --engine dsql"},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args[:len(tt.args)-1], " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, tt.args...)
			assert.Equal(t, 1, code)
			assert.Contains(t, stderr, tt.err)
			assert.Empty(t, stdout.String())
		})
	}
}

// PISTA_ENGINE selects the engine the same way, so a flag set beside it is
// refused too.
func TestRun_EngineDSQLEnvRefusesOptions(t *testing.T) {
	t.Setenv("PISTA_ENGINE", "dsql")
	var stdout bytes.Buffer
	code, stderr := runCLI(t, &stdout, "plan", "--explain", writeFile(t, "desired.sql", usersTable))
	assert.Equal(t, 1, code)
	assert.Contains(t, stderr, "--explain cannot be used with --engine dsql")
}

// apply-from takes the engine from the plan file, so its hook reads the file
// to refuse the options that engine cannot use.
func TestRun_ApplyFromEngineDSQLRefusesOptions(t *testing.T) {
	dsqlPlan := writeFile(t, "dsql.json", `{"version":8,"scope":{"engine":"dsql"}}`)
	postgresPlan := writeFile(t, "postgres.json", `{"version":8,"scope":{"engine":"postgres"}}`)
	unknownPlan := writeFile(t, "unknown.json", `{"version":8,"scope":{"engine":"mysql"}}`)
	tests := []struct {
		args []string
		err  string
	}{
		{[]string{"apply-from", "--with-tx", dsqlPlan}, "--with-tx cannot be used with --engine dsql"},
		{[]string{"apply-from", "--try-tx", dsqlPlan}, "--try-tx cannot be used with --engine dsql"},
		{[]string{"apply-from", "--exclusive", dsqlPlan}, "--exclusive cannot be used with --engine dsql"},
		{[]string{"apply-from", "--dsql-no-wait-job", postgresPlan}, "--dsql-no-wait-job requires --engine dsql"},
		{[]string{"apply-from", unknownPlan}, `unknown engine "mysql"`},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, tt.args...)
			assert.Equal(t, 1, code)
			assert.Contains(t, stderr, tt.err)
			assert.Empty(t, stdout.String())
		})
	}
}

// A value kong does not know is refused by the enum tag.
func TestRun_EngineUnknown(t *testing.T) {
	var stdout bytes.Buffer
	code, stderr := runCLI(t, &stdout, "dump", "--engine", "mysql")
	assert.Equal(t, 80, code)
	assert.Contains(t, stderr, `--engine must be one of "postgres","dsql"`)
}

// Without --git, diff takes exactly two files. Any other count is a usage
// error, which exits with 80 before a file is read.
func TestRun_DiffWrongFileCount(t *testing.T) {
	for _, files := range [][]string{{"only.sql"}, {"a.sql", "b.sql", "c.sql"}} {
		t.Run(strings.Join(files, " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, append([]string{"diff"}, files...)...)
			assert.Equal(t, 80, code)
			assert.Contains(t, stderr, "diff takes a current and a desired schema SQL file")
			assert.Empty(t, stdout.String())
		})
	}
}

// With --git, every file is read at both ends of the range, so one file or
// three are accepted.
func TestRun_DiffGitFileCount(t *testing.T) {
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_SYSTEM", os.DevNull)
	t.Chdir(t.TempDir())

	git := func(args ...string) {
		t.Helper()
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, "git %v: %s", args, out)
	}
	git("init", "-q", "-b", "main")
	git("config", "user.email", "test@example.com")
	git("config", "user.name", "test")
	for _, name := range []string{"a.sql", "b.sql", "c.sql"} {
		table := strings.TrimSuffix(name, ".sql")
		require.NoError(t, os.WriteFile(name, []byte("CREATE TABLE "+table+" (id int);\n"), 0o644))
	}
	git("add", ".")
	git("commit", "-q", "-m", "first")
	require.NoError(t, os.WriteFile("a.sql", []byte("CREATE TABLE a (id int, name text);\n"), 0o644))

	for _, files := range [][]string{{"a.sql"}, {"a.sql", "b.sql", "c.sql"}} {
		t.Run(strings.Join(files, " "), func(t *testing.T) {
			var stdout bytes.Buffer
			code, stderr := runCLI(t, &stdout, append([]string{"diff", "--git", "HEAD"}, files...)...)
			assert.Equal(t, 0, code)
			assert.Empty(t, stderr)
			assert.Equal(t, "ALTER TABLE public.a ADD COLUMN name text;\n", stdout.String())
		})
	}
}

func TestRun_FmtSplit(t *testing.T) {
	path := writeFile(t, "schema.sql", "CREATE TABLE users (id integer);\nCREATE INDEX users_id ON users (id);\n")
	dir := filepath.Join(t.TempDir(), "out")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "--split", dir, path)
	assert.Equal(t, 0, code, stderr)
	assert.Equal(t, filepath.Join(dir, "users.sql")+"\n", out.String())

	got, err := os.ReadFile(filepath.Join(dir, "users.sql"))
	require.NoError(t, err)
	assert.Equal(t, "CREATE TABLE users (\n    id integer\n);\n\nCREATE INDEX users_id ON users (id);\n", string(got))
}

func TestRun_FmtSplitWithCheck(t *testing.T) {
	path := writeFile(t, "schema.sql", "CREATE TABLE users (id integer);\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "fmt", "--split", t.TempDir(), "--check", path)
	assert.NotEqual(t, 0, code)
	assert.Contains(t, stderr, "--check and --split can't be used together")
}

// The split key of the config file is dump's. fmt reads --split from the
// command line only, so the key leaves fmt formatting in place.
func TestRun_SplitInConfigLeavesFmt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "out")
	config := writeFile(t, "pista.yml", "split: "+dir+"\n")
	path := writeFile(t, "schema.sql", "CREATE TABLE users (id integer);\n")

	var out bytes.Buffer
	code, stderr := runCLI(t, &out, "--config", config, "fmt", path)
	assert.Equal(t, 0, code, stderr)
	assert.Equal(t, path+"\n", out.String())

	_, err := os.Stat(dir)
	assert.True(t, os.IsNotExist(err))
}

// The list comes from the flag, the environment variable or the config file,
// and parse and lint check it as plan and apply do.
func TestRun_AllowMetaKey(t *testing.T) {
	bad := writeFile(t, "bad.sql", "-- pista:meta onwer=a\nCREATE TABLE public.t (id integer);\n")
	good := writeFile(t, "good.sql", "-- pista:meta owner=a note=x\nCREATE TABLE public.t (id integer);\n")
	rules := writeFile(t, "rules.yml", "rules:\n  - {name: r, on: table, assert: 'true', message: m}\n")
	config := writeFile(t, "pista.yml", "allow-meta-key:\n  - table:owner\n  - note\n")
	const want = "key onwer is not allowed on a table"

	var out bytes.Buffer
	for name, args := range map[string][]string{
		"parse":  {"parse", "--allow-meta-key", "table:owner,note"},
		"lint":   {"lint", "-r", rules, "--allow-meta-key", "table:owner", "--allow-meta-key", "note"},
		"config": {"-C", config, "parse"},
	} {
		t.Run(name, func(t *testing.T) {
			code, stderr := runCLI(t, &out, append(args, bad)...)
			assert.Equal(t, 1, code)
			assert.Contains(t, stderr, want)

			code, stderr = runCLI(t, &out, append(args, good)...)
			assert.Equal(t, 0, code, stderr)
		})
	}

	t.Run("invalid item", func(t *testing.T) {
		code, stderr := runCLI(t, &out, "parse", "--allow-meta-key", "tabel:owner", good)
		assert.Equal(t, 80, code)
		assert.Contains(t, stderr, "the kind must be table, column or view, not tabel")
	})

	t.Run("environment", func(t *testing.T) {
		t.Setenv("PISTA_ALLOW_META_KEY", "table:owner,note")
		code, stderr := runCLI(t, &out, "parse", bad)
		assert.Equal(t, 1, code)
		assert.Contains(t, stderr, want)
	})
}
