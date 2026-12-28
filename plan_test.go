package pistachio

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/parser"
	"github.com/winebarrel/pistachio/test/testutil"
)

type planTestCase struct {
	Init    string `yaml:"init"`
	Desired string `yaml:"desired"`
	Plan    string `yaml:"plan"`
	Error   string `yaml:"error"`
	// MinPG skips the fixture on a server older than this major version, for
	// syntax that does not exist there. PostgreSQL 16 added the SQL/JSON
	// constructors, 17 the query functions.
	MinPG int `yaml:"min_pg,omitempty"`
	// MaxPG skips the fixture on a server newer than this major version, for
	// a shape a later one no longer allows. PostgreSQL 18 rejects an unlogged
	// partitioned table.
	MaxPG                    int              `yaml:"max_pg,omitempty"`
	Count                    *expectedCount   `yaml:"count,omitempty"`
	DropPolicy               *planDropPolicy  `yaml:"drop_policy,omitempty"`
	DisallowedDrops          string           `yaml:"disallowed_drops,omitempty"`
	Ignored                  string           `yaml:"ignored,omitempty"`
	DisableIndexConcurrently bool             `yaml:"disable_index_concurrently,omitempty"`
	ForceIndexConcurrently   bool             `yaml:"force_index_concurrently,omitempty"`
	CreateIndexBeforeDrop    bool             `yaml:"create_index_before_drop,omitempty"`
	DropInvalidIndex         bool             `yaml:"drop_invalid_index,omitempty"`
	BulkAlter                bool             `yaml:"bulk_alter,omitempty"`
	NotNullViaCheck          bool             `yaml:"not_null_via_check,omitempty"`
	NotNullViaNotValid       bool             `yaml:"not_null_via_not_valid,omitempty"`
	AssumeValidated          bool             `yaml:"assume_validated,omitempty"`
	EvaluateLiterals         bool             `yaml:"evaluate_literals,omitempty"`
	AllowMetaKey             []parser.MetaKey `yaml:"allow_meta_key,omitempty"`
	Include                  []string         `yaml:"include,omitempty"`
	Exclude                  []string         `yaml:"exclude,omitempty"`
	Enable                   []string         `yaml:"enable,omitempty"`
	Disable                  []string         `yaml:"disable,omitempty"`
	ManageRoutine            bool             `yaml:"manage_routine,omitempty"`
	ManageStorageParam       bool             `yaml:"manage_storage_param,omitempty"`
	SkipPartitionChild       bool             `yaml:"skip_partition_child,omitempty"`
	PreSQL                   string           `yaml:"pre_sql,omitempty"`
	// PreSQLFile holds SQL content; the runner writes it to a temp file and
	// passes the path to PlanOptions.PreSQLFile.
	PreSQLFile         string `yaml:"pre_sql_file,omitempty"`
	ConcurrentlyPreSQL string `yaml:"concurrently_pre_sql,omitempty"`
	// ConcurrentlyPreSQLFile holds SQL content; the runner writes it to a temp
	// file and passes the path to PlanOptions.ConcurrentlyPreSQLFile.
	ConcurrentlyPreSQLFile string `yaml:"concurrently_pre_sql_file,omitempty"`
	// Explain sets --explain, so the plan carries a comment before each
	// statement that scans or rewrites a table. The row and page counts it
	// prints come from pg_class, so an init that wants them runs ANALYZE.
	// That also dates the estimate, which the comment prints; write {{today}}
	// in the expected plan for it.
	Explain bool `yaml:"explain,omitempty"`
	// RefuseHazard sets --refuse-hazard. Refused is the message the plan is
	// refused with, or empty for a plan it lets through.
	RefuseHazard []string `yaml:"refuse_hazard,omitempty"`
	Refused      string   `yaml:"refused,omitempty"`
	// PlanRules holds the content of a rule file; the runner writes it to a
	// temp file and passes the path to --plan-rules.
	PlanRules string `yaml:"plan_rules,omitempty"`
}

// expandToday puts today's date where an expected plan writes {{today}}, for
// the date --explain prints next to a size the init SQL has just analyzed.
func expandToday(plan string) string {
	return strings.ReplaceAll(plan, "{{today}}", time.Now().Format(time.DateOnly))
}

// writePlanRules writes the plan rules of a fixture to a file, and returns the
// value of --plan-rules, or nil when the fixture has none.
func writePlanRules(t *testing.T, rules string) []string {
	t.Helper()
	if rules == "" {
		return nil
	}
	path := filepath.Join(t.TempDir(), "rules.yml")
	require.NoError(t, os.WriteFile(path, []byte(rules), 0o644))
	return []string{path}
}

type planDropPolicy struct {
	AllowDrop []string `yaml:"allow_drop"`
}

// expectedCount holds optional assertions for ObjectCount fields. Each pointer
// is checked only when set, so a fixture can pin individual counts without
// having to specify every field.
type expectedCount struct {
	Tables         *int `yaml:"tables,omitempty"`
	Views          *int `yaml:"views,omitempty"`
	Enums          *int `yaml:"enums,omitempty"`
	Domains        *int `yaml:"domains,omitempty"`
	CompositeTypes *int `yaml:"composite_types,omitempty"`
	Sequences      *int `yaml:"sequences,omitempty"`
	Routines       *int `yaml:"routines,omitempty"`
}

func assertExpectedCount(t *testing.T, want *expectedCount, got ObjectCount) {
	t.Helper()
	if want == nil {
		return
	}
	if want.Tables != nil {
		assert.Equal(t, *want.Tables, got.Tables, "Count.Tables")
	}
	if want.Views != nil {
		assert.Equal(t, *want.Views, got.Views, "Count.Views")
	}
	if want.Enums != nil {
		assert.Equal(t, *want.Enums, got.Enums, "Count.Enums")
	}
	if want.Domains != nil {
		assert.Equal(t, *want.Domains, got.Domains, "Count.Domains")
	}
	if want.CompositeTypes != nil {
		assert.Equal(t, *want.CompositeTypes, got.CompositeTypes, "Count.CompositeTypes")
	}
	if want.Sequences != nil {
		assert.Equal(t, *want.Sequences, got.Sequences, "Count.Sequences")
	}
	if want.Routines != nil {
		if assert.NotNil(t, got.Routines, "Count.Routines") {
			assert.Equal(t, *want.Routines, *got.Routines, "Count.Routines")
		}
	}
}

func TestPlan_InvalidConnString(t *testing.T) {
	ctx := context.Background()
	client := NewClient(&Options{
		ConnString: "invalid://connection",
		Schemas:    []string{"public"},
	})

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte("CREATE TABLE t (id int);"), 0o644))

	_, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.Error(t, err)
}

func TestPlan_WithPassword(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Password:   "dummy",
		Schemas:    []string{"public"},
	})

	got, err := client.Plan(ctx, &PlanOptions{AllowDrop: []string{"all"}, Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.Contains(t, got.SQL, "CREATE TABLE public.users")
}

func TestPlan_NoReadOnly(t *testing.T) {
	// With NoReadOnly the connection is opened read-write. Plan never writes,
	// so the output is the same; this just exercises the plumbing.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	got, err := client.Plan(ctx, &PlanOptions{NoReadOnly: true, Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.Contains(t, got.SQL, "CREATE TABLE public.users")
}

func TestPlan_InvalidDesiredFile(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Plan(ctx, &PlanOptions{Files: []string{"/nonexistent/file.sql"}})
	require.Error(t, err)
}

func TestPlan_EmptySchemas(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte("CREATE TABLE t (id int);"), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{},
	})

	_, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.Error(t, err)
	assert.EqualError(t, err, "at least one schema must be specified with --schemas")
}

func TestPlan_BlankSchemaName(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte("CREATE TABLE t (id int);"), 0o644))

	for _, name := range []string{"", "   "} {
		t.Run(fmt.Sprintf("%q", name), func(t *testing.T) {
			client := NewClient(&Options{
				ConnString: conn.Config().ConnString(),
				Schemas:    []string{name},
			})

			_, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
			require.Error(t, err)
			assert.EqualError(t, err, "--schemas must not contain empty or whitespace-only entries")
		})
	}
}

func TestPlan_InvalidConcurrentlyPreSQLFile(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Plan(ctx, &PlanOptions{
		Files:                  []string{desiredFile},
		ConcurrentlyPreSQLFile: "/nonexistent/file.sql",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read concurrently-pre-SQL file")
}

func TestPlan_WithPreSQLFile_InvalidFile(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Plan(ctx, &PlanOptions{
		Files:      []string{desiredFile},
		PreSQLFile: "/nonexistent/pre.sql",
	})
	require.Error(t, err)
}

// A check plan cannot evaluate leaves the statement in the plan with the
// reason recorded. This is a Go test rather than a fixture because the output
// carries the PostgreSQL error text, which is not stable enough to match
// exactly across server versions.
func TestPlan_ExecuteCheckUnevaluable(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:execute SELECT NOT EXISTS (SELECT 1 FROM public.audit_log)
INSERT INTO public.audit_log (id, note) VALUES (1, 'seed');
CREATE TABLE public.audit_log (
    id integer NOT NULL,
    note text,
    CONSTRAINT audit_log_pkey PRIMARY KEY (id)
);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	result, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.True(t, result.HasChanges)
	assert.Contains(t, result.SQL, "CREATE TABLE public.audit_log")
	assert.Contains(t, result.SQL, "INSERT INTO public.audit_log")
	assert.Contains(t, result.SQL, "check SQL could not be evaluated at plan time")
	assert.Contains(t, result.SQL, "apply will decide")
	// The note must stay on one comment line so the plan is still valid SQL.
	for line := range strings.SplitSeq(result.SQL, "\n") {
		if strings.Contains(line, "could not be evaluated") {
			assert.True(t, strings.HasPrefix(line, "-- "), "note must be a comment: %q", line)
		}
	}
}

func TestPlan_RenameColumn_NonPublicSchema(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, "myschema", `
CREATE TABLE myschema.events (
    id integer NOT NULL,
    occurred_at timestamp NOT NULL,
    CONSTRAINT events_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_events_time ON myschema.events (occurred_at);
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE myschema.events (
    id integer NOT NULL,
    -- pista:renamed-from occurred_at
    event_time timestamp NOT NULL,
    CONSTRAINT events_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_events_time ON myschema.events (event_time);`), 0o644))

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE myschema.events RENAME COLUMN occurred_at TO event_time;", strings.TrimSpace(got.SQL))
}

// Outside the search_path the catalog writes a trigger's relation with its
// schema, so the rename has to keep that schema in the definition.
func TestPlan_RenameTableAndView_Triggers_NonPublicSchema(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, "myschema", `
CREATE FUNCTION myschema.stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
CREATE TABLE myschema.users (id integer NOT NULL);
CREATE CONSTRAINT TRIGGER users_check AFTER INSERT ON myschema.users
    FOR EACH ROW EXECUTE FUNCTION myschema.stamp();
CREATE TRIGGER users_stamp BEFORE UPDATE ON myschema.users
    FOR EACH ROW WHEN (OLD.id <> NEW.id) EXECUTE FUNCTION myschema.stamp();
CREATE TABLE myschema.items (id integer NOT NULL);
CREATE VIEW myschema.active_users AS SELECT id FROM myschema.items;
CREATE TRIGGER active_users_ins INSTEAD OF INSERT ON myschema.active_users
    FOR EACH ROW EXECUTE FUNCTION myschema.stamp();
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:renamed-from myschema.users
CREATE TABLE myschema.accounts (id integer NOT NULL);
CREATE CONSTRAINT TRIGGER users_check AFTER INSERT ON myschema.accounts
    FOR EACH ROW EXECUTE FUNCTION myschema.stamp();
CREATE TRIGGER users_stamp BEFORE UPDATE ON myschema.accounts
    FOR EACH ROW WHEN (OLD.id <> NEW.id) EXECUTE FUNCTION myschema.stamp();
CREATE TABLE myschema.items (id integer NOT NULL);
-- pista:renamed-from myschema.active_users
CREATE VIEW myschema.user_list AS SELECT id FROM myschema.items;
CREATE TRIGGER active_users_ins INSTEAD OF INSERT ON myschema.user_list
    FOR EACH ROW EXECUTE FUNCTION myschema.stamp();`), 0o644))

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.Equal(t, `ALTER TABLE myschema.users RENAME TO accounts;
ALTER VIEW myschema.active_users RENAME TO user_list;`, strings.TrimSpace(got.SQL))
	assert.Empty(t, got.DisallowedDrops)
}

func TestPlan(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	pgMajor := testutil.ServerMajorVersion(t, ctx, conn)
	pool := testutil.NewDBPool(t)

	files, err := filepath.Glob("testdata/plan/*.yml")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")

		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc := loadYAML[planTestCase](t, file)
			if tc.MinPG > 0 && pgMajor < tc.MinPG {
				t.Skipf("requires PostgreSQL %d or later", tc.MinPG)
			}
			if tc.MaxPG > 0 && pgMajor > tc.MaxPG {
				t.Skipf("requires PostgreSQL %d or earlier", tc.MaxPG)
			}
			db := pool.Connect(t)
			testutil.SetupDB(t, ctx, db, tc.Init)

			tmpDir := t.TempDir()
			desiredFile := filepath.Join(tmpDir, "desired.sql")
			require.NoError(t, os.WriteFile(desiredFile, []byte(tc.Desired), 0o644))
			var preSQLFile, concurrentlyPreSQLFile string
			if tc.PreSQLFile != "" {
				preSQLFile = filepath.Join(tmpDir, "pre.sql")
				require.NoError(t, os.WriteFile(preSQLFile, []byte(tc.PreSQLFile), 0o644))
			}
			if tc.ConcurrentlyPreSQLFile != "" {
				concurrentlyPreSQLFile = filepath.Join(tmpDir, "concurrently-pre.sql")
				require.NoError(t, os.WriteFile(concurrentlyPreSQLFile, []byte(tc.ConcurrentlyPreSQLFile), 0o644))
			}
			client := NewClient(&Options{
				ConnString:         db.Config().ConnString(),
				Schemas:            []string{"public"},
				Include:            tc.Include,
				Exclude:            tc.Exclude,
				Enable:             tc.Enable,
				Disable:            tc.Disable,
				ManageRoutine:      tc.ManageRoutine,
				ManageStorageParam: tc.ManageStorageParam,
				SkipPartitionChild: tc.SkipPartitionChild,
			})

			dropPolicy := DropPolicy{AllowDrop: []string{"all"}}
			if tc.DropPolicy != nil {
				dropPolicy = DropPolicy{AllowDrop: tc.DropPolicy.AllowDrop}
			}
			got, err := client.Plan(ctx, &PlanOptions{
				DropPolicy:               dropPolicy,
				Files:                    []string{desiredFile},
				DisableIndexConcurrently: tc.DisableIndexConcurrently,
				ForceIndexConcurrently:   tc.ForceIndexConcurrently,
				CreateIndexBeforeDrop:    tc.CreateIndexBeforeDrop,
				DropInvalidIndex:         tc.DropInvalidIndex,
				BulkAlter:                tc.BulkAlter,
				NotNullViaCheck:          tc.NotNullViaCheck,
				NotNullViaNotValid:       tc.NotNullViaNotValid,
				AssumeValidated:          tc.AssumeValidated,
				EvaluateLiterals:         tc.EvaluateLiterals,
				AllowMetaKey:             tc.AllowMetaKey,
				PreSQL:                   tc.PreSQL,
				PreSQLFile:               preSQLFile,
				ConcurrentlyPreSQL:       tc.ConcurrentlyPreSQL,
				ConcurrentlyPreSQLFile:   concurrentlyPreSQLFile,
				Explain:                  tc.Explain,
				RefuseHazard:             tc.RefuseHazard,
				PlanRules:                writePlanRules(t, tc.PlanRules),
			})
			if tc.Error != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.Error)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, strings.TrimSpace(expandToday(tc.Plan)), strings.TrimSpace(got.SQL))
			assert.Equal(t, strings.TrimSpace(tc.DisallowedDrops), strings.TrimSpace(got.DisallowedDrops))
			assert.Equal(t, strings.TrimSpace(tc.Ignored), strings.TrimSpace(got.Ignored))
			assert.Equal(t, got.SQL != "", got.HasChanges, "HasChanges must match presence of executable SQL")
			assertExpectedCount(t, tc.Count, got.Count)
			if tc.Refused != "" {
				require.NotNil(t, got.Refused, "Refused")
				assert.Equal(t, tc.Refused, got.Refused.Error())
			} else {
				assert.Nil(t, got.Refused, "Refused")
			}
		})
	}
}

// A -- pista:execute check runs under the same search_path in plan as in
// apply, so an unqualified name in it resolves to the same object in both.
// Without that, the check below cannot see myschema.flags, the plan reports it
// as unevaluable and keeps the statement, and apply then skips it.
func TestPlan_ExecuteCheckUsesTargetSearchPath(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, "myschema", `
CREATE TABLE myschema.flags (
    id integer NOT NULL,
    CONSTRAINT flags_pkey PRIMARY KEY (id)
);
INSERT INTO myschema.flags (id) VALUES (1);
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE myschema.flags (
    id integer NOT NULL,
    CONSTRAINT flags_pkey PRIMARY KEY (id)
);
-- pista:execute SELECT NOT EXISTS (SELECT 1 FROM flags)
INSERT INTO myschema.flags (id) VALUES (2);
`), 0o644))

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.False(t, got.HasChanges)
	assert.Empty(t, got.SQL)
}

// --explain adds the TOAST relation's pages to the table's size, since a
// rewrite copies them too, and writes the total the way pg_size_pretty does.
// This is a Go test rather than a fixture because only VACUUM sets the TOAST
// relation's relpages and it cannot run inside the implicit transaction the
// fixture harness loads its init SQL in. Both expectations are read back from
// the server, so neither depends on how it compressed the value.
func TestPlan_ExplainCountsToastPages(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.docs (
    id integer NOT NULL,
    body text,
    CONSTRAINT docs_pkey PRIMARY KEY (id)
);
INSERT INTO public.docs SELECT g, repeat(md5(g::text), 20000) FROM generate_series(1, 5) g;`)

	// VACUUM writes both relations' relpages; ANALYZE leaves the TOAST
	// relation's at zero.
	_, err := conn.Exec(ctx, "VACUUM ANALYZE public.docs")
	require.NoError(t, err)

	var mainBytes, toastBytes int64
	var wantSize string
	require.NoError(t, conn.QueryRow(ctx, `
		SELECT
			c.relpages::bigint * 8192,
			COALESCE(t.relpages, 0)::bigint * 8192,
			pg_size_pretty((c.relpages + COALESCE(t.relpages, 0))::bigint * 8192)
		FROM pg_class c LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
		WHERE c.relname = 'docs'
	`).Scan(&mainBytes, &toastBytes, &wantSize))
	require.Positive(t, toastBytes, "the value must be large enough to be TOASTed")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.docs (
    id bigint NOT NULL,
    body text,
    CONSTRAINT docs_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Explain: true, Files: []string{desiredFile}})
	require.NoError(t, err)

	line, _, _ := strings.Cut(got.SQL, "\n")
	require.True(t, strings.HasPrefix(line, "-- rewrite,"), "want a rewrite comment, got %q", line)
	assert.Contains(t, line, "~5 rows, "+wantSize+",", "the TOAST pages belong in the size, printed as pg_size_pretty writes it")
}

// Fixtures run in public, so this Go test covers a foreign key reference
// without a schema name in another schema.
func TestPlan_ExplainUnqualifiedForeignKey_NonPublicSchema(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, "myschema", `
CREATE TABLE myschema.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE TABLE myschema.posts (
    id integer NOT NULL,
    user_id integer NOT NULL,
    CONSTRAINT posts_pkey PRIMARY KEY (id)
);
INSERT INTO myschema.users SELECT g FROM generate_series(1, 3) g;
ANALYZE myschema.users;
ANALYZE myschema.posts;
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE myschema.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE TABLE myschema.posts (
    id integer NOT NULL,
    user_id integer NOT NULL,
    CONSTRAINT posts_pkey PRIMARY KEY (id),
    CONSTRAINT posts_user_id_fkey FOREIGN KEY (user_id) REFERENCES users (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Explain: true, Files: []string{desiredFile}})
	require.NoError(t, err)

	line, _, _ := strings.Cut(got.SQL, "\n")
	assert.Contains(t, line, ", myschema.users (~3 rows, ")
}

// A type in a schema whose name needs quoting has to be quoted when the server
// resolves it. Unquoted, the server folds the name to lower case and finds no
// such type.
func TestPlan_ExplainTypeInQuotedSchema(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, `"App"`, `
CREATE DOMAIN "App".plain_text AS text;
CREATE DOMAIN "App".posint AS integer CHECK (VALUE > 0);
CREATE TABLE "App".users (
    id integer NOT NULL,
    note text,
    code integer,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
INSERT INTO "App".users SELECT g, 'n', g FROM generate_series(1, 3) g;
ANALYZE "App".users;
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE DOMAIN "App".plain_text AS text;
CREATE DOMAIN "App".posint AS integer CHECK (VALUE > 0);
CREATE TABLE "App".users (
    id integer NOT NULL,
    note "App".plain_text,
    code "App".posint,
    extra "App".posint,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"App"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Explain: true, Files: []string{desiredFile}})
	require.NoError(t, err)

	lines := strings.Split(strings.TrimSpace(got.SQL), "\n")
	require.Len(t, lines, 5, got.SQL)
	// A constrained domain is checked by rewriting the table, whether the
	// column is added with it or changed to it.
	assert.True(t, strings.HasPrefix(lines[0], `-- rewrite, blocks reads and writes: "App".users (`), lines[0])
	assert.Equal(t, `ALTER TABLE "App".users ADD COLUMN extra "App".posint;`, lines[1])
	// An unconstrained domain over the same type is a relabel.
	assert.Equal(t, `ALTER TABLE "App".users ALTER COLUMN note SET DATA TYPE "App".plain_text;`, lines[2])
	assert.True(t, strings.HasPrefix(lines[3], `-- rewrite, blocks reads and writes: "App".users (`), lines[3])
	assert.Equal(t, `ALTER TABLE "App".users ALTER COLUMN code SET DATA TYPE "App".posint;`, lines[4])
}

// Outside the search_path the catalog qualifies a sequence in a column default,
// so the serial check, the owned sequence and a dump of them have to agree on
// the qualified name.
func TestPlan_OwnedSequence_NonPublicSchema(t *testing.T) {
	ctx := context.Background()

	connString := setupSchemaDB(t, ctx, "myschema", `
CREATE SEQUENCE myschema.custom_seq CACHE 10;
CREATE TABLE myschema.users (
    id bigint DEFAULT nextval('myschema.custom_seq') NOT NULL,
    code serial NOT NULL
);
ALTER SEQUENCE myschema.custom_seq OWNED BY myschema.users.id;
CREATE SEQUENCE myschema.loose_seq OWNED BY myschema.users.code;
`)

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	dumped, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)
	dump := dumped.String()
	assert.Contains(t, dump, "id bigint DEFAULT nextval('myschema.custom_seq'::regclass) NOT NULL")
	assert.Contains(t, dump, "code serial NOT NULL")
	assert.Contains(t, dump, "ALTER SEQUENCE myschema.custom_seq OWNED BY myschema.users.id;")
	assert.Contains(t, dump, "ALTER SEQUENCE myschema.loose_seq OWNED BY myschema.users.code;")
	assert.NotContains(t, dump, "CREATE SEQUENCE myschema.users_code_seq")

	dir := t.TempDir()
	dumpFile := filepath.Join(dir, "dump.sql")
	require.NoError(t, os.WriteFile(dumpFile, []byte(dump), 0o644))
	got, err := client.Plan(ctx, &PlanOptions{Files: []string{dumpFile}})
	require.NoError(t, err)
	assert.Empty(t, strings.TrimSpace(got.SQL))

	// The serial written the way pg_dump writes it, and the loose sequence
	// detached.
	desiredFile := filepath.Join(dir, "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE SEQUENCE myschema.custom_seq CACHE 10;
CREATE SEQUENCE myschema.users_code_seq AS integer;
CREATE SEQUENCE myschema.loose_seq;
CREATE TABLE myschema.users (
    id bigint DEFAULT nextval('myschema.custom_seq'::regclass) NOT NULL,
    code integer DEFAULT nextval('myschema.users_code_seq'::regclass) NOT NULL
);
ALTER SEQUENCE myschema.custom_seq OWNED BY myschema.users.id;
ALTER SEQUENCE myschema.users_code_seq OWNED BY myschema.users.code;`), 0o644))
	got, err = client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)
	assert.Equal(t, "ALTER SEQUENCE myschema.loose_seq OWNED BY NONE;", strings.TrimSpace(got.SQL))
}
