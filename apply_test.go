package pistachio

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/parser"
	"github.com/winebarrel/pistachio/test/testutil"
)

type applyTestCase struct {
	Init                     string           `yaml:"init"`
	Desired                  string           `yaml:"desired"`
	Applied                  string           `yaml:"applied"`
	AppliedPG16              string           `yaml:"applied_pg16,omitempty"`
	AppliedPG17              string           `yaml:"applied_pg17,omitempty"`
	AppliedPG18              string           `yaml:"applied_pg18,omitempty"`
	AppliedSQL               *string          `yaml:"applied_sql,omitempty"`
	MinPG                    int              `yaml:"min_pg,omitempty"`
	Count                    *expectedCount   `yaml:"count,omitempty"`
	DisallowedDrops          string           `yaml:"disallowed_drops,omitempty"`
	DropPolicy               *applyDropPolicy `yaml:"drop_policy,omitempty"`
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
	Timing                   bool             `yaml:"timing,omitempty"`
	Include                  []string         `yaml:"include,omitempty"`
	Exclude                  []string         `yaml:"exclude,omitempty"`
	Enable                   []string         `yaml:"enable,omitempty"`
	Disable                  []string         `yaml:"disable,omitempty"`
	ManageRoutine            bool             `yaml:"manage_routine,omitempty"`
	ManageStorageParam       bool             `yaml:"manage_storage_param,omitempty"`
	SkipPartitionChild       bool             `yaml:"skip_partition_child,omitempty"`
	PreSQL                   string           `yaml:"pre_sql,omitempty"`
	// PreSQLFile holds SQL content; the runner writes it to a temp file and
	// passes the path to ApplyOptions.PreSQLFile.
	PreSQLFile         string `yaml:"pre_sql_file,omitempty"`
	ConcurrentlyPreSQL string `yaml:"concurrently_pre_sql,omitempty"`
	// ConcurrentlyPreSQLFile holds SQL content; the runner writes it to a temp
	// file and passes the path to ApplyOptions.ConcurrentlyPreSQLFile.
	ConcurrentlyPreSQLFile string `yaml:"concurrently_pre_sql_file,omitempty"`
	// SkipDriftCheck turns off the post-apply re-plan. Every case runs Plan
	// against the same desired SQL after Apply and asserts that no further DDL
	// is produced, which catches an apply that succeeds while a parser/diff bug
	// would generate a spurious diff on the next run (e.g. CONCURRENTLY not
	// stripped from index defs). Set it only where the case leaves drift on
	// purpose, such as pre-SQL that creates an object the desired schema does
	// not describe.
	SkipDriftCheck bool `yaml:"skip_drift_check,omitempty"`
}

type applyDropPolicy struct {
	AllowDrop []string `yaml:"allow_drop"`
}

// timingComment matches the comment --timing writes after a statement. The
// elapsed time varies from run to run, so a fixture writes the line as
// "-- Time: <elapsed>" and the runner rewrites the real output to match.
var timingCommentRE = regexp.MustCompile(`-- Time: [0-9]+\.[0-9]+ ms`)

func normalizeTimings(s string) string {
	return timingCommentRE.ReplaceAllString(s, "-- Time: <elapsed>")
}

func (tc *applyTestCase) expectedApplied(major int) string {
	switch major {
	case 16:
		if tc.AppliedPG16 != "" {
			return tc.AppliedPG16
		}
	case 17:
		if tc.AppliedPG17 != "" {
			return tc.AppliedPG17
		}
	default:
		// The PG18 variant also holds for every later version.
		if major >= 18 && tc.AppliedPG18 != "" {
			return tc.AppliedPG18
		}
	}
	return tc.Applied
}

func TestApply(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	pgMajor := testutil.ServerMajorVersion(t, ctx, conn)
	pool := testutil.NewDBPool(t)

	files, err := filepath.Glob("testdata/apply/*.yml")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tc := loadYAML[applyTestCase](t, file)
			if tc.MinPG > 0 && pgMajor < tc.MinPG {
				t.Skipf("requires PostgreSQL %d or later", tc.MinPG)
			}
			db := pool.Connect(t)
			testutil.SetupDB(t, ctx, db, tc.Init)

			// Apply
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
			var buf bytes.Buffer
			result, err := client.Apply(ctx, &ApplyOptions{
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
				Timing:                   tc.Timing,
				PreSQL:                   tc.PreSQL,
				PreSQLFile:               preSQLFile,
				ConcurrentlyPreSQL:       tc.ConcurrentlyPreSQL,
				ConcurrentlyPreSQLFile:   concurrentlyPreSQLFile,
			}, &buf)
			require.NoError(t, err)
			if tc.AppliedSQL != nil {
				assert.Equal(t, strings.TrimSpace(*tc.AppliedSQL), strings.TrimSpace(normalizeTimings(buf.String())))
			}
			assert.Equal(t, strings.TrimSpace(tc.DisallowedDrops), strings.TrimSpace(result.DisallowedDrops))
			assertExpectedCount(t, tc.Count, result.Count)

			// Verify. The dump takes a client of its own: the applied schema
			// is checked whole, including the objects --include and friends
			// left out of the apply, and the filters now sit on the client.
			dumpClient := NewClient(&Options{
				ConnString:         db.Config().ConnString(),
				Schemas:            []string{"public"},
				ManageRoutine:      tc.ManageRoutine,
				ManageStorageParam: tc.ManageStorageParam,
			})
			got, err := dumpClient.Dump(ctx, &DumpOptions{})
			require.NoError(t, err)
			assert.Equal(t, strings.TrimSpace(tc.expectedApplied(pgMajor)), strings.TrimSpace(got.String()))

			if !tc.SkipDriftCheck {
				plan, err := client.Plan(ctx, &PlanOptions{
					DropPolicy:               dropPolicy,
					Files:                    []string{desiredFile},
					DisableIndexConcurrently: tc.DisableIndexConcurrently,
					ForceIndexConcurrently:   tc.ForceIndexConcurrently,
					CreateIndexBeforeDrop:    tc.CreateIndexBeforeDrop,
					DropInvalidIndex:         tc.DropInvalidIndex,
					NotNullViaCheck:          tc.NotNullViaCheck,
					NotNullViaNotValid:       tc.NotNullViaNotValid,
					AssumeValidated:          tc.AssumeValidated,
					EvaluateLiterals:         tc.EvaluateLiterals,
					AllowMetaKey:             tc.AllowMetaKey,
					PreSQL:                   tc.PreSQL,
					PreSQLFile:               preSQLFile,
					ConcurrentlyPreSQL:       tc.ConcurrentlyPreSQL,
					ConcurrentlyPreSQLFile:   concurrentlyPreSQLFile,
				})
				require.NoError(t, err)
				assert.Empty(t, plan.SQL, "expected no drift after apply")
			}
		})
	}
}

func TestApply_RenameColumn_NonPublicSchema(t *testing.T) {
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

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.NoError(t, err)

	got, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)
	// PG18 keeps the automatic NOT NULL name across the rename.
	eventTime := "event_time timestamp without time zone NOT NULL"
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	if testutil.ServerMajorVersion(t, ctx, conn) >= 18 {
		eventTime = "event_time timestamp without time zone CONSTRAINT events_occurred_at_not_null NOT NULL"
	}
	expected := `-- myschema.events
CREATE TABLE myschema.events (
    id integer NOT NULL,
    ` + eventTime + `,
    CONSTRAINT events_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_events_time ON myschema.events USING btree (event_time);`
	assert.Equal(t, strings.TrimSpace(expected), strings.TrimSpace(got.String()))
}

// Regression: a CREATE TABLE in a non-public schema whose column type is an
// unqualified DOMAIN defined in public must come AFTER the CREATE DOMAIN in
// the apply order. Toposort previously did not model PostgreSQL's default
// search_path fallback to public, leaving the two as independent nodes; the
// table could land first and the apply failed with `type "..." does not exist`.
func TestApply_UnqualifiedDomainInPublicFromOtherSchema(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	_, err := conn.Exec(ctx, "DROP SCHEMA IF EXISTS myschema CASCADE")
	require.NoError(t, err)
	testutil.SetupDB(t, ctx, conn, "")
	_, err = conn.Exec(ctx, "CREATE SCHEMA myschema")
	require.NoError(t, err)
	t.Cleanup(func() {
		conn.Exec(ctx, "DROP SCHEMA IF EXISTS myschema CASCADE")
	})

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE DOMAIN public.short_name AS character varying(50);
CREATE TABLE myschema.department (
    id serial NOT NULL,
    name short_name NOT NULL,
    CONSTRAINT department_pkey PRIMARY KEY (id)
);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public", "myschema"},
	})

	_, err = client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.NoError(t, err)
}

func TestApply_WithTx(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	tmpDir := t.TempDir()
	desiredFile := filepath.Join(tmpDir, "desired.sql")
	preSQLFile := filepath.Join(tmpDir, "pre.sql")

	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))
	require.NoError(t, os.WriteFile(preSQLFile, []byte(`CREATE TABLE public.pre_hook (
    id integer NOT NULL
);
SELECT * FROM public.missing_table;`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:      []string{desiredFile},
		PreSQLFile: preSQLFile,
		WithTx:     true,
	}, &buf)
	require.Error(t, err)

	out := buf.String()
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction rolled back")
	assert.NotContains(t, out, "-- Transaction committed")

	got, dumpErr := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, dumpErr)
	assert.NotContains(t, got.String(), "CREATE TABLE public.pre_hook")
	assert.NotContains(t, got.String(), "CREATE TABLE public.users")
}

func TestApply_WithTx_Success(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	tmpDir := t.TempDir()
	desiredFile := filepath.Join(tmpDir, "desired.sql")
	preSQLFile := filepath.Join(tmpDir, "pre.sql")

	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))
	require.NoError(t, os.WriteFile(preSQLFile, []byte(`SELECT 1;`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:      []string{desiredFile},
		PreSQLFile: preSQLFile,
		WithTx:     true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction rolled back")

	got, dumpErr := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, dumpErr)
	assert.Contains(t, got.String(), "CREATE TABLE public.users")
}

// --timing times BEGIN and COMMIT, which the fixtures cannot reach because
// they never open a transaction.
func TestApply_Timing_WithTx(t *testing.T) {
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

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
		Timing: true,
	}, &buf)
	require.NoError(t, err)

	assert.Equal(t, `-- Transaction started
-- Time: <elapsed>
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- Time: <elapsed>
-- Transaction committed
-- Time: <elapsed>`, strings.TrimSpace(normalizeTimings(buf.String())))
}

// A statement that fails is left without a time, so the output names where the
// apply stopped.
func TestApply_Timing_StatementFailure(t *testing.T) {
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

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		PreSQL: "SELECT * FROM public.missing_table;",
		Timing: true,
	}, &buf)
	require.Error(t, err)

	assert.Equal(t, "SELECT * FROM public.missing_table;", strings.TrimSpace(buf.String()))
}

// COMMIT can fail on its own, with every statement before it timed. A deferred
// foreign key is checked at commit time, so the INSERT succeeds and the commit
// does not.
func TestApply_Timing_CommitFailure(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	schemaSQL := `CREATE TABLE public.parent (
    id integer NOT NULL,
    CONSTRAINT parent_pkey PRIMARY KEY (id)
);

CREATE TABLE public.child (
    id integer NOT NULL,
    parent_id integer,
    CONSTRAINT child_pkey PRIMARY KEY (id),
    CONSTRAINT child_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES public.parent(id) DEFERRABLE INITIALLY DEFERRED
);`
	testutil.SetupDB(t, ctx, conn, schemaSQL)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(schemaSQL+`

-- pista:execute
INSERT INTO public.child (id, parent_id) VALUES (1, 999);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
		Timing: true,
	}, &buf)
	require.ErrorContains(t, err, "failed to commit transaction")

	assert.Equal(t, `-- Transaction started
-- Time: <elapsed>
-- pista:execute
INSERT INTO public.child (id, parent_id) VALUES (1, 999);
-- Time: <elapsed>
-- Transaction rolled back`, strings.TrimSpace(normalizeTimings(buf.String())))
}

func TestApply_WithTx_NoChanges_OmitsTransactionComments(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	initSQL := `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`
	testutil.SetupDB(t, ctx, conn, initSQL)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(initSQL), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}, WithTx: true}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.NotContains(t, out, "-- Transaction started")
	assert.NotContains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction rolled back")
}

func TestApply_NoWithTx_OmitsTransactionComments(t *testing.T) {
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

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.NotContains(t, out, "-- Transaction started")
	assert.NotContains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction rolled back")
}

func TestApply_ExecuteWithCheck_Executes(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute SELECT NOT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.proname = 'test_func')
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	// Function should be executed (check returns true; function doesn't exist yet)
	assert.Contains(t, buf.String(), "CREATE OR REPLACE FUNCTION")

	// Verify function exists
	var exists bool
	err = conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.proname = 'test_func')").Scan(&exists)
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestApply_ExecuteWithCheck_Skipped(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute SELECT NOT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.proname = 'test_func')
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	// Function should be SKIPPED (check returns false; function already exists)
	assert.NotContains(t, buf.String(), "CREATE OR REPLACE FUNCTION")
}

func TestApply_ExecuteWithoutCheck(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	// No check SQL -> always execute
	assert.Contains(t, buf.String(), "CREATE OR REPLACE FUNCTION")
}

func TestApply_ExecuteWithTx(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute SELECT true
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
	}, &buf)
	require.NoError(t, err)
	assert.Contains(t, buf.String(), "CREATE OR REPLACE FUNCTION")

	// Verify function was created
	var exists bool
	err = conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.proname = 'test_func')").Scan(&exists)
	require.NoError(t, err)
	assert.True(t, exists)
}

func TestApply_ExecuteOnly_NoSchemaChange(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	// Execute-only (no schema diff) should still run
	assert.Contains(t, buf.String(), "CREATE OR REPLACE FUNCTION")
}

func TestApply_ExecuteSchemalessFunction(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	// Schemaless function; should resolve to public via search_path
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute
CREATE OR REPLACE FUNCTION get_count() RETURNS bigint AS $$
  SELECT count(*) FROM users;
$$ LANGUAGE sql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	assert.Contains(t, buf.String(), "CREATE OR REPLACE FUNCTION")

	// Verify function was created in public schema
	var schema string
	err = conn.QueryRow(ctx, "SELECT n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.proname = 'get_count'").Scan(&schema)
	require.NoError(t, err)
	assert.Equal(t, "public", schema)
}

func TestApply_ExecuteCheckSQLError(t *testing.T) {
	// User-supplied check SQL that itself errors (e.g., references a missing
	// table) must surface as a "failed to evaluate check SQL" error.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute SELECT EXISTS (SELECT 1 FROM public.does_not_exist)
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to evaluate check SQL")
}

func TestApply_ExecuteCheckSQLNotBoolean(t *testing.T) {
	// A check that returns something other than a boolean fails with the
	// message plan gives. NULL fails too, since apply has no later run to
	// leave the decision to.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	tests := []struct {
		check string
		want  string
	}{
		{check: "SELECT count(*) FROM pg_proc WHERE proname = 'test_func'", want: "check SQL must return a boolean, got 0"},
		{check: "SELECT 'true'::text", want: `check SQL must return a boolean, got "true"`},
		{check: "SELECT NULL::boolean", want: "check SQL returned NULL"},
	}
	for _, tt := range tests {
		t.Run(tt.check, func(t *testing.T) {
			testutil.SetupDB(t, ctx, conn, "")

			desiredFile := filepath.Join(t.TempDir(), "desired.sql")
			require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:execute `+tt.check+`
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
`), 0o644))

			client := NewClient(&Options{
				ConnString: conn.Config().ConnString(),
				Schemas:    []string{"public"},
			})

			_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "failed to evaluate check SQL: "+tt.check+": "+tt.want)
		})
	}
}

func TestApply_ExecuteFirstCheckSQLError(t *testing.T) {
	// An execute-first check runs before the managed DDL, on its own call
	// site, so its error path needs its own test.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:execute-first SELECT EXISTS (SELECT 1 FROM public.does_not_exist)
CREATE OR REPLACE FUNCTION public.test_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to evaluate check SQL")

	// The managed DDL must not have run: execute-first failed before it.
	var n int
	require.NoError(t, conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_class WHERE relname = 'users'").Scan(&n))
	assert.Equal(t, 0, n)
}

func TestApply_ExecuteFirstCheckSQLFalseSkips(t *testing.T) {
	// A false execute-first check skips the statement while the managed DDL
	// still runs.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:execute-first SELECT false
CREATE OR REPLACE FUNCTION public.skipped_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)
	assert.NotContains(t, buf.String(), "skipped_func")
	assert.Contains(t, buf.String(), "CREATE TABLE public.users")

	var n int
	require.NoError(t, conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_proc WHERE proname = 'skipped_func'").Scan(&n))
	assert.Equal(t, 0, n)
}

func TestApply_ExecuteFirstRunsBeforeManagedDDL(t *testing.T) {
	// Ordering is observable through the writer: the execute-first statement
	// is emitted before the managed DDL, the plain execute after it.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`-- pista:execute
GRANT SELECT ON public.users TO PUBLIC;
-- pista:execute-first
CREATE OR REPLACE FUNCTION public.before_func() RETURNS void AS $$ BEGIN END; $$ LANGUAGE plpgsql;
CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, &buf)
	require.NoError(t, err)

	// strings.Index returns -1 for an absent substring, which would satisfy
	// Less and hide the very regression this guards. Assert presence first.
	out := buf.String()
	require.Contains(t, out, "before_func")
	require.Contains(t, out, "CREATE TABLE public.users")
	require.Contains(t, out, "GRANT")
	assert.Less(t, strings.Index(out, "before_func"), strings.Index(out, "CREATE TABLE public.users"))
	assert.Less(t, strings.Index(out, "CREATE TABLE public.users"), strings.Index(out, "GRANT"))
}

func TestApply_ExecuteSQLError(t *testing.T) {
	// User-supplied execute SQL that fails at execution time must surface as
	// a "failed to execute SQL" error.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:execute
INSERT INTO public.does_not_exist VALUES (1);
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to execute SQL")
}

func TestApply_ExecError(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	// Desired has a column with a type that references a nonexistent type -> exec error on ALTER TABLE
	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    data nonexistent_type,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.ErrorContains(t, err, "failed to execute SQL")
	// The server's error is read by SQLSTATE rather than by message, which
	// lc_messages translates.
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, "42704", pgErr.Code, "undefined_object")
}

func TestApply_EmptySchemas(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte("CREATE TABLE t (id int);"), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "at least one schema must be specified")
}

func TestApply_InvalidConnString(t *testing.T) {
	ctx := context.Background()
	client := NewClient(&Options{
		ConnString: "invalid://connection",
		Schemas:    []string{"public"},
	})

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte("CREATE TABLE t (id int);"), 0o644))

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}}, io.Discard)
	require.Error(t, err)
}

func TestApply_InvalidDesiredFile(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{"/nonexistent/file.sql"}}, io.Discard)
	require.Error(t, err)
}

func TestApply_InvalidPreSQLFile(t *testing.T) {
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

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:      []string{desiredFile},
		PreSQLFile: "/nonexistent/pre.sql",
	}, io.Discard)
	require.Error(t, err)
}

func TestApply_ConcurrentlyDirective_WithTx_NoIndexChanges_OK(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	// Schema already has the index; no changes will be generated
	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_users_id ON public.users USING btree (id);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_id ON public.users USING btree (id);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	// Should succeed: no index DDL is generated, so --with-tx is safe
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
	}, io.Discard)
	require.NoError(t, err)
}

func TestApply_ConcurrentlyDirective_WithTx_Error(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_id ON public.users USING btree (id);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
	}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CONCURRENTLY")
}

func TestApply_ConcurrentlyPreSQL_ExecError(t *testing.T) {
	// concurrently-pre-SQL that fails at execution must surface as a
	// "failed to execute concurrently-pre-SQL" error.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:              []string{desiredFile},
		ConcurrentlyPreSQL: "SELECT * FROM public.does_not_exist;",
	}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to execute concurrently-pre-SQL")
}

func TestApply_InvalidConcurrentlyPreSQLFile(t *testing.T) {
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

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:                  []string{desiredFile},
		ConcurrentlyPreSQLFile: "/nonexistent/file.sql",
	}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to read concurrently-pre-SQL file")
}

func TestApply_InlineConcurrently_WithTx_Error(t *testing.T) {
	// Inline CREATE INDEX CONCURRENTLY (without -- pista:concurrently directive)
	// must still set HasConcurrentlyIndex so --with-tx is rejected.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE INDEX CONCURRENTLY idx_users_id ON public.users USING btree (id);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
	}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CONCURRENTLY")
}

func TestApply_DisableIndexConcurrently_WithTx_OK(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_id ON public.users USING btree (id);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	// CONCURRENTLY is suppressed, so --with-tx is safe even though the directive is present.
	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:                    []string{desiredFile},
		DisableIndexConcurrently: true,
		WithTx:                   true,
	}, &buf)
	require.NoError(t, err)
	got := buf.String()
	assert.Contains(t, got, "CREATE INDEX idx_users_id ON public.users USING btree (id);")
	assert.NotContains(t, got, "CONCURRENTLY")
}

func TestApply_TryTx_Concurrently_SkipsTransaction(t *testing.T) {
	// --try-tx runs without a transaction instead of failing when the plan
	// contains CONCURRENTLY index DDL.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files: []string{desiredFile},
		TryTx: true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, out, "-- Transaction skipped")
	assert.NotContains(t, out, "-- Transaction started")
	assert.NotContains(t, out, "-- Transaction committed")

	got, dumpErr := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, dumpErr)
	assert.Contains(t, got.String(), "CREATE INDEX idx_users_name")
}

func TestApply_TryTx_NoConcurrently_UsesTransaction(t *testing.T) {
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

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files: []string{desiredFile},
		TryTx: true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction skipped")

	got, dumpErr := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, dumpErr)
	assert.Contains(t, got.String(), "CREATE TABLE public.users")
}

func TestApply_TryTx_NoConcurrently_RollsBackOnError(t *testing.T) {
	// The transaction --try-tx opens is a real one: a failure rolls the
	// schema changes back.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	tmpDir := t.TempDir()
	desiredFile := filepath.Join(tmpDir, "desired.sql")
	preSQLFile := filepath.Join(tmpDir, "pre.sql")

	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`), 0o644))
	require.NoError(t, os.WriteFile(preSQLFile, []byte(`CREATE TABLE public.pre_hook (
    id integer NOT NULL
);
SELECT * FROM public.missing_table;`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:      []string{desiredFile},
		PreSQLFile: preSQLFile,
		TryTx:      true,
	}, &buf)
	require.Error(t, err)

	out := buf.String()
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction rolled back")

	got, dumpErr := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, dumpErr)
	assert.NotContains(t, got.String(), "CREATE TABLE public.pre_hook")
	assert.NotContains(t, got.String(), "CREATE TABLE public.users")
}

func TestApply_TryTx_NoChanges_OmitsTransactionComments(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	initSQL := `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_users_name ON public.users USING btree (name);`
	testutil.SetupDB(t, ctx, conn, initSQL)

	// The directive is present but the index already matches, so no index DDL
	// is generated and no transaction is opened either way.
	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{Files: []string{desiredFile}, TryTx: true}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.NotContains(t, out, "-- Transaction started")
	assert.NotContains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction rolled back")
	assert.NotContains(t, out, "-- Transaction skipped")
}

func TestApply_TryTx_DirectiveIndexUnchanged_UsesTransaction(t *testing.T) {
	// The decision follows the generated diff, not the presence of the
	// directive: an opted-in index that is not being changed leaves the diff
	// free of CONCURRENTLY DDL, so the other changes run in a transaction.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_users_name ON public.users USING btree (name);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    age integer,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files: []string{desiredFile},
		TryTx: true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "ADD COLUMN age")
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction skipped")
}

func TestApply_TryTx_ConcurrentlyPreSQL_RunsOutsideTransaction(t *testing.T) {
	// concurrently-pre-SQL keeps running outside a transaction under --try-tx.
	// The apply succeeding is the proof: CONCURRENTLY index DDL would fail if
	// a transaction had been opened.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:              []string{desiredFile},
		ConcurrentlyPreSQL: "SET lock_timeout = '5s';",
		TryTx:              true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "SET lock_timeout = '5s';")
	assert.Contains(t, out, "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, out, "-- Transaction skipped")
	assert.NotContains(t, out, "-- Transaction started")
}

func TestApply_TryTx_MatviewIndex_SkipsTransaction(t *testing.T) {
	// A materialized view index carries CONCURRENTLY through the view diff, so
	// --try-tx skips the transaction for it too.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE MATERIALIZED VIEW public.mv AS SELECT 1 AS n;
-- pista:concurrently
CREATE INDEX idx_mv_n ON public.mv USING btree (n);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files: []string{desiredFile},
		TryTx: true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, out, "-- Transaction skipped")
	assert.NotContains(t, out, "-- Transaction started")
}

func TestApply_TryTx_ForceIndexConcurrently_SkipsTransaction(t *testing.T) {
	// --force-index-concurrently is allowed with --try-tx: the forced
	// CONCURRENTLY index DDL simply means no transaction is opened.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:                  []string{desiredFile},
		ForceIndexConcurrently: true,
		TryTx:                  true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, out, "-- Transaction skipped")
	assert.NotContains(t, out, "-- Transaction started")
}

func TestApply_TryTx_DisableIndexConcurrently_UsesTransaction(t *testing.T) {
	// CONCURRENTLY is suppressed, so --try-tx opens a transaction even though
	// the directive is present.
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    name text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
-- pista:concurrently
CREATE INDEX idx_users_name ON public.users USING btree (name);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var buf bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		Files:                    []string{desiredFile},
		DisableIndexConcurrently: true,
		TryTx:                    true,
	}, &buf)
	require.NoError(t, err)

	out := buf.String()
	assert.Contains(t, out, "-- Transaction started")
	assert.Contains(t, out, "-- Transaction committed")
	assert.NotContains(t, out, "-- Transaction skipped")
	assert.NotContains(t, out, "CONCURRENTLY")
}

func TestApplyOptions_TryTx_XorEnforcement(t *testing.T) {
	t.Run("try_tx_and_with_tx", func(t *testing.T) {
		var opts ApplyOptions
		parser, err := kong.New(&opts)
		require.NoError(t, err)
		_, err = parser.Parse([]string{"--with-tx", "--try-tx", "schema.sql"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "--try-tx")
	})

	t.Run("try_tx_and_force_index_concurrently", func(t *testing.T) {
		var opts ApplyOptions
		parser, err := kong.New(&opts)
		require.NoError(t, err)
		_, err = parser.Parse([]string{"--force-index-concurrently", "--try-tx", "schema.sql"})
		require.NoError(t, err)
		assert.True(t, opts.TryTx)
		assert.True(t, opts.ForceIndexConcurrently)
	})
}

func TestApply_ConcurrentlyDirective_MatviewIndex_WithTx_Error(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, "")

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE MATERIALIZED VIEW public.mv AS SELECT 1 AS n;
-- pista:concurrently
CREATE INDEX idx_mv_n ON public.mv USING btree (n);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	_, err := client.Apply(ctx, &ApplyOptions{
		Files:  []string{desiredFile},
		WithTx: true,
	}, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "CONCURRENTLY")
}

func TestApply_NotNullViaCheck_Transaction(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    -- pista:not-null-via-check
    name text NOT NULL
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	t.Run("--with-tx is refused", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)
		_, err := client.Apply(ctx, &ApplyOptions{
			Files:  []string{desiredFile},
			WithTx: true,
		}, io.Discard)
		require.EqualError(t, err, "--with-tx cannot be used with NOT NULL added through a CHECK constraint")
	})

	t.Run("--try-tx runs without a transaction", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)
		var buf bytes.Buffer
		_, err := client.Apply(ctx, &ApplyOptions{
			Files: []string{desiredFile},
			TryTx: true,
		}, &buf)
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "VALIDATE CONSTRAINT users_name_not_null_check")
		assert.Contains(t, buf.String(), "-- Transaction skipped: plan contains NOT NULL added through a CHECK constraint")
		assert.NotContains(t, buf.String(), "-- Transaction started")
	})

	t.Run("--with-tx is accepted when the column is already NOT NULL", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text NOT NULL);`)
		_, err := client.Apply(ctx, &ApplyOptions{
			Files:  []string{desiredFile},
			WithTx: true,
		}, io.Discard)
		require.NoError(t, err)
	})
}

func TestApply_NotNullViaNotValid_Transaction(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)
	if testutil.ServerMajorVersion(t, ctx, conn) < 18 {
		t.Skip("requires PostgreSQL 18 or later")
	}

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`CREATE TABLE public.users (
    id integer NOT NULL,
    -- pista:not-null-via-not-valid
    name text NOT NULL
);`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	t.Run("--with-tx is refused", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)
		_, err := client.Apply(ctx, &ApplyOptions{
			Files:  []string{desiredFile},
			WithTx: true,
		}, io.Discard)
		require.EqualError(t, err, "--with-tx cannot be used with NOT NULL added through a NOT VALID constraint")
	})

	t.Run("--try-tx runs without a transaction", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);`)
		var buf bytes.Buffer
		_, err := client.Apply(ctx, &ApplyOptions{
			Files: []string{desiredFile},
			TryTx: true,
		}, &buf)
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "VALIDATE CONSTRAINT users_name_not_null")
		assert.Contains(t, buf.String(), "-- Transaction skipped: plan contains NOT NULL added through a NOT VALID constraint")
		assert.NotContains(t, buf.String(), "-- Transaction started")
	})

	// Only the ADD holds ACCESS EXCLUSIVE; VALIDATE alone blocks neither
	// reads nor writes, so a transaction costs nothing.
	t.Run("--with-tx is accepted when only VALIDATE is left", func(t *testing.T) {
		testutil.SetupDB(t, ctx, conn, `CREATE TABLE public.users (id integer NOT NULL, name text);
ALTER TABLE public.users ADD CONSTRAINT users_name_not_null NOT NULL name NOT VALID;`)
		var buf bytes.Buffer
		_, err := client.Apply(ctx, &ApplyOptions{
			Files:  []string{desiredFile},
			WithTx: true,
		}, &buf)
		require.NoError(t, err)
		assert.Contains(t, buf.String(), "VALIDATE CONSTRAINT users_name_not_null")
	})
}

func TestApplyOptions_NotNullViaNotValid_Xor(t *testing.T) {
	for _, args := range [][]string{
		{"--not-null-via-not-valid", "--with-tx", "schema.sql"},
		{"--not-null-via-not-valid", "--not-null-via-check", "schema.sql"},
	} {
		parser, err := kong.New(&ApplyOptions{})
		require.NoError(t, err)
		_, err = parser.Parse(args)
		require.Error(t, err, args)
		assert.Contains(t, err.Error(), "--not-null-via-not-valid", args)
	}

	for _, opts := range []any{&PlanOptions{}, &DiffOptions{}} {
		parser, err := kong.New(opts)
		require.NoError(t, err)
		_, err = parser.Parse([]string{"--not-null-via-not-valid", "--not-null-via-check", "a.sql", "b.sql"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "--not-null-via-not-valid")
	}

	parser, err := kong.New(&ApplyOptions{})
	require.NoError(t, err)
	_, err = parser.Parse([]string{"--not-null-via-not-valid", "--try-tx", "schema.sql"})
	require.NoError(t, err)
}

func TestApplyOptions_NotNullViaCheck_XorWithTx(t *testing.T) {
	var opts ApplyOptions
	parser, err := kong.New(&opts)
	require.NoError(t, err)
	_, err = parser.Parse([]string{"--not-null-via-check", "--with-tx", "schema.sql"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--not-null-via-check")

	// Both run outside a transaction, so nothing keeps them apart.
	for _, args := range [][]string{
		{"--not-null-via-check", "--force-index-concurrently", "schema.sql"},
		{"--not-null-via-check", "--try-tx", "schema.sql"},
	} {
		parser, err := kong.New(&ApplyOptions{})
		require.NoError(t, err)
		_, err = parser.Parse(args)
		require.NoError(t, err, args)
	}
}

func TestApplyOptions_ForceIndexConcurrently_XorEnforcement(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"force_and_disable", []string{"--force-index-concurrently", "--disable-index-concurrently", "schema.sql"}},
		{"force_and_with_tx", []string{"--force-index-concurrently", "--with-tx", "schema.sql"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var opts ApplyOptions
			parser, err := kong.New(&opts)
			require.NoError(t, err)
			_, err = parser.Parse(tc.args)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "--force-index-concurrently")
		})
	}
}

func TestPlanOptions_ForceIndexConcurrently_XorEnforcement(t *testing.T) {
	var opts PlanOptions
	parser, err := kong.New(&opts)
	require.NoError(t, err)
	_, err = parser.Parse([]string{"--force-index-concurrently", "--disable-index-concurrently", "schema.sql"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--force-index-concurrently")
}

// The dependent check runs in diffAll, which apply shares with plan, so apply
// stops before it runs any DDL rather than failing partway through.
func TestApply_ViewDropBlockedByDependent(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
CREATE TABLE public.employees (id integer NOT NULL, name text, dept text, salary integer);
CREATE VIEW public.staff AS SELECT id, name, dept, salary FROM public.employees;
CREATE VIEW public.eng_staff AS SELECT id, name FROM public.staff WHERE dept = 'eng';
`)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(`
CREATE TABLE public.employees (id integer NOT NULL, name text, dept text, salary integer);
CREATE VIEW public.staff AS SELECT id, name, dept FROM public.employees;
CREATE VIEW public.eng_staff AS SELECT id, name FROM public.staff WHERE dept = 'eng';
`), 0o644))

	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})

	var out bytes.Buffer
	_, err := client.Apply(ctx, &ApplyOptions{
		AllowDrop: []string{"all"},
		Files:     []string{desiredFile},
	}, &out)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot drop public.staff: view public.eng_staff depends on it")

	// Nothing ran: the view still has the column the desired schema drops.
	var def string
	require.NoError(t, conn.QueryRow(ctx, "SELECT pg_get_viewdef('public.staff'::regclass)").Scan(&def))
	assert.Contains(t, def, "salary")
}
