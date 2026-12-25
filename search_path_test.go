package pistachio

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/model"
	"github.com/winebarrel/pistachio/test/testutil"
)

// searchPathDesiredSchema declares one object per catalog function that drops
// the schema from anything the session reaches unqualified: pg_get_viewdef for
// the view, format_type for the enum column, pg_get_expr for the default, and
// pg_get_constraintdef for the CHECK that calls a function.
const searchPathDesiredSchema = `
CREATE TYPE myschema.mood AS ENUM ('ok', 'ng');
CREATE SEQUENCE myschema.counter;
CREATE TABLE myschema.users (
    id integer NOT NULL,
    m myschema.mood,
    n integer DEFAULT nextval('myschema.counter'::regclass),
    name text,
    CONSTRAINT users_pkey PRIMARY KEY (id),
    CONSTRAINT users_name_check CHECK (myschema.non_empty(name))
);
CREATE VIEW myschema.active_users AS SELECT id FROM myschema.users;
`

// The function the CHECK calls. pistachio does not manage functions, so it
// stays out of the desired schema.
const searchPathInitSchema = `
CREATE FUNCTION myschema.non_empty(v text) RETURNS boolean AS $$ SELECT v <> '' $$ LANGUAGE sql IMMUTABLE;
` + searchPathDesiredSchema

// PGOPTIONS reaches the backend the way "ALTER ROLE ... SET search_path" does,
// so it stands in for one without altering a role the whole test run shares.
const searchPathServerSide = "-c search_path=myschema"

// A dump taken under a server-side search_path used to come out unqualified,
// and reloading it put the objects wherever the next session resolved the bare
// names.
func TestDump_ServerSideSearchPath(t *testing.T) {
	ctx := context.Background()
	connString := setupSchemaDB(t, ctx, "myschema", searchPathInitSchema)

	t.Setenv("PGOPTIONS", searchPathServerSide)

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)

	output := got.String()
	t.Log(output)

	assert.Contains(t, output, "FROM myschema.users")
	assert.Contains(t, output, "m myschema.mood")
	assert.Contains(t, output, "nextval('myschema.counter'::regclass)")
	assert.Contains(t, output, "CHECK (myschema.non_empty(name))")
}

// The other half: a desired schema names its own objects, so a catalog reading
// them unqualified diffs against it on every plan. The DEFAULT and the CHECK
// are the two that show it, since neither equalDefault nor normalizeCheckExpr
// touches a schema qualification.
func TestPlan_ServerSideSearchPath(t *testing.T) {
	ctx := context.Background()
	connString := setupSchemaDB(t, ctx, "myschema", searchPathInitSchema)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(searchPathDesiredSchema), 0o600))

	t.Setenv("PGOPTIONS", searchPathServerSide)

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
	})

	got, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)

	assert.Empty(t, got.SQL)
}

// The same dump with the path asked for rather than inherited, which is what
// --search-path is for. Only what the catalog spells out loses the schema; the
// object declarations keep it.
func TestDump_SearchPathOption(t *testing.T) {
	ctx := context.Background()
	connString := setupSchemaDB(t, ctx, "myschema", searchPathInitSchema)

	searchPath := "myschema"
	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"myschema"},
		SearchPath: &searchPath,
	})

	got, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)

	output := got.String()
	t.Log(output)

	assert.Contains(t, output, "FROM users")
	assert.Contains(t, output, "m mood")
	assert.Contains(t, output, "nextval('counter'::regclass)")
	assert.Contains(t, output, "CHECK (non_empty(name))")
	assert.Contains(t, output, "CREATE TABLE myschema.users")
}

// An empty --search-path reaches nothing, so the catalog qualifies everything,
// including what sits in public and comes out bare under any other path. That
// is the one value whose dump reloads the same way wherever it runs.
func TestDump_SearchPathEmpty(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx) //nolint:errcheck

	testutil.SetupDB(t, ctx, conn, `
CREATE TYPE public.mood AS ENUM ('ok', 'ng');
CREATE TABLE public.users (
    id integer NOT NULL,
    m public.mood,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE VIEW public.active_users AS SELECT id FROM public.users;`)

	searchPath := ""
	client := NewClient(&Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
		SearchPath: &searchPath,
	})

	got, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)

	output := got.String()
	t.Log(output)

	assert.Contains(t, output, "m public.mood")
	assert.Contains(t, output, "FROM public.users")
}

// A schema named after the connecting role is reached through the "$user"
// entry of PostgreSQL's own path, so the catalog reports its objects bare and
// the dump is only reloadable by a role of that name. That is why the default
// is public alone: the first half checks the dump keeps the schema, and the
// second half asks for PostgreSQL's own value to show what the entry does.
func TestDump_SchemaNamedAfterRole(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx) //nolint:errcheck

	var role string
	require.NoError(t, conn.QueryRow(ctx, "SELECT current_user").Scan(&role))

	connString := setupSchemaDB(t, ctx, model.Ident(role), `
CREATE TABLE `+model.Ident(role)+`.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);
CREATE VIEW `+model.Ident(role)+`.active_users AS SELECT id FROM `+model.Ident(role)+`.users;`)

	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{role},
	})

	got, err := client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)
	assert.Contains(t, got.String(), "FROM "+model.Ident(role)+".users")

	searchPath := `"$user", public`
	client = NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{role},
		SearchPath: &searchPath,
	})

	got, err = client.Dump(ctx, &DumpOptions{})
	require.NoError(t, err)
	assert.Contains(t, got.String(), "FROM users")
}

// The catalog writes the base type without its schema when the schema is on
// the search path. The plan must still match it to the file, which names the
// schema, when the schema name needs quoting.
func TestPlan_SearchPathDomainBaseTypeQuotedSchema(t *testing.T) {
	ctx := context.Background()
	desired := `
CREATE TYPE "App".mood AS ENUM ('ok', 'ng');
CREATE DOMAIN "App".good_mood AS "App".mood;
`
	connString := setupSchemaDB(t, ctx, `"App"`, desired)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(desired), 0o600))

	searchPath := `"App"`
	client := NewClient(&Options{
		ConnString: connString,
		Schemas:    []string{"App"},
		SearchPath: &searchPath,
	})

	got, err := client.Plan(ctx, &PlanOptions{Files: []string{desiredFile}})
	require.NoError(t, err)

	assert.Empty(t, got.SQL)
}

// The same for a routine whose argument and return types sit in its own
// schema. The two spellings used to key as two routines, so the plan created
// one and dropped the other on every run. The comment names the argument type
// with the schema too, and must still attach to the routine.
func TestPlan_SearchPathRoutineArgTypeQuotedSchema(t *testing.T) {
	ctx := context.Background()
	desired := `
CREATE TYPE "App".mood AS ENUM ('ok', 'ng');
CREATE FUNCTION "App".f(x "App".mood) RETURNS "App".mood
    LANGUAGE sql AS $$ SELECT x $$;
COMMENT ON FUNCTION "App".f("App".mood) IS 'f';
`
	connString := setupSchemaDB(t, ctx, `"App"`, desired)

	desiredFile := filepath.Join(t.TempDir(), "desired.sql")
	require.NoError(t, os.WriteFile(desiredFile, []byte(desired), 0o600))

	searchPath := `"App"`
	client := NewClient(&Options{
		ConnString:    connString,
		Schemas:       []string{"App"},
		SearchPath:    &searchPath,
		ManageRoutine: true,
	})

	got, err := client.Plan(ctx, &PlanOptions{
		AllowDrop: []string{"all"},
		Files:     []string{desiredFile},
	})
	require.NoError(t, err)

	assert.Empty(t, got.SQL)
}

// The catalog qualifies the enum in a default unless the enum's schema is on
// the search_path. Both spellings have to be found for the enum to be dropped.
func TestApply_DropEnumDefaultOtherSchema(t *testing.T) {
	for _, searchPath := range []string{"public", "", "myschema"} {
		t.Run("search_path="+searchPath, func(t *testing.T) {
			ctx := context.Background()
			connString := setupSchemaDB(t, ctx, "myschema", `
CREATE TYPE myschema."Mood" AS ENUM ('ok', 'ng');
CREATE TABLE myschema.users (m myschema."Mood" DEFAULT 'ok' NOT NULL);
`)
			file := filepath.Join(t.TempDir(), "desired.sql")
			require.NoError(t, os.WriteFile(file, []byte(`CREATE TABLE myschema.users (m text DEFAULT 'ok' NOT NULL);`), 0o644))

			client := NewClient(&Options{
				ConnString: connString,
				Schemas:    []string{"myschema"},
				SearchPath: &searchPath,
			})
			dropPolicy := DropPolicy{AllowDrop: []string{"enum"}}

			_, err := client.Apply(ctx, &ApplyOptions{Files: []string{file}, DropPolicy: dropPolicy}, io.Discard)
			require.NoError(t, err)

			plan, err := client.Plan(ctx, &PlanOptions{Files: []string{file}, DropPolicy: dropPolicy})
			require.NoError(t, err)
			assert.Empty(t, plan.SQL)
		})
	}
}
