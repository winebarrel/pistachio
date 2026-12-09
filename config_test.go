package pistachio_test

import (
	"os"
	"os/user"
	"path/filepath"
	"testing"
	"time"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio"
)

// testCLI mirrors the global options plus the meta flags (--config, --version,
// --pager) so the YAML configuration loader can be exercised without a running
// database. --help is added by kong automatically.
type testCLI struct {
	pistachio.Options
	Config  kong.ConfigFlag `name:"config" short:"C" env:"PISTA_CONFIG"`
	Version kong.VersionFlag
	Pager   *bool `name:"pager" negatable:""`
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "pista.yml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func parseWithConfig(t *testing.T, args ...string) (*testCLI, error) {
	t.Helper()
	var cli testCLI
	parser, err := kong.New(&cli,
		kong.Name("pista"),
		kong.Vars{"version": "test"},
		kong.Configuration(pistachio.YAMLConfig),
		kong.Exit(func(int) {}),
	)
	require.NoError(t, err)
	_, err = parser.Parse(args)
	return &cli, err
}

func TestYAMLConfig_LoadsOptions(t *testing.T) {
	path := writeConfig(t, `
conn-string: postgres://user@db/app
dbname: app
schemas:
  - public
  - billing
schema-map:
  old: new
`)

	cli, err := parseWithConfig(t, "--config", path)
	require.NoError(t, err)

	assert.Equal(t, "postgres://user@db/app", cli.ConnString)
	assert.Equal(t, "app", cli.DBName)
	assert.Equal(t, []string{"public", "billing"}, cli.Schemas)
	assert.Equal(t, map[string]string{"old": "new"}, cli.SchemaMap)
}

// A schema name is trimmed whichever way it arrives: a comma list with spaces
// on the command line, or a config file entry with spaces around it.
func TestOptions_SchemasTrimmed(t *testing.T) {
	t.Run("flag", func(t *testing.T) {
		cli, err := parseWithConfig(t, "-n", "public, billing")
		require.NoError(t, err)
		assert.Equal(t, []string{"public", "billing"}, cli.Schemas)
	})

	t.Run("environment variable", func(t *testing.T) {
		t.Setenv("PISTA_SCHEMAS", "public, billing")
		cli, err := parseWithConfig(t)
		require.NoError(t, err)
		assert.Equal(t, []string{"public", "billing"}, cli.Schemas)
	})

	t.Run("config", func(t *testing.T) {
		path := writeConfig(t, "schemas:\n  - ' public'\n  - 'billing '\n")
		cli, err := parseWithConfig(t, "--config", path)
		require.NoError(t, err)
		assert.Equal(t, []string{"public", "billing"}, cli.Schemas)
	})

	t.Run("schema map", func(t *testing.T) {
		cli, err := parseWithConfig(t, "-m", "old=new; other= third")
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"old": "new", "other": "third"}, cli.SchemaMap)
	})

	t.Run("schema map sources that collide after trimming", func(t *testing.T) {
		_, err := parseWithConfig(t, "-m", "x=a; x =b")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `duplicate schema-map source "x"`)
	})

	t.Run("schema map with an empty destination", func(t *testing.T) {
		_, err := parseWithConfig(t, "-m", "x= ")
		require.Error(t, err)
		assert.Contains(t, err.Error(), `schema-map destination for "x" is empty`)
	})
}

// The --search-path default lives in a struct tag, while connect falls back to
// DefaultSearchPath for a library caller that builds Options directly. The two
// have to name the same path, or the CLI and the library would open different
// connections.
func TestOptions_SearchPathDefault(t *testing.T) {
	cli, err := parseWithConfig(t)
	require.NoError(t, err)

	require.NotNil(t, cli.SearchPath)
	assert.Equal(t, pistachio.DefaultSearchPath, *cli.SearchPath)
	assert.Equal(t, "public", *cli.SearchPath)
}

func TestOptions_SearchPathFromConfig(t *testing.T) {
	path := writeConfig(t, "search-path: myschema, public\n")

	cli, err := parseWithConfig(t, "--config", path)
	require.NoError(t, err)

	require.NotNil(t, cli.SearchPath)
	assert.Equal(t, "myschema, public", *cli.SearchPath)
}

// An empty --search-path is a path of its own, one that reaches nothing, so it
// has to arrive as a set-but-empty value rather than as a missing one.
func TestOptions_SearchPathEmpty(t *testing.T) {
	cli, err := parseWithConfig(t, "--search-path=")
	require.NoError(t, err)

	require.NotNil(t, cli.SearchPath)
	assert.Empty(t, *cli.SearchPath)
}

func TestYAMLConfig_CLIFlagWins(t *testing.T) {
	path := writeConfig(t, "conn-string: postgres://config@db/app\n")

	cli, err := parseWithConfig(t, "--config", path, "--conn-string", "postgres://cli@db/app")
	require.NoError(t, err)

	assert.Equal(t, "postgres://cli@db/app", cli.ConnString)
}

// Pin the precedence: command-line flag > environment variable > config file.
// An environment variable overrides the config file.
func TestYAMLConfig_EnvOverridesConfig(t *testing.T) {
	t.Setenv("PISTA_CONN_STR", "postgres://env@db/app")
	path := writeConfig(t, "conn-string: postgres://config@db/app\n")

	cli, err := parseWithConfig(t, "--config", path)
	require.NoError(t, err)

	assert.Equal(t, "postgres://env@db/app", cli.ConnString)
}

// A command-line flag still wins over both the env var and the config file.
func TestYAMLConfig_FlagOverridesEnvAndConfig(t *testing.T) {
	t.Setenv("PISTA_CONN_STR", "postgres://env@db/app")
	path := writeConfig(t, "conn-string: postgres://config@db/app\n")

	cli, err := parseWithConfig(t, "--config", path, "--conn-string", "postgres://cli@db/app")
	require.NoError(t, err)

	assert.Equal(t, "postgres://cli@db/app", cli.ConnString)
}

// The config file is used when no env var or flag is set.
func TestYAMLConfig_ConfigUsedWithoutEnv(t *testing.T) {
	path := writeConfig(t, "conn-string: postgres://config@db/app\n")

	cli, err := parseWithConfig(t, "--config", path)
	require.NoError(t, err)

	assert.Equal(t, "postgres://config@db/app", cli.ConnString)
}

// Without a config file the env var still applies.
func TestYAMLConfig_EnvUsedWithoutConfig(t *testing.T) {
	t.Setenv("PISTA_CONN_STR", "postgres://env@db/app")

	cli, err := parseWithConfig(t)
	require.NoError(t, err)

	assert.Equal(t, "postgres://env@db/app", cli.ConnString)
}

// The config file path can be provided via $PISTA_CONFIG.
func TestYAMLConfig_PathFromEnv(t *testing.T) {
	path := writeConfig(t, "conn-string: postgres://config@db/app\n")
	t.Setenv("PISTA_CONFIG", path)

	cli, err := parseWithConfig(t)
	require.NoError(t, err)

	assert.Equal(t, "postgres://config@db/app", cli.ConnString)
}

// --config on the command line overrides the $PISTA_CONFIG path.
func TestYAMLConfig_FlagPathOverridesEnvPath(t *testing.T) {
	envPath := writeConfig(t, "conn-string: postgres://env-file@db/app\n")
	flagPath := writeConfig(t, "conn-string: postgres://flag-file@db/app\n")
	t.Setenv("PISTA_CONFIG", envPath)

	cli, err := parseWithConfig(t, "--config", flagPath)
	require.NoError(t, err)

	assert.Equal(t, "postgres://flag-file@db/app", cli.ConnString)
}

func TestYAMLConfig_UnknownKeyIsRejected(t *testing.T) {
	path := writeConfig(t, "bogus: 1\n")

	_, err := parseWithConfig(t, "--config", path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bogus")
}

// Keys must match flag names exactly; the snake_case variant is not accepted
// and is reported as an unknown key.
func TestYAMLConfig_ExactKeyNameOnly(t *testing.T) {
	path := writeConfig(t, "conn_string: postgres://config@db/app\n")

	_, err := parseWithConfig(t, "--config", path)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "conn_string")
}

func TestYAMLConfig_EmptyFile(t *testing.T) {
	path := writeConfig(t, "")

	cli, err := parseWithConfig(t, "--config", path)
	require.NoError(t, err)

	// Falls back to the flag default.
	assert.Equal(t, "postgres://postgres@localhost/postgres", cli.ConnString)
}

func TestYAMLConfig_MissingFileIsError(t *testing.T) {
	_, err := parseWithConfig(t, "--config", filepath.Join(t.TempDir(), "nope.yml"))
	require.Error(t, err)
}

func TestYAMLConfig_InvalidYAMLIsError(t *testing.T) {
	// A top-level sequence cannot decode into a mapping.
	path := writeConfig(t, "- one\n- two\n")

	_, err := parseWithConfig(t, "--config", path)
	require.Error(t, err)
}

// commandCLI mirrors the real CLI closely enough to exercise command-specific
// flags loaded from a shared config file.
type commandCLI struct {
	pistachio.Options
	Config kong.ConfigFlag `name:"config" short:"C"`
	Plan   struct {
		pistachio.PlanOptions
	} `cmd:""`
	Dump struct {
		pistachio.DumpOptions
	} `cmd:""`
	Apply struct {
		pistachio.ApplyOptions
	} `cmd:""`
	ApplyFrom struct {
		pistachio.ApplyFromOptions
	} `cmd:""`
}

func parseCommandCLI(t *testing.T, args ...string) (*commandCLI, error) {
	t.Helper()
	var cli commandCLI
	parser, err := kong.New(&cli,
		kong.Name("pista"),
		kong.Configuration(pistachio.YAMLConfig),
		kong.Exit(func(int) {}),
	)
	require.NoError(t, err)
	_, err = parser.Parse(args)
	return &cli, err
}

// A command-specific flag is loaded, and a key that belongs to another command
// is accepted and ignored (a single file can be shared across commands).
func TestYAMLConfig_CommandSpecificFlag(t *testing.T) {
	// omit-schema belongs to dump; bulk-alter belongs to plan.
	content := `
omit-schema: true
bulk-alter: true
`

	t.Run("dump uses omit-schema, ignores bulk-alter", func(t *testing.T) {
		path := writeConfig(t, content)
		cli, err := parseCommandCLI(t, "--config", path, "dump")
		require.NoError(t, err)
		assert.True(t, cli.Dump.OmitSchema)
	})

	t.Run("plan uses bulk-alter, ignores omit-schema", func(t *testing.T) {
		path := writeConfig(t, content)
		cli, err := parseCommandCLI(t, "--config", path, "plan", "schema.sql")
		require.NoError(t, err)
		assert.True(t, cli.Plan.BulkAlter)
	})
}

// YAML reads a bare 0 as a number, and exclusive-wait: 0 is the 0 that waits
// without limit, not a type error. The text forms keep working from the file
// and from the command line.
func TestYAMLConfig_ExclusiveWait(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		path := writeConfig(t, "exclusive-wait: 0\n")
		cli, err := parseCommandCLI(t, "--config", path, "apply", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.ExclusiveWait)
		assert.Equal(t, pistachio.UnsignedDuration(0), *cli.Apply.ExclusiveWait)
	})

	t.Run("duration", func(t *testing.T) {
		path := writeConfig(t, "exclusive-wait: 5m\n")
		cli, err := parseCommandCLI(t, "--config", path, "apply", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.ExclusiveWait)
		assert.Equal(t, pistachio.UnsignedDuration(5*time.Minute), *cli.Apply.ExclusiveWait)
	})

	t.Run("flag", func(t *testing.T) {
		cli, err := parseCommandCLI(t, "apply", "--exclusive-wait", "5m", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.ExclusiveWait)
		assert.Equal(t, pistachio.UnsignedDuration(5*time.Minute), *cli.Apply.ExclusiveWait)
	})

	t.Run("environment variable", func(t *testing.T) {
		t.Setenv("PISTA_EXCLUSIVE_WAIT", "0")
		cli, err := parseCommandCLI(t, "apply", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.ExclusiveWait)
		assert.Equal(t, pistachio.UnsignedDuration(0), *cli.Apply.ExclusiveWait)
	})

	t.Run("number without a unit", func(t *testing.T) {
		path := writeConfig(t, "exclusive-wait: 30\n")
		_, err := parseCommandCLI(t, "--config", path, "apply", "schema.sql")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "missing unit")
	})

	t.Run("negative", func(t *testing.T) {
		_, err := parseCommandCLI(t, "apply", "--exclusive-wait=-1s", "schema.sql")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must not be negative")
	})

	t.Run("missing value", func(t *testing.T) {
		_, err := parseCommandCLI(t, "apply", "schema.sql", "--exclusive-wait")
		require.Error(t, err)
	})
}

// The timeouts take a duration from the command line, an environment variable
// and the config file. 0 is a value of its own, which turns the setting off.
func TestYAMLConfig_Timeouts(t *testing.T) {
	t.Run("unset", func(t *testing.T) {
		cli, err := parseCommandCLI(t, "apply", "schema.sql")
		require.NoError(t, err)
		assert.Nil(t, cli.Apply.LockTimeout)
		assert.Nil(t, cli.Apply.StatementTimeout)
		assert.Zero(t, cli.Apply.LockRetries)
		assert.Equal(t, pistachio.UnsignedDuration(time.Second), cli.Apply.LockRetryDelay)
	})

	t.Run("flags", func(t *testing.T) {
		cli, err := parseCommandCLI(t, "apply", "--lock-timeout=500ms", "--lock-retries=3", "--lock-retry-delay=5s", "--statement-timeout=1m", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.LockTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(500*time.Millisecond), *cli.Apply.LockTimeout)
		assert.Equal(t, uint(3), cli.Apply.LockRetries)
		assert.Equal(t, pistachio.UnsignedDuration(5*time.Second), cli.Apply.LockRetryDelay)
		require.NotNil(t, cli.Apply.StatementTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(time.Minute), *cli.Apply.StatementTimeout)
	})

	t.Run("environment variables", func(t *testing.T) {
		t.Setenv("PISTA_LOCK_TIMEOUT", "2s")
		t.Setenv("PISTA_STATEMENT_TIMEOUT", "30s")
		cli, err := parseCommandCLI(t, "apply-from", "plan.json")
		require.NoError(t, err)
		require.NotNil(t, cli.ApplyFrom.LockTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(2*time.Second), *cli.ApplyFrom.LockTimeout)
		require.NotNil(t, cli.ApplyFrom.StatementTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(30*time.Second), *cli.ApplyFrom.StatementTimeout)
	})

	t.Run("config file", func(t *testing.T) {
		path := writeConfig(t, "lock-timeout: 1s\nlock-retries: 2\n")
		cli, err := parseCommandCLI(t, "--config", path, "apply", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.LockTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(time.Second), *cli.Apply.LockTimeout)
		assert.Equal(t, uint(2), cli.Apply.LockRetries)
	})

	t.Run("zero", func(t *testing.T) {
		path := writeConfig(t, "lock-timeout: 0\n")
		cli, err := parseCommandCLI(t, "--config", path, "apply", "--statement-timeout=0s", "schema.sql")
		require.NoError(t, err)
		require.NotNil(t, cli.Apply.LockTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(0), *cli.Apply.LockTimeout)
		require.NotNil(t, cli.Apply.StatementTimeout)
		assert.Equal(t, pistachio.UnsignedDuration(0), *cli.Apply.StatementTimeout)
	})

	t.Run("negative", func(t *testing.T) {
		_, err := parseCommandCLI(t, "apply", "--lock-timeout=-1s", "schema.sql")
		require.ErrorContains(t, err, "must not be negative")
	})

	t.Run("retries without a timeout", func(t *testing.T) {
		cli, err := parseCommandCLI(t, "apply", "--lock-retries=3", "schema.sql")
		require.NoError(t, err)
		assert.Equal(t, uint(3), cli.Apply.LockRetries)
		assert.Nil(t, cli.Apply.LockTimeout)
	})

	// A lock timeout aborts a transaction, so a retry would have to run it
	// again from the start; retries are refused with one instead.
	t.Run("retries with a transaction", func(t *testing.T) {
		for _, tx := range []string{"--with-tx", "--try-tx"} {
			_, err := parseCommandCLI(t, "apply", tx, "--lock-timeout=1s", "--lock-retries=1", "schema.sql")
			require.ErrorContains(t, err, "can't be used together", tx)
			_, err = parseCommandCLI(t, "apply-from", tx, "--lock-timeout=1s", "--lock-retries=1", "plan.json")
			require.ErrorContains(t, err, "can't be used together", tx)
		}
		_, err := parseCommandCLI(t, "apply", "--with-tx", "--lock-timeout=1s", "--statement-timeout=1s", "schema.sql")
		require.NoError(t, err)
	})

	t.Run("negative retries", func(t *testing.T) {
		_, err := parseCommandCLI(t, "apply", "--lock-retries=-1", "schema.sql")
		require.Error(t, err)
	})
}

// Built-in meta flags (help, version, and config itself) are not configurable;
// naming one is an unknown key. The values below are valid for each flag's
// type, so the only possible error is the unknown-key rejection.
func TestYAMLConfig_MetaFlagsAreNotConfigurable(t *testing.T) {
	cases := map[string]string{
		"version": "version: true\n",
		"help":    "help: true\n",
		"config":  "config: other.yml\n",
	}
	for key, content := range cases {
		t.Run(key, func(t *testing.T) {
			path := writeConfig(t, content)
			_, err := parseWithConfig(t, "--config", path)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "unknown config key")
			assert.Contains(t, err.Error(), key)
		})
	}
}

// The config file may not set force, under any command. The command line
// still may.
func TestYAMLConfig_CommandLineOnlyFlag(t *testing.T) {
	path := writeConfig(t, "force: true\n")

	for _, args := range [][]string{{"apply-from", "plan.json"}, {"dump"}} {
		t.Run(args[0], func(t *testing.T) {
			_, err := parseCommandCLI(t, append([]string{"--config", path}, args...)...)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "config key(s) only for the command line: force")
		})
	}

	t.Run("command line", func(t *testing.T) {
		cli, err := parseCommandCLI(t, "--config", writeConfig(t, "schemas: [public]\n"), "apply-from", "--force", "plan.json")
		require.NoError(t, err)
		assert.True(t, cli.ApplyFrom.Force)
	})
}

// A flag that names a file or a directory expands a leading ~, whether it comes
// from the command line or from the config file.
func TestYAMLConfig_PathFlagsExpandHome(t *testing.T) {
	u, err := user.Current()
	require.NoError(t, err)
	want := filepath.Join(u.HomeDir, "x")

	for _, tc := range []struct {
		name string
		args []string
		key  string
		got  func(*commandCLI) string
	}{
		{"dump --split", []string{"dump"}, "split", func(c *commandCLI) string { return c.Dump.Split }},
		{"plan --out", []string{"plan", "schema.sql"}, "out", func(c *commandCLI) string { return c.Plan.Out }},
		{"plan --pre-sql-file", []string{"plan", "schema.sql"}, "pre-sql-file", func(c *commandCLI) string { return c.Plan.PreSQLFile }},
		{"plan --concurrently-pre-sql-file", []string{"plan", "schema.sql"}, "concurrently-pre-sql-file", func(c *commandCLI) string { return c.Plan.ConcurrentlyPreSQLFile }},
		{"apply --pre-sql-file", []string{"apply", "schema.sql"}, "pre-sql-file", func(c *commandCLI) string { return c.Apply.PreSQLFile }},
		{"apply --concurrently-pre-sql-file", []string{"apply", "schema.sql"}, "concurrently-pre-sql-file", func(c *commandCLI) string { return c.Apply.ConcurrentlyPreSQLFile }},
	} {
		t.Run(tc.name+" flag", func(t *testing.T) {
			cli, err := parseCommandCLI(t, append(tc.args, "--"+tc.key, "~/x")...)
			require.NoError(t, err)
			assert.Equal(t, want, tc.got(cli))
		})
		t.Run(tc.name+" config", func(t *testing.T) {
			path := writeConfig(t, tc.key+": ~/x\n")
			cli, err := parseCommandCLI(t, append([]string{"--config", path}, tc.args...)...)
			require.NoError(t, err)
			assert.Equal(t, want, tc.got(cli))
		})
	}

	cli, err := parseCommandCLI(t, "apply-from", "~/x")
	require.NoError(t, err)
	assert.Equal(t, want, cli.ApplyFrom.PlanFile)
}

// A key one command reads from the file can share its name with a flag of
// another command that may not be set there. The file sets the first and
// leaves the second alone.
func TestYAMLConfig_SharedNameWithCommandLineOnly(t *testing.T) {
	var cli struct {
		Config kong.ConfigFlag `name:"config"`
		A      struct {
			Split string `noconfig:""`
		} `cmd:""`
		B struct {
			Split string
		} `cmd:""`
	}
	parse := func(args ...string) error {
		parser, err := kong.New(&cli, kong.Configuration(pistachio.YAMLConfig), kong.Exit(func(int) {}))
		require.NoError(t, err)
		_, err = parser.Parse(args)
		return err
	}
	path := writeConfig(t, "split: dir\n")

	require.NoError(t, parse("--config", path, "a"))
	assert.Empty(t, cli.A.Split)

	require.NoError(t, parse("--config", path, "b"))
	assert.Equal(t, "dir", cli.B.Split)
}
