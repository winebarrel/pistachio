package dsqlproxy_test

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conformanceCase is one statement and what DSQL answers it with, as DSQL.md
// records it.
type conformanceCase struct {
	sql  string // run alone, in autocommit
	code string // "" when the statement succeeds, else its SQLSTATE
	msg  string // the refusal message, matched exactly
	undo string // run when the statement succeeds, to put things back
}

const refused = "0A000"

// The objects the cases run against. Each statement runs alone: DSQL takes
// one DDL statement per transaction.
var conformanceSetup = []string{
	"CREATE TABLE probe_u (id bigint PRIMARY KEY)",
	"CREATE TABLE probe_t (id bigint PRIMARY KEY, c text, n int, nn int NOT NULL, g int GENERATED ALWAYS AS (n * 2) STORED, i bigint GENERATED ALWAYS AS IDENTITY (CACHE 1))",
	"CREATE TABLE probe_f (id bigint PRIMARY KEY, u bigint REFERENCES probe_u (id))",
	"CREATE TABLE probe_n (c int)",
	"CREATE INDEX ASYNC probe_t_c_idx ON probe_t (c)",
	"CREATE INDEX ASYNC probe_t_n_idx ON probe_t (n)",
	"CREATE UNIQUE INDEX ASYNC probe_t_c_uidx ON probe_t (c)",
	"ALTER TABLE probe_t ADD CONSTRAINT probe_t_n_check CHECK (n > 0) NOT VALID",
	"CREATE DOMAIN probe_d AS int",
	"CREATE FUNCTION probe_fn() RETURNS int LANGUAGE sql AS $$ SELECT 1 $$",
	"CREATE FUNCTION probe_tf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
}

// What the cases may leave behind, dropped before and after the run.
var conformanceTeardown = []string{
	"DROP MATERIALIZED VIEW IF EXISTS probe_x",
	"DROP TABLE IF EXISTS probe_x",
	"DROP TABLE IF EXISTS probe_m1",
	"DROP TABLE IF EXISTS probe_m2",
	"DROP TABLE IF EXISTS probe_a",
	"DROP TABLE IF EXISTS probe_f",
	"DROP TABLE IF EXISTS probe_n",
	"DROP TABLE IF EXISTS probe_t",
	"DROP TABLE IF EXISTS probe_u",
	"DROP SEQUENCE IF EXISTS probe_x",
	"DROP SEQUENCE IF EXISTS probe_s",
	"DROP TYPE IF EXISTS probe_x",
	"DROP DOMAIN IF EXISTS probe_d",
	"DROP FUNCTION IF EXISTS probe_x()",
	"DROP FUNCTION IF EXISTS probe_fn()",
	"DROP FUNCTION IF EXISTS probe_tf()",
	"DROP PROCEDURE IF EXISTS probe_x()",
}

var conformanceCases = []conformanceCase{
	// Indexes.
	{sql: "CREATE INDEX probe_x_idx ON probe_t (c)", code: refused, msg: "unsupported mode. please use CREATE INDEX ASYNC."},
	{sql: "CREATE INDEX CONCURRENTLY probe_x_idx ON probe_t (c)", code: refused, msg: "CONCURRENTLY not supported for CREATE INDEX"},
	{sql: "CREATE INDEX ASYNC probe_x_idx ON probe_t USING btree (c)", code: refused, msg: "USING not supported for CREATE INDEX"},
	{sql: "CREATE INDEX ASYNC CONCURRENTLY probe_x_idx ON probe_t (c)", code: refused, msg: "CONCURRENTLY not supported for CREATE INDEX"},
	{sql: "DROP INDEX CONCURRENTLY probe_t_c_idx", code: refused, msg: "DROP INDEX CONCURRENTLY must be first action in transaction"},
	{sql: "CREATE INDEX ASYNC probe_x_idx ON probe_t (c)", undo: "DROP INDEX probe_x_idx"},
	{sql: "CREATE INDEX ASYNC probe_x_idx ON probe_t (c) WHERE n > 0", undo: "DROP INDEX probe_x_idx"},
	{sql: "CREATE INDEX ASYNC probe_x_idx ON probe_t (lower(c))", undo: "DROP INDEX probe_x_idx"},
	{sql: "CREATE INDEX ASYNC probe_x_idx ON probe_t (c) INCLUDE (n)", undo: "DROP INDEX probe_x_idx"},
	{sql: "CREATE UNIQUE INDEX ASYNC probe_x_idx ON probe_t (c) INCLUDE (n)", undo: "DROP INDEX probe_x_idx"},
	{sql: "ALTER INDEX probe_t_c_idx RENAME TO probe_x_idx", undo: "ALTER INDEX probe_x_idx RENAME TO probe_t_c_idx"},
	{sql: "DROP INDEX probe_t_n_idx"},

	// Columns.
	{sql: "ALTER TABLE probe_t ADD COLUMN x int DEFAULT 0", code: refused, msg: "ALTER TABLE ADD COLUMN with constraint not supported"},
	{sql: "ALTER TABLE probe_t ADD COLUMN x int NOT NULL", code: refused, msg: "ALTER TABLE ADD COLUMN with constraint not supported"},
	{sql: "ALTER TABLE probe_t ADD COLUMN x bigint GENERATED ALWAYS AS IDENTITY (CACHE 1)", code: refused, msg: "ALTER TABLE ADD COLUMN with constraint not supported"},
	{sql: `ALTER TABLE probe_t ADD COLUMN x text COLLATE "C"`, code: refused, msg: "COLLATE clause not supported"},
	{sql: "ALTER TABLE probe_t ADD COLUMN x text COMPRESSION lz4", code: refused, msg: "COMPRESSION clause not supported"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN n SET NOT NULL", code: refused, msg: "unsupported ALTER TABLE ALTER COLUMN ... SET NOT NULL statement"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN n TYPE bigint", code: refused, msg: "unsupported ALTER TABLE ALTER COLUMN ... SET DATA TYPE statement"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN c SET COMPRESSION lz4", code: refused, msg: "unsupported ALTER TABLE ALTER COLUMN ... SET COMPRESSION statement"},
	{sql: "ALTER TABLE probe_t ADD COLUMN x int", undo: "ALTER TABLE probe_t DROP COLUMN x"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN n SET DEFAULT 0", undo: "ALTER TABLE probe_t ALTER COLUMN n DROP DEFAULT"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN nn DROP NOT NULL"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN c SET STORAGE EXTERNAL", undo: "ALTER TABLE probe_t ALTER COLUMN c SET STORAGE EXTENDED"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN i SET GENERATED BY DEFAULT", undo: "ALTER TABLE probe_t ALTER COLUMN i SET GENERATED ALWAYS"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN i RESTART"},
	{sql: "ALTER TABLE probe_t ALTER COLUMN g DROP EXPRESSION"},

	// Constraints.
	{sql: "ALTER TABLE probe_n ADD PRIMARY KEY (c)", code: refused, msg: "unsupported ALTER TABLE ADD CONSTRAINT statement"},
	{sql: "ALTER TABLE probe_t ADD CONSTRAINT probe_x UNIQUE (c)", code: refused, msg: "unsupported ALTER TABLE ADD CONSTRAINT statement"},
	{sql: "ALTER TABLE probe_t ADD CONSTRAINT probe_x CHECK (n > 0)", code: refused, msg: "unsupported ALTER TABLE ADD CONSTRAINT statement"},
	{sql: "ALTER TABLE probe_t ADD CONSTRAINT probe_x FOREIGN KEY (n) REFERENCES probe_u (id)", code: refused, msg: "unsupported ALTER TABLE ADD CONSTRAINT statement"},
	{sql: "ALTER TABLE probe_t VALIDATE CONSTRAINT probe_t_n_check", code: refused, msg: "unsupported ALTER TABLE VALIDATE CONSTRAINT statement"},
	{sql: "ALTER TABLE ASYNC probe_t ADD COLUMN x int", code: refused, msg: "ALTER TABLE ASYNC not supported"},
	{sql: "ALTER TABLE probe_t DROP CONSTRAINT probe_t_pkey", code: refused, msg: "unsupported ALTER TABLE DROP CONSTRAINT statement"},
	{sql: "ALTER TABLE ONLY probe_t ADD CONSTRAINT probe_x CHECK (n > 0) NOT VALID", undo: "ALTER TABLE probe_t DROP CONSTRAINT probe_x"},
	{sql: "ALTER TABLE probe_t ADD CONSTRAINT probe_x FOREIGN KEY (n) REFERENCES probe_u (id) NOT VALID", undo: "ALTER TABLE probe_t DROP CONSTRAINT probe_x"},
	{sql: "ALTER TABLE probe_t ADD CONSTRAINT probe_x UNIQUE USING INDEX probe_t_c_uidx", undo: "ALTER TABLE probe_t DROP CONSTRAINT probe_x"},
	{sql: "ALTER TABLE probe_f ALTER CONSTRAINT probe_f_u_fkey DEFERRABLE INITIALLY DEFERRED", undo: "ALTER TABLE probe_f ALTER CONSTRAINT probe_f_u_fkey NOT DEFERRABLE"},
	{sql: "ALTER TABLE ASYNC probe_t VALIDATE CONSTRAINT probe_t_n_check"},

	// Tables and other objects.
	{sql: "ALTER TABLE probe_t ENABLE ROW LEVEL SECURITY", code: refused, msg: "unsupported ALTER TABLE ENABLE ROW SECURITY statement"},
	{sql: "CREATE TABLE probe_x (c int) PARTITION BY RANGE (c)", code: refused, msg: "PARTITION BY clause not supported for CREATE TABLE"},
	{sql: "CREATE TABLE probe_x PARTITION OF probe_t FOR VALUES FROM (1) TO (2)", code: refused, msg: "PARTITION OF clause not supported for CREATE TABLE"},
	{sql: `CREATE TABLE probe_x (c text COLLATE "C")`, code: refused, msg: "COLLATE clause not supported"},
	{sql: "CREATE TABLE probe_x (c text COMPRESSION lz4)", code: refused, msg: "COMPRESSION clause not supported"},
	{sql: "CREATE TABLE probe_x (c bigint GENERATED ALWAYS AS IDENTITY)", code: refused, msg: "identity column is not supported without an explicit cache size. please define CACHE greater than or equal to 65536 or equal to 1"},
	{sql: "CREATE SEQUENCE probe_x", code: refused, msg: "CREATE SEQUENCE is not supported without an explicit cache size. please define CACHE greater than or equal to 65536 or equal to 1"},
	{sql: "ALTER DOMAIN probe_d ADD CONSTRAINT probe_x CHECK (VALUE > 0)", code: refused, msg: "ADD CONSTRAINT clause not supported for ALTER DOMAIN"},
	{sql: "ALTER DOMAIN probe_d SET NOT NULL", code: refused, msg: "SET NOT NULL clause not supported for ALTER DOMAIN"},
	{sql: "CREATE TYPE probe_x AS ENUM ('a')", code: refused, msg: "CREATE TYPE not supported"},
	{sql: "CREATE TYPE probe_x AS (a int)", code: refused, msg: "unsupported statement: CompositeType"},
	{sql: "CREATE POLICY probe_x ON probe_t USING (true)", code: refused, msg: "unsupported statement: CreatePolicy"},
	{sql: "CREATE EXTENSION pgcrypto", code: refused, msg: "unsupported statement: CreateExtension"},
	{sql: "CREATE MATERIALIZED VIEW probe_x AS SELECT 1", code: refused, msg: "unsupported statement: CreateTableAs"},
	{sql: "CREATE TABLE probe_a (id bigint PRIMARY KEY, c text, n bigint GENERATED ALWAYS AS IDENTITY (CACHE 1))", undo: "DROP TABLE probe_a"},
	{sql: "CREATE TABLE probe_a (id bigint, c text, n int, PRIMARY KEY (id) INCLUDE (c))", undo: "DROP TABLE probe_a"},
	{sql: "CREATE TABLE probe_a (id bigint PRIMARY KEY, c text, n int, UNIQUE (c) INCLUDE (n))", undo: "DROP TABLE probe_a"},
	{sql: "CREATE SEQUENCE probe_s CACHE 1", undo: "DROP SEQUENCE probe_s"},
	{sql: "COMMENT ON TABLE probe_t IS 'x'", undo: "COMMENT ON TABLE probe_t IS NULL"},

	// Routines.
	{sql: "CREATE FUNCTION probe_x() RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END $$", undo: "DROP FUNCTION probe_x()"},
	{sql: "CREATE PROCEDURE probe_x() LANGUAGE plpgsql AS $$ BEGIN NULL; END $$", undo: "DROP PROCEDURE probe_x()"},
	{sql: "CREATE OR REPLACE FUNCTION probe_fn() RETURNS int LANGUAGE sql STABLE AS $$ SELECT 2 $$"},
	{sql: "COMMENT ON FUNCTION probe_fn() IS 'x'", undo: "COMMENT ON FUNCTION probe_fn() IS NULL"},
	{sql: "DO $$ BEGIN NULL; END $$"},
	{sql: "ALTER FUNCTION probe_fn() IMMUTABLE", code: refused, msg: "unsupported statement: AlterFunction"},
	{sql: "CREATE TRIGGER probe_x BEFORE INSERT ON probe_t FOR EACH ROW EXECUTE FUNCTION probe_tf()", code: refused, msg: "CREATE TRIGGER not supported"},

	// Transactions and sessions.
	{sql: "CREATE TABLE probe_m1 (id bigint PRIMARY KEY); CREATE TABLE probe_m2 (id bigint PRIMARY KEY)", code: refused, msg: "multiple ddl statements not supported in a transaction"},
	{sql: "SELECT pg_try_advisory_lock(1)", code: refused, msg: "function pg_try_advisory_lock not supported"},
	{sql: "SET default_transaction_read_only = on", code: refused, msg: `setting configuration parameter "default_transaction_read_only" not supported`, undo: "SET default_transaction_read_only = off"},
	{sql: "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY", undo: "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"},
	{sql: "SET search_path TO public"},
	{sql: "SELECT 1"},
}

// TestConformance runs each case against the proxy, or against the cluster
// TEST_PISTA_DSQL_CONN_STR names, and reports every case that answers
// differently. scripts/record-dsql.sh runs it against the cluster.
func TestConformance(t *testing.T) {
	ctx := context.Background()
	var conn *pgx.Conn
	if connString := os.Getenv("TEST_PISTA_DSQL_CONN_STR"); connString != "" {
		var err error
		conn, err = pgx.Connect(ctx, connString)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close(ctx) }) //nolint:errcheck
	} else {
		conn = connect(t)
	}

	teardown := func() {
		for _, sql := range conformanceTeardown {
			conn.PgConn().Exec(ctx, sql).ReadAll() //nolint:errcheck
		}
	}
	teardown()
	t.Cleanup(teardown)
	for _, sql := range conformanceSetup {
		require.NoError(t, run(ctx, conn, sql), sql)
	}

	for _, tc := range conformanceCases {
		t.Run(tc.sql, func(t *testing.T) {
			err := run(ctx, conn, tc.sql)
			if err == nil && tc.undo != "" {
				require.NoError(t, run(ctx, conn, tc.undo), tc.undo)
			}
			if tc.code == "" {
				assert.NoError(t, err)
				return
			}
			var pgErr *pgconn.PgError
			if assert.ErrorAs(t, err, &pgErr) {
				assert.Equal(t, tc.code, pgErr.Code)
				assert.Equal(t, tc.msg, pgErr.Message)
			}
		})
	}
}

// run sends sql with the simple protocol and waits for the job a statement
// with ASYNC starts.
func run(ctx context.Context, conn *pgx.Conn, sql string) error {
	results, err := conn.PgConn().Exec(ctx, sql).ReadAll()
	if err != nil {
		return err
	}
	for _, r := range results {
		if len(r.FieldDescriptions) != 1 || r.FieldDescriptions[0].Name != "job_id" || len(r.Rows) != 1 {
			continue
		}
		var succeeded bool
		if err := conn.QueryRow(ctx, "CALL sys.wait_for_job($1)", string(r.Rows[0][0])).Scan(&succeeded); err != nil {
			return err
		}
		if !succeeded {
			return errors.New("job " + string(r.Rows[0][0]) + " failed")
		}
	}
	return nil
}
