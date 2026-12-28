# Aurora DSQL

Use `--engine dsql` to manage a schema on Amazon Aurora DSQL. Write the schema in normal PostgreSQL syntax. pistachio changes the generated statements into the form that DSQL accepts. `plan` fails for the changes listed in [Changes that plan rejects](#changes-that-plan-rejects).

DSQL supports only part of PostgreSQL. For example, it has no enums, policies, partitioned tables, composite types or column collations. pistachio does not check for these. DSQL rejects them when you apply.

## Writing the schema

You can write an index as `CREATE INDEX` or `CREATE INDEX ASYNC`. pistachio ignores `ASYNC` when it reads the schema, and adds it when it creates an index. Without `--engine dsql`, `ASYNC` is a syntax error. `pista fmt --dsql-strip-async` removes it.

## Connecting

DSQL uses an IAM token as the password. Pass it with `--password` or `PGPASSWORD`:

```bash
export PGPASSWORD="$(aws dsql generate-db-connect-admin-auth-token --hostname "$HOST" --region "$REGION")"
pista plan --engine dsql -c "postgres://admin@$HOST/postgres?sslmode=require" schema.sql
```

`plan` and `dump` use a read-only connection, as they do on PostgreSQL. DSQL rejects the `default_transaction_read_only` parameter that pistachio normally sets. So with `--engine dsql`, pistachio runs `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY` after it connects. `--no-read-only` skips it.

## Generated statements

| Change | Statements |
| --- | --- |
| Create an index | `CREATE INDEX ASYNC`, without `USING btree`. DSQL has only one index method and rejects `USING`. Any other method, such as `USING gin`, is kept, and DSQL rejects it. |
| Add a column with a `DEFAULT` | `ADD COLUMN` without the default, then `ALTER COLUMN ... SET DEFAULT`. Existing rows get `NULL`, not the default. DSQL cannot fill them. |
| Add a unique constraint to an existing table | `CREATE UNIQUE INDEX ASYNC`, then `ADD CONSTRAINT ... UNIQUE USING INDEX`. |
| Add a check constraint to an existing table, or a foreign key | `ADD CONSTRAINT ... NOT VALID`, then `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT`. DSQL adds these constraints only `NOT VALID`. A constraint the schema writes `NOT VALID` is added as it is. |
| Validate a `NOT VALID` constraint | `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT`. |
| Create an identity column | `CACHE 1` is added when no cache size is given. DSQL requires a cache size. |

`dump` also adds `CACHE 1` to identity columns. It writes indexes with `USING btree` and without `ASYNC`. This is not a problem, because `apply` adds `ASYNC` when it creates an index.

DSQL reports some things that are not in your schema. pistachio ignores them:

- The index method `btree_index`. pistachio reads it as `btree`.
- The `INCLUDE` columns that DSQL adds to every primary key.
- The `lz4` compression on every column.

## Changes that plan rejects

DSQL can make these changes only in `CREATE TABLE`, or not at all. `plan` fails if the schema needs one of them:

- `ALTER COLUMN ... SET NOT NULL`
- Changing a column's type
- Adding a column with `NOT NULL`
- Adding a primary key to an existing table
- `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`, including those from `-- pista:concurrently`
- `-- pista:bulk-alter`
- `-- pista:refuse-hazard`

## Options you cannot use

| Option | Reason |
| --- | --- |
| `--with-tx`, `--try-tx` | DSQL allows only one DDL statement in a transaction. |
| `--exclusive`, `--exclusive-wait` | DSQL has no advisory locks. |
| `--lock-timeout`, `--lock-retries`, `--statement-timeout` | DSQL does not accept `SET lock_timeout` or `SET statement_timeout`, and has no locks to wait for. |
| `--not-null-via-check`, `--not-null-via-not-valid` | DSQL has no `SET NOT NULL` and no `NOT VALID`. |
| `--force-index-concurrently`, `--disable-index-concurrently`, `--concurrently-pre-sql`, `--concurrently-pre-sql-file` | DSQL has no `CONCURRENTLY`. |
| `--drop-invalid-index` | Not supported with DSQL. Drop the index by hand. |
| `--bulk-alter` | DSQL does not lock or rewrite a table for DDL, so combining statements does not help. |
| `--explain` | DSQL does not keep the size estimates that `--explain` reads. |
| `--refuse-hazard` | DSQL does not lock or rewrite a table for DDL. |
| `--plan-rules` | The rules read PostgreSQL statements, not those of DSQL such as `CREATE INDEX ASYNC`. |

`apply-from` reads the engine from the plan file and rejects the same options.

## Jobs

DSQL builds indexes and validates constraints in the background. `CREATE INDEX ASYNC` and `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT` start a job and return at once. `apply` waits for each job with `sys.wait_for_job` before it runs the next statement. If a job fails, `apply` stops. A failed build leaves an invalid index in the database. Drop it before you run `apply` again. A failed validation leaves the constraint `NOT VALID`, and `sys.jobs` shows the reason. Fix the rows and run `apply` again.

With `--dsql-no-wait-job`, `apply` does not wait. It can finish before the jobs do, and it does not report a job that fails. A unique constraint must wait for its index, so `apply` refuses this option when it adds one with `USING INDEX` on an index it also builds.

A DSQL transaction can last at most 5 minutes, and a connection at most 60 minutes. If a job takes more than 5 minutes, the wait may fail. Use `--dsql-no-wait-job` for such a job. If `apply` runs for more than 60 minutes, it loses its connection and fails.
