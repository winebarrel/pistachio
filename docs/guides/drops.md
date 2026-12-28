# Controlling drops

An object that is no longer in the desired schema is not dropped unless `--allow-drop` includes its type. Instead, the plan writes the drop as a comment:

```sql
-- Connected to postgres://postgres@localhost:5432/postgres
-- Plan for schema public (1 table, 0 views, 0 enums, 0 domains, 0 composite types, 0 sequences)
-- skipped: DROP TABLE public.legacy_users;
-- No changes
```

A skipped drop is not executable DDL. So a plan that contains nothing else is reported as `-- No changes`, and exits with 0 under `--check`.

## Allowing drops

```bash
pista plan --allow-drop all schema.sql
pista apply --allow-drop column,table schema.sql
PISTA_ALLOW_DROP=all pista plan schema.sql
```

The types are `all`, `table`, `view`, `enum`, `domain`, `composite_type`, `sequence`, `routine`, `column`, `constraint`, `foreign_key`, `index`, `policy` and `trigger`. To give several types, separate them with commas or repeat the flag.

- `constraint` covers CHECK, UNIQUE, PRIMARY KEY and EXCLUSION constraints. Foreign keys are `foreign_key`.
- `table` also covers the foreign keys of a dropped table.
- `composite_type` also covers `DROP ATTRIBUTE`.
- `routine` covers functions and procedures.

## What is gated

Only a pure removal requires `--allow-drop`. The drop that is part of a definition change does not. A constraint or an index whose definition changes is dropped and added back, whatever the flag says, because PostgreSQL has no `ALTER` for either. The same applies to a policy whose command or permissiveness changes, or that loses a `USING` or `WITH CHECK` clause. No stored row is lost in those cases. An index that `-- pista:replaces` names is dropped whatever the flag says, too. So is an invalid index under [`--drop-invalid-index`](#invalid-indexes).

A domain constraint has no type of its own, and is dropped either way.

A view, a routine or a trigger that must be recreated is the exception. Recreating one requires `view`, `routine` or `trigger`. Without it, the plan writes the `DROP` as `-- skipped:`, and the object keeps its current definition. See [Supported objects](../reference/objects.md) for when each is recreated.

## Invalid indexes

A `CREATE INDEX CONCURRENTLY` that fails leaves an invalid index. PostgreSQL does not use it, but its definition matches the desired schema, so `plan` only warns about it. `--drop-invalid-index` drops it:

```sql
-- Warning: index public.users_email_idx is invalid
DROP INDEX CONCURRENTLY public.users_email_idx;
CREATE INDEX CONCURRENTLY users_email_idx ON public.users USING btree (email);
```

The `CREATE INDEX` is there because the desired schema declares the index. An invalid index that it does not declare is only dropped. Neither drop requires `--allow-drop index`.

`CONCURRENTLY` follows the same rules as for any other index change. A declared index uses it when it opts in, and an undeclared one only under `--force-index-concurrently`. A plain `DROP INDEX` takes an ACCESS EXCLUSIVE lock on the table, even for an invalid index. It waits for the transactions that use the table, and later queries wait behind it. `--lock-timeout` limits that wait.

The index of a partitioned table is left alone, because it is invalid until every partition has a matching index attached. So is an index attached to it.

An index that another session is still building is also invalid. pistachio cannot tell it from a failed one, and drops it. Do not use the flag while such a build runs. The build can outlive an `apply` that was killed or lost its connection.

## Before allowing a drop

`plan --allow-drop all` shows every drop that the desired schema implies, without running any of them. Read it before you run `apply` with the same flag.

A `DROP TABLE` and a `DROP COLUMN` are not checked for dependents. If a view reads the table and is not dropped, the apply fails at that statement, and `--with-tx` rolls back the rest. A dropped view or key is checked. For those, `plan` fails first and names what depends on it.

`-- pista:renamed-from` turns a drop and a create into a rename. See [Renaming objects](renaming.md).
