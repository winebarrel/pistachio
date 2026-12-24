# Checking a plan against rules

`--plan-rules` checks each statement of a plan against rules that you write, and refuses the plan if a rule is false. A rule can refuse any `DROP INDEX`, or a change to an index that keeps its name. `plan`, `apply` and `diff` have the option. pistachio has no built-in rules.

[`pista lint`](linting.md) uses the same file format, but checks the objects in schema files. It cannot see what a change drops or rebuilds.


## Running the check

```bash
pista plan --plan-rules lint/plan/ schema.sql
pista apply --plan-rules lint/plan/ schema.sql
pista diff --plan-rules lint/plan/ --git origin/main...HEAD schema.sql
```

The option names a rule file, or a directory of rule files. `diff` reads no database, so it can check a pull request in CI.

`plan` and `diff` print all the statements and then fail. A `-- refused:` comment comes before each refused statement:

```sql
$ pista plan --plan-rules lint/plan/ schema.sql
-- refused: no-redefine-index: create the index under a new name with -- pista:replaces
DROP INDEX public.posts_idx;
CREATE INDEX posts_idx ON public.posts USING btree (a, b);
pista: error: 1 statement refused by --plan-rules
```

`apply` runs nothing, not even the pre-SQL. The error lists the refused statements. With `plan --out`, no plan file is written. `apply-from` does not have the option, because the plan was checked when it was written.

The exit status is 3. It is 1 if a rule does not compile or fails while it runs.

To set the option for every run, write it in the [configuration file](../reference/configuration.md) or in `PISTA_PLAN_RULES`:

```yaml
# pista.yml
rules:
  - lint/schema/
plan-rules:
  - lint/plan/
```

`rules` is the option of `pista lint`. Keep the two kinds of rule in separate directories. Each option refuses the other kind.


## Writing a rule

This rule refuses a change to an index that keeps its name. PostgreSQL cannot change the definition of an index, so the plan drops the index and creates it again. Until the build ends, queries run without it.

```yaml
rules:
  - name: no-redefine-index
    on: statement
    when: stmt.action == "drop" && stmt.kind == "index"
    let:
      - name: recreated
        expr: >-
          plan.exists(s, s.action == "create" && s.kind == "index"
            && s.schema == stmt.schema && s.name == stmt.name)
    assert: "!recreated"
    message: create the index under a new name with -- pista:replaces
```

The rule allows [`-- pista:replaces`](../reference/directives.md#-pistareplaces), which creates an index under a new name and then drops the old one. It is in [`rules/plan/`](https://github.com/winebarrel/pistachio/tree/main/rules/plan), to copy.

`on` is always `statement`. The other fields, and the functions that an expression can use, are those of a [lint rule](linting.md#writing-a-rule). There is no `doc`. A rule reads two variables:

`stmt`
:   The statement that the rule checks.

`plan`
:   The list of all the statements, in the order in which they run.

An expression that begins with `!` must be in quotes. YAML reads an unquoted `!` as a tag.


## What a statement has

Every statement has every field below. A string that does not apply is empty. Names have no quotes. A field that does not exist is an error when the rule is read.

| Field | Value |
|---|---|
| `action` | `create`, `alter`, `drop`, `rename` or `comment`. |
| `kind` | `table`, `view`, `materialized_view`, `index`, `sequence`, `enum`, `domain`, `composite_type`, `routine`, `trigger` or `policy`. A rename or a comment can also be on a `column`, an `attribute`, a `constraint` or a `domain_constraint`. |
| `schema`, `name` | The schema and the name of the object. |
| `table` | The table, view or materialized view that the object is on. For a statement on a table or a view, the same as `name`. |
| `new_name` | The new name in a rename. |
| `concurrently` | True for `CREATE INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`. |
| `new_table` | True if the plan creates `table`. |
| `touch` | `none`, `scan`, `may_rewrite` or `rewrite`. |
| `blocks` | `nothing`, `writes` or `reads_and_writes`. |
| `actions` | The actions of an `ALTER TABLE`, each with `action` and `name`. |
| `sql` | The text of the statement. |

`touch` and `blocks` are what [`--explain`](explaining-plans.md) writes. They do not require `--explain`. A statement that changes only the catalog has `none` and `nothing`, even if it takes a lock. So does a `DROP`.

`CREATE OR REPLACE` has the action `create`.

One `ALTER TABLE` can have several actions, for example under `--bulk-alter`. The `action` of an entry in `actions` is one of these:

- `add_column`, `drop_column`, `set_type`, `set_default`, `drop_default`, `set_not_null`, `drop_not_null`, `set_expression`, `add_identity`, `set_identity`, `drop_identity`, `set_storage`, `set_compression`, with the column as `name`
- `add_constraint`, `alter_constraint`, `validate_constraint`, `drop_constraint`, with the constraint as `name`. They include foreign keys.
- `enable_trigger`, `enable_always_trigger`, `enable_replica_trigger`, `disable_trigger`, with the trigger as `name`
- `enable_row_security`, `disable_row_security`, `force_row_security`, `no_force_row_security`, `set_logged`, `set_unlogged`, `set_storage_params`, `reset_storage_params`, with no `name`

An `ALTER TYPE` on a composite type uses `add_column`, `drop_column` and `set_type` for its attributes.


## Examples

Refuse every drop of an index. This includes the drop that `-- pista:replaces` causes:

```yaml
- name: no-drop-index
  on: statement
  assert: '!(stmt.action == "drop" && stmt.kind == "index")'
  message: do not drop an index
```

Require `CONCURRENTLY` for an index on a table that exists. Do not use this rule with partitioned tables, because PostgreSQL cannot build their indexes concurrently:

```yaml
- name: index-concurrently
  on: statement
  when: stmt.action == "create" && stmt.kind == "index" && !stmt.new_table
  assert: stmt.concurrently
  message: build the index concurrently
```

Refuse a change of a column's type on one table:

```yaml
- name: no-retype-orders
  on: statement
  when: stmt.schema == "public" && stmt.table == "orders"
  assert: '!stmt.actions.exists(a, a.action == "set_type")'
  message: do not change a column type of orders
```


## What is not checked

- A drop that `--allow-drop` does not allow. It is written as `-- skipped:` and does not run.
- The pre-SQL and `-- pista:execute` statements.

`-- pista:lint-ignore` has no effect on a plan rule. To exempt an object, exclude its name in `when`.

The option cannot be used with `--engine dsql`.
