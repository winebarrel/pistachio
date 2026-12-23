# Attaching metadata

`-- pista:meta` attaches keys and values to a table, a column or a view. pistachio itself does not use them. No DDL depends on them. [`pista parse`](../reference/commands/parse.md) writes them in its JSON, and [lint rules](linting.md) can read them there. Typical uses are the team that owns a table, whether a column holds personal data, and how long rows are kept.


## Writing metadata

Write the directive on the line before the object, as with the other directives:

```sql
-- pista:meta owner=team-a retention=30d
CREATE TABLE public.users (
    id bigint NOT NULL,
    -- pista:meta pii
    email text NOT NULL,
    -- pista:meta pii note='shown on the profile page'
    display_name text NOT NULL,
    created_at timestamp with time zone NOT NULL
);

-- pista:meta owner=team-b
CREATE MATERIALIZED VIEW public.daily_signups AS
SELECT date_trunc('day', created_at) AS day, count(*) FROM public.users GROUP BY 1;
```

The directive applies to a table before `CREATE TABLE`, to a column before its definition inside `CREATE TABLE`, and to a view before `CREATE VIEW` or `CREATE MATERIALIZED VIEW`. Before any other statement or element, it is an error.

The directive can also follow the object on its line, written as `--< pista:meta`. This keeps one line per column:

```sql
CREATE TABLE public.users (  --< pista:meta owner=team-a retention=30d
    id           bigint NOT NULL,
    email        text NOT NULL,  --< pista:meta pii
    display_name text NOT NULL   --< pista:meta pii note='shown on the profile page'
);
```

See [Postfix directives](../reference/directives.md#postfix-directives) for where this form can go.

Each item is `key=value`. Every value is a string, so `30d` and `true` are kept as written. An item with no value, such as `pii` above, has the empty string as its value. A value with spaces is written in single quotes, as an SQL string literal. Several directive lines before one object add up, so a long list can be split:

```sql
-- pista:meta owner=team-a
-- pista:meta retention=30d
CREATE TABLE public.events (id bigint NOT NULL);
```

A note for the reader can follow ` --`, as with `-- pista:lint-ignore`:

```sql
-- pista:meta owner=team-a -- moved from team-c in 2026
CREATE TABLE public.orders (id bigint NOT NULL);
```

A key given twice to one object is an error. See [-- pista:meta](../reference/directives.md#-pistameta) for the full syntax.


## Limiting the keys

By default any key is accepted, so a misspelt key is kept without a message. `--allow-meta-key` lists the keys that are allowed, and any other key is an error. `plan`, `apply`, `diff`, `parse` and `lint` take the option. Set it in the [configuration file](../reference/configuration.md) so that every command uses the same list:

```yaml
# pista.yml
allow-meta-key:
  - table:owner
  - table:retention
  - view:owner
  - column:pii
  - note
```

`table:`, `column:` or `view:` before a key limits it to that kind of object. `view:` covers materialized views. A key without a kind, such as `note` above, is allowed on all of them. The case of a key matters.

The error points at the key:

```
-- pista:meta: key onwer is not allowed on a table
 --> schema.sql:1:15
  |
1 | -- pista:meta onwer=team-a
  |               ^
```

A key on the wrong kind of object, such as `pii` on a table, is also an error. `diff` checks only the desired schema, so a diff that corrects a key is not refused. `apply-from` reads no schema file and has no such option. `plan --out` has checked the keys by then.

The option checks keys only. To check a value, or to require a key, write a [lint rule](#checking-metadata-with-lint).


## Reading metadata

`pista parse` writes the keys and values in the `meta` field of each table, column and view. For the schema at the top of this page, the output is as follows, with most other fields left out:

```json
{
  "tables": {
    "public.users": {
      "schema": "public",
      "name": "users",
      "columns": [
        {
          "name": "id",
          "type": "bigint",
          "meta": {}
        },
        {
          "name": "email",
          "type": "text",
          "meta": {
            "pii": ""
          }
        },
        {
          "name": "display_name",
          "type": "text",
          "meta": {
            "note": "shown on the profile page",
            "pii": ""
          }
        },
        {
          "name": "created_at",
          "type": "timestamp with time zone",
          "meta": {}
        }
      ],
      "meta": {
        "owner": "team-a",
        "retention": "30d"
      }
    }
  },
  "views": {
    "public.daily_signups": {
      "schema": "public",
      "name": "daily_signups",
      "materialized": true,
      "meta": {
        "owner": "team-b"
      }
    }
  }
}
```

Tables and views are keyed by their qualified names, so a jq filter can pick out one object:

```bash
pista parse schema.sql | jq '.tables["public.users"].meta'
```

```json
{
  "owner": "team-a",
  "retention": "30d"
}
```

Columns are in the table's `columns` list:

```bash
pista parse schema.sql | jq '.tables["public.users"].columns[] | select(.meta | has("pii")) | .name'
```

```
"email"
"display_name"
```

An object without the directive has an empty `meta`. The keys of `meta` are sorted by name, not kept in the order they were written.

The metadata exists only in the schema files. A database does not store it, so `pista dump --json` writes an empty `meta` for every object, and `pista dump` does not write the directive.


## Exporting metadata

Other tools can take the metadata from `pista parse`. The examples below read the schema at the top of this page. To read a whole schema, pass every file: `pista parse schema/*.sql`. Each example uses the keys of `tables` and `views` as the names, since they are qualified and quoted as an identifier needs.

The owner of each table and view, one per line, for a review or a notification to the owning team. An object without `owner` is listed under `-`:

```bash
pista parse schema.sql | jq -r '[(.tables, .views) | to_entries[] | [.value.meta.owner // "-", .key]] | sort[] | @tsv'
```

```
team-a	public.users
team-b	public.daily_signups
```

The retention period of each table that has one, for a job that deletes old rows:

```bash
pista parse schema.sql | jq -r '.tables | to_entries[] | select(.value.meta | has("retention")) | [.key, .value.meta.retention] | @tsv'
```

```
public.users	30d
```

Every column as CSV, with whether it holds personal data and its comment, for a data catalog or a review of personal data:

```bash
pista parse schema.sql | jq -r '.tables | to_entries[] | .key as $t | .value.columns[] | [$t, .name, .type, (.meta | has("pii")), .comment] | @csv'
```

```
"public.users","id","bigint",false,
"public.users","email","text",true,
"public.users","display_name","text",true,
"public.users","created_at","timestamp with time zone",false,
```

A column without a comment has an empty last field.


## Checking metadata with lint

A lint rule reads `meta` like any other field. These rules require every table to name its owner, and every column marked `pii` to have a comment:

```yaml
rules:
  - name: require-owner
    on: table
    assert: '"owner" in table.meta'
    message: the table has no owner

  - name: pii-needs-comment
    on: column
    when: '"pii" in column.meta'
    assert: column.comment != null
    message: a pii column needs a comment
```

Against the schema at the top of this page, the second rule reports the two columns:

```
schema.sql:5:5: column public.users.email: pii-needs-comment: a pii column needs a comment
schema.sql:7:5: column public.users.display_name: pii-needs-comment: a pii column needs a comment
```

A rule can also compare a value. This one allows only known teams:

```yaml
rules:
  - name: known-owner
    on: table
    when: '"owner" in table.meta'
    assert: table.meta.owner in ["team-a", "team-b"]
    message: the owner is not a known team
```

A rule with `on: view` reads the metadata of a view or a materialized view:

```yaml
rules:
  - name: view-owner
    on: view
    assert: '"owner" in view.meta'
    message: the view has no owner
```

[`rules/meta/`](https://github.com/winebarrel/pistachio/tree/main/rules/meta) in the repository has rules like these to copy, including one that reports a key not on a list, to catch a misspelt key. See [Linting schema files](linting.md) for how to write and run rules.
