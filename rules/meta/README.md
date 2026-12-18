# meta lint rules

These are rules for [`pista lint`](https://winebarrel.github.io/pistachio/reference/commands/lint/). pistachio does not load them by itself. Copy the files you want into your repository and change them there.

The rules read the keys and values that [`-- pista:meta`](https://winebarrel.github.io/pistachio/guides/metadata/) attaches to tables, columns and views. They assume these keys:

| Key | On | Meaning |
|---|---|---|
| `owner` | tables, views | The team that owns the object. |
| `retention` | tables | How long rows are kept: a number followed by `d`, `w`, `m` or `y`, such as `30d`. |
| `pii` | columns | The column holds personal data. It takes no value. |
| `note` | tables, columns, views | Free text for the reader. |

If your schema uses other keys, change the lists in `keys.yml` and the keys the other rules read.

| File | Rule | Checks |
|---|---|---|
| `keys.yml` | `known-table-key` | Every meta key of a table is on the list in the rule. |
| | `known-column-key` | Every meta key of a column is on the list in the rule. |
| | `known-view-key` | Every meta key of a view or a materialized view is on the list in the rule. |
| | `retention-format` | `retention` is a number followed by `d`, `w`, `m` or `y`. |
| `owner.yml` | `require-owner` | Every table has `owner`. A partition is skipped, since it belongs to its partitioned table. |
| | `require-view-owner` | Every view and materialized view has `owner`. |
| `pii.yml` | `pii-needs-comment` | A column with `pii` has a comment. |
| | `pii-needs-retention` | A table with a `pii` column has `retention`. |

## Usage

1. Copy the files into a directory of your repository, such as `lint/`.
2. Delete the rules you do not want, and change the others to fit your schema.
3. Run the check:

   ```sh
   pista lint -r lint/ schema/*.sql
   ```

   The exit status is 2 when an object breaks a rule.

For example, this schema passes every rule:

```sql
-- pista:meta owner=team-a retention=1y
CREATE TABLE public.users (
    id bigint NOT NULL,
    -- pista:meta pii
    email text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);

COMMENT ON COLUMN public.users.email IS 'login address';
```

To skip one object, write `-- pista:lint-ignore <rule>` before it:

```sql
-- pista:lint-ignore require-owner -- shared by every team
CREATE TABLE public.settings (key text NOT NULL, value text NOT NULL);
```

You can use these rules with those in [`../pgwiki/`](../pgwiki/) and [`../gitlab/`](../gitlab/). The rule names do not overlap.

[Linting schema files](https://winebarrel.github.io/pistachio/guides/linting/) describes the rule format.
