# Plan rules

These are rules for [`--plan-rules`](https://winebarrel.github.io/pistachio/guides/plan-rules/) of `pista plan`, `apply` and `diff`. They check the statements of a plan, not the objects in schema files, so `pista lint` does not take them. pistachio does not load them by itself. Copy the files you want into your repository and change them there.

| File | Rule | Checks |
|---|---|---|
| `indexes.yml` | `no-redefine-index` | No index is dropped and created again under the same name. An index that `-- pista:replaces` replaces is allowed. |
| | `no-drop-index` | No index is dropped. This rule is commented out. |

Copy the files into a directory of their own, such as `lint/plan/`, and run the check:

```sh
pista plan --plan-rules lint/plan/ schema.sql
```

The exit status is 3 when a statement breaks a rule.
