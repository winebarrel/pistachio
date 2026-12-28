# Environment variables

Every variable stands for one option and takes the same value as the option. The option overrides the variable. The two are not merged. A command-line flag overrides an environment variable. An environment variable overrides the config file. The config file overrides the default.

These options have no variable:

- `--schema-map`
- `--split`
- `--omit-schema`
- `--force`
- `--strip-renamed-from`
- `--pager`

`PISTA_PAGER` contains the pager command. It does not stand for the `--pager` flag.

| Variable | Option | Commands |
|---|---|---|
| `PISTA_CONFIG` | `--config` | all |
| `PISTA_PAGER` | the pager command (see [Paging long output](configuration.md#paging-long-output)) | all |
| `PISTA_CONN_STR` | `--conn-string` | plan, apply, apply-from, dump |
| `PISTA_DBNAME` | `--dbname` | plan, apply, apply-from, dump |
| `PISTA_PASSWORD` | `--password` | plan, apply, apply-from, dump |
| `PISTA_SCHEMAS` | `--schemas` | plan, apply, dump, diff, parse, lint |
| `PISTA_SEARCH_PATH` | `--search-path` | plan, apply, dump |
| `PISTA_ENGINE` | `--engine` | plan, apply, dump |
| `PISTA_INCLUDE` | `--include` | plan, apply, dump, diff |
| `PISTA_EXCLUDE` | `--exclude` | plan, apply, dump, diff |
| `PISTA_ENABLE` | `--enable` | plan, apply, dump, diff |
| `PISTA_DISABLE` | `--disable` | plan, apply, dump, diff |
| `PISTA_MANAGE_ROUTINE` | `--manage-routine` | plan, apply, dump, diff |
| `PISTA_MANAGE_STORAGE_PARAM` | `--manage-storage-param` | plan, apply, dump, diff |
| `PISTA_SKIP_PARTITION_CHILD` | `--skip-partition-child` | plan, apply, dump, diff |
| `PISTA_ALLOW_DROP` | `--allow-drop` | plan, apply, diff |
| `PISTA_PRE_SQL` | `--pre-sql` | plan, apply |
| `PISTA_PRE_SQL_FILE` | `--pre-sql-file` | plan, apply |
| `PISTA_CONCURRENTLY_PRE_SQL` | `--concurrently-pre-sql` | plan, apply |
| `PISTA_CONCURRENTLY_PRE_SQL_FILE` | `--concurrently-pre-sql-file` | plan, apply |
| `PISTA_DISABLE_INDEX_CONCURRENTLY` | `--disable-index-concurrently` | plan, apply, diff |
| `PISTA_FORCE_INDEX_CONCURRENTLY` | `--force-index-concurrently` | plan, apply, diff |
| `PISTA_CREATE_INDEX_BEFORE_DROP` | `--create-index-before-drop` | plan, apply, diff |
| `PISTA_DROP_INVALID_INDEX` | `--drop-invalid-index` | plan, apply |
| `PISTA_BULK_ALTER` | `--bulk-alter` | plan, apply, diff |
| `PISTA_NOT_NULL_VIA_CHECK` | `--not-null-via-check` | plan, apply, diff |
| `PISTA_NOT_NULL_VIA_NOT_VALID` | `--not-null-via-not-valid` | plan, apply, diff |
| `PISTA_ASSUME_VALIDATED` | `--assume-validated` | plan, apply, diff |
| `PISTA_EVALUATE_LITERALS` | `--evaluate-literals` | plan, apply |
| `PISTA_ALLOW_META_KEY` | `--allow-meta-key` | plan, apply, diff, parse, lint |
| `PISTA_NO_READ_ONLY` | `--no-read-only` | plan, dump |
| `PISTA_EXPLAIN` | `--explain` | plan, diff |
| `PISTA_REFUSE_HAZARD` | `--refuse-hazard` | plan, apply |
| `PISTA_PLAN_RULES` | `--plan-rules` | plan, apply, diff |
| `PISTA_OUT` | `--out` | plan |
| `PISTA_CHECK` | `--check` | plan, diff |
| `PISTA_GIT` | `--git` | diff |
| `PISTA_WITH_TX` | `--with-tx` | apply, apply-from |
| `PISTA_TRY_TX` | `--try-tx` | apply, apply-from |
| `PISTA_TIMING` | `--timing` | apply, apply-from |
| `PISTA_EXCLUSIVE` | `--exclusive` | apply, apply-from |
| `PISTA_EXCLUSIVE_WAIT` | `--exclusive-wait` | apply, apply-from |
| `PISTA_DSQL_NO_WAIT_JOB` | `--dsql-no-wait-job` | apply, apply-from |
| `PISTA_LOCK_TIMEOUT` | `--lock-timeout` | apply, apply-from |
| `PISTA_LOCK_RETRIES` | `--lock-retries` | apply, apply-from |
| `PISTA_LOCK_RETRY_DELAY` | `--lock-retry-delay` | apply, apply-from |
| `PISTA_STATEMENT_TIMEOUT` | `--statement-timeout` | apply, apply-from |
| `PISTA_NO_FORMAT` | `--no-format` | dump |
| `PISTA_ALIGN` | `--align` | dump, fmt |
| `PISTA_DUMP_JSON` | `--json` | dump |
| `PISTA_DUMP_EXPLAIN` | `--explain` | dump |
| `PISTA_DUMP_OMIT_PARTITION_CHILD_INDEX` | `--omit-partition-child-index` | dump |
| `PISTA_FMT_CHECK` | `--check` | fmt |
| `PISTA_DSQL_STRIP_ASYNC` | `--dsql-strip-async` | fmt |
| `PISTA_LINT_RULES` | `--rules` | lint |

Each option is described on its command's page under [Commands](commands/index.md).
