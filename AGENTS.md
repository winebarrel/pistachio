# Repository guidelines for AI agents

## Project overview

Pistachio is a declarative schema management tool for PostgreSQL, written in Go. It parses desired schema definitions from SQL files and generates DDL diffs to bring the current database in line with the desired state.

## Design policy

`pista dump` output fed back as the desired schema must plan clean. A break in that round trip is a bug.

Drift that appears only with a desired schema written some other way is low priority, since matching what `dump` writes avoids it. `pg_dump` output is one such schema: a statement it writes that pistachio does not read needs no fix where `dump` writes the same thing another way.

Pistachio is not meant to be used as a library.

`CREATE EXTENSION`, `CREATE ROLE` and `GRANT` are out of scope. They sit at a different privilege layer, so manage them where the rest of the infrastructure is managed, Terraform for example.

`--pre-sql` running DDL that changes what the plan sees is not a case to design for. The plan is computed against the schema as it is.

Avoid normalization that makes the diff complex.

Do not emit DDL a change does not need, and never emit it implicitly. Low load on the database comes before a simple interface: a directive the user writes beats an inference.

New features are opt-in. Turning off a feature that is on by default is hard once users depend on it, so ship it behind a flag or a directive.

Do not chase corner cases. A rare input is not worth an implementation that is hard to follow, and the schemas people actually write come first.

Judge a bug by a concrete use case. A bug reached only through an operation users rarely perform is low priority, unless it loses data.

Do not coddle the user. Assume they know PostgreSQL and their own schema.

## Build & test

```sh
make build          # go build ./cmd/pista (outputs ./pista at the repo root)
make vet            # go vet ./...
make test           # go test -p 1 -v ./... $(TEST_OPTS)
make test-scenario  # CLI scenario tests (bash, requires PostgreSQL)
make test-fidelity  # restore fidelity check (bash, requires PostgreSQL and pg_dump)
make test-changelog # CHANGELOG.md merge driver test (bash, no database)
make test-dsql      # TestDSQL: replays the Aurora DSQL recording (no database)
make record-dsql    # records TestDSQL again and runs TestConformance against a live cluster (DSQL_HOST)
make test-dsql-scenario # CLI scenario tests on the aws-samples DSQL schemas (bash, live cluster, DSQL_HOST)
make test-dsql-proxy # the same scenarios against test/dsqlproxy in front of PostgreSQL 16 (bash, no cluster)
make check-dsql-recording # records TestDSQL through test/dsqlproxy and diffs it against the committed recording (bash, PostgreSQL 16)
make fuzz           # fuzz targets (no database; FUZZTIME per target, default 1m)
make lint           # golangci-lint run
make check-test-imports # fails when non-test code imports a package only the tests may use
make fix            # golangci-lint run --fix (auto-fix lint errors)
```

- Tests require a running PostgreSQL instance. `compose.yaml` publishes each version of the CI matrix on its own port (15 -> 5415, 16 -> 5416, 17 -> 5417, 18 -> 5418, 19 -> 5419), so several can run side by side; `PGPORT` (default 5415) selects which one every `psql`- and test-based target uses. The Makefile builds `TEST_PISTA_CONN_STR` from it; set that variable to point somewhere else entirely.
- Tests run with `-p 1` (sequential packages) because integration tests share a single database.
- The `plan`, `apply` and `dump` fixture cases run in parallel, each on a database of its own taken from a pool: `pista_test_1` to `pista_test_<GOMAXPROCS>`, created on the same server on first use and kept. The role needs `CREATEDB`. `-parallel 1` runs them one at a time.
- CI uploads the coverage profile of each test job as an artifact: `coverage-windows-apply`, `coverage-windows-plan`, `coverage-windows-rest`, `coverage-pg15` to `coverage-pg19` and `coverage-dsql`. Each holds `coverage.txt`. The Windows tests are split across three jobs, so each Windows profile covers only part of the tests. View it with `go tool cover -html=coverage.txt`. The `coverage` job merges them with `scripts/coverage-report.sh`, which ignores `cmd/gen-json-schema` and `test`, and fails below 88%. On main it publishes the merged report to the Pages of winebarrel/pistachio-coverage: https://winebarrel.github.io/pistachio-coverage/. To see the merged report of a run locally, download its `coverage-*` artifacts and run `scripts/coverage-report.sh OUTDIR coverage-*/coverage.txt`.
- `make test`, `make test-scenario` and `make test-fidelity` depend on `clean-schema`, so they wipe every extension and every user schema before running. The tests themselves reset only `public`, and a sample schema left over from `make schema` is otherwise still visible to them. `clean-schema` follows `PGHOST`/`PGUSER`/`PGPORT`, not `TEST_PISTA_CONN_STR`, so override `PGPORT` rather than the connection string.
- `TestDSQL` runs only with `TEST_PISTA_DSQL` set, so `make test` skips it and `make test-dsql` runs it; CI runs it in the `dsql` job. It replays `testdata/dsql/dsql.yaml` through pgstub, and the recording has to be made again with `make record-dsql` whenever a statement pistachio sends changes, catalog queries included. The other DSQL tests use local PostgreSQL and run under `make test`. The `dsql` job is a required check: without a cluster, leave it failing and say so in the pull request, and a maintainer records it again.
- `test/dsqlproxy` is a PostgreSQL wire protocol proxy that makes a local server answer the way DSQL does, following `DSQL.md`. `make test-dsql-proxy` runs the `test/dsql/` scenarios through it on a database `pista_dsql` of its own, and CI does so in the `dsql-proxy` job on PostgreSQL 16, the version DSQL speaks. The role it connects to the server with must be a superuser, since it writes to `pg_catalog.pg_index`; so must the role `make test` uses, which runs the proxy's own tests. TestDSQL recorded through the proxy must give `testdata/dsql/dsql.yaml` unchanged. `make check-dsql-recording` checks that, and CI runs it in the `dsql-recording` job; after `make record-dsql`, run it too and fix the proxy where the two differ. `TestConformance` in the proxy's tests holds the statements DSQL accepts and refuses, with their messages, and runs against the proxy under `make test` and against the cluster under `make record-dsql`; where the cluster answers differently, fix `DSQL.md`, the table and the proxy together.
- `make schema` and other `psql`-based targets rely on `PGHOST=localhost` / `PGUSER=postgres` / `PGPORT` (exported from the Makefile).
- The sample schema targets (`schema`, `sample-db-*`, `test-samples`, `clean-schema`, `reset-db`) live in `sample-db.mk`, which the Makefile includes. See `SAMPLE-DB-TESTS.md`.

## Project structure

- `cmd/pista/` - CLI entrypoint
- `cmd/command/` - CLI command implementations
- `parser/` - SQL parser (uses pg_query_go to parse and deparse PostgreSQL SQL)
- `catalog/` - Reads current schema state from PostgreSQL system catalogs (`pg_catalog`)
- `model/` - Data model structs (Table, Column, Constraint, ForeignKey, Index, Policy, View, Enum, Domain)
- `diff/` - Generates DDL diff between current and desired schemas
- `testdata/` - YAML-based test fixtures for multiple test suites, including integration and unit tests
- `test/scenario/` - CLI-level scenario tests (shell scripts that run `pista` CLI against sample schemas)
- `test/dsql/` - CLI scenario tests against a live Aurora DSQL cluster. Most download schemas from aws-samples/aurora-dsql-samples at a pinned commit, then build, change and drop them step by step, checking for drift after each. `cli.test.sh` covers the CLI paths the samples do not take: refusal at plan, `apply-from`, `dump --split` and `--dsql-no-wait-job`. `routine.test.sh` covers functions and procedures under `--manage-routine`. `make test-dsql-scenario` runs them on a live cluster, and `make test-dsql-proxy` and CI on test/dsqlproxy. `test/dsql/proxy/` is the command that serves the proxy.
- `test/dsqlproxy/` - the proxy `test/dsql/` runs against in place of a cluster. See the Build & test section.
- `test/testutil/` - Test helpers (DB connection, setup)
- `test/testutil/fuzzseed/` - the SQL seed corpus the fuzz targets start from. The targets themselves are `parser/fuzz_test.go` (parse arbitrary text, then render the result), `diff/fuzz_test.go` (a schema diffed against itself must need no DDL) and `format/fuzz_test.go` (formatting a formatted file changes nothing). None needs a database, and `make test` replays their seed corpus.
- `test/fidelity/` - restore fidelity check: applies `pista dump` output to an empty database and diffs `pg_dump` against the original
- `test/changelog/` - tests for `scripts/merge-changelog.sh`, the merge driver that `.github/workflows/changelog-merge.yml` runs when main's `CHANGELOG.md` changes. It merges main into every open pull request that changes `CHANGELOG.md` and conflicts nowhere else, and pushes when the driver's `CHANGELOG.md` differs from a text merge's: a conflict, or an entry a release would otherwise put under the released version.
- `docs/` - the documentation site, built with MkDocs and published to GitHub Pages. The Markdown is the source; `mkdocs build --strict` fails on a broken internal link. The social plugin draws a preview card per page, so a local build needs Cairo and Pango installed as well as `requirements-docs.txt`. `CHANGELOG.md` and `LIMITATIONS.md` stay at the repository root and are symlinked into `docs/about/`.

## Development workflow

1. Create a feature branch before starting implementation.
2. Write tests that assert the expected behavior first, confirm they fail, then implement the fix/feature.
3. Prefer simplicity; avoid complex implementations when a straightforward approach works.
4. After implementation:
   - Verify test cases are comprehensive (check for missing scenarios and edge cases).
   - Verify coverage has not decreased and cover any reachable paths that can be tested naturally (do not write unnatural tests for unreachable defensive code).
   - Consider whether similar issues exist elsewhere in the codebase.
   - Run `make lint` to check for lint errors.
   - Run `make schema` to load sample schema SQL files into the local database (requires `psql`, `curl`, and network access), then verify behavior with `pista plan` / `pista dump` against them.
   - Add a `CHANGELOG.md` entry under `## [Unreleased]` when the change is one a user of pista would notice, creating that section above the newest release if it is not there. The release fills in the version and date, and the link definitions at the bottom of the file; leave them alone. What they cannot see gets no entry: a sample database, a test or fixture, documentation, a dependency bump, or a refactor that leaves behavior alone.
5. Do not run tests in parallel (`make test` uses `-p 1`).

## Pull request labels

Give each pull request one label for the kind of change it is. The release pull request lists the pull requests it releases grouped by label, `feat`, `bug`, `refactor` and `test` first, and a pull request with no label goes under `other`.

- `feat` - a new feature, or a change to what pista does that is not a fix.
- `bug` - a fix for behavior that was wrong.
- `refactor` - a code change that leaves behavior alone.
- `test` - tests, fixtures or the test harness only.
- `documentation` - documentation only.

Leave a change to CI, the build or other repository tooling without a label. Do not add `release` or `dependencies`: the release workflow adds the first, and Renovate and Dependabot the second.

## Code conventions

- Package-level tests generally use external test packages (e.g., `package catalog_test`, `package model_test`). Use same-package tests only when access to unexported identifiers is required (e.g., `package diff`).
- Root-level integration tests use `package pistachio_test` where they can. Most reach an unexported identifier, or a helper that does, so they sit in `package pistachio` today.
- Test fixtures are YAML files in `testdata/`. Required fields vary by test suite: `apply` uses `init`/`desired`/`applied`, `plan` uses `init`/`desired`/`plan`/`error`, `dump` uses `init`/`dump`, and `parser` uses `input`/`expected`. The plan/apply/dump harnesses also accept optional fields, but **the set differs per suite** (the lists below are not interchangeable):
  - `dump`: `min_pg`, `omit_schema`, `manage_routine`, `skip_partition_child`, `explain`, `omit_partition_child_index`, `include`/`exclude`/`enable`/`disable`, `dump_pg16`/`dump_pg17`/`dump_pg18`. A `*_pg18` field also applies to every later version.
  - `plan`: `min_pg`/`max_pg`, `count`, `drop_policy`, `disallowed_drops`, `ignored`, `disable_index_concurrently`, `force_index_concurrently`, `drop_invalid_index`, `bulk_alter`, `not_null_via_check`, `not_null_via_not_valid`, `assume_validated`, `allow_meta_key`, `manage_routine`, `skip_partition_child`, `include`/`exclude`/`enable`/`disable`, `pre_sql`/`pre_sql_file`/`concurrently_pre_sql`/`concurrently_pre_sql_file`, `plan_rules`/`refused`.
  - `apply`: everything `plan` accepts other than `plan`/`error`, `max_pg`, `ignored` and `plan_rules`/`refused`, plus `applied_sql`, `skip_drift_check` and `applied_pg16`/`applied_pg17`/`applied_pg18`.
    Every `apply` case re-plans after the apply and requires no drift;
    `skip_drift_check` turns that off for a case that leaves drift on purpose.

  The authoritative list is the `planTestCase` / `applyTestCase` / `dumpTestCase` structs at the top of `plan_test.go` / `apply_test.go` / `dump_test.go`. Check the suite-specific struct when writing a new fixture.
- New plan/apply/dump tests should be added as YAML fixtures whenever the test is purely SQL-input -> SQL/dump-output. Reach for a Go test only when the scenario can't be expressed that way: connection or auth errors, transaction/Writer plumbing, file-IO failures, the `--execute*` features, multi-schema setups that need helpers like `setupSchemaDB`, or assertions that examine internal Go data structures (`Files()` map, `ObjectCount` methods, schema-map helpers, etc.). When the harness lacks a field for a behavior you want to assert in a fixture, prefer extending the `*TestCase` struct with one optional field (defaulting to nil/zero so existing fixtures are unaffected) over keeping the test in Go.
- `orderedmap.Map` is used throughout for deterministic iteration order of schema objects.
- An option that changes what the current-side schema a run reads looks like belongs in `ScopeOptions`. A plan file records that struct whole and `apply-from` reads the database with it, so an option that decides the read and sits elsewhere makes the state hash disagree between the plan and the apply. An option that only shapes the statements the diff writes does not belong there: the plan file holds those statements already.
- Let kong do what kong does. A flag's type, default, allowed values and the combinations it refuses go in its tag, not in code that reads the options back. Write that code only where the answer is not in the flags alone.
- CLI scenario tests live in `test/scenario/`. Each `*.test.sh` script loads an initial schema, then applies incremental changes step by step, verifying plan output and drift-free state at each step. Shared helpers are in `helper.sh`; test SQL data is in `test/scenario/testdata/<schema>/`.
- The restore fidelity check lives in `test/fidelity/`. It loads a schema, records `pg_dump -s`, applies `pista dump` to an empty database, and requires the second `pg_dump -s` to be identical. PostgreSQL supplies the expected output, so it catches what `dump` drops even when nobody wrote a fixture for it and the `plan` round trip agrees. Adding coverage means adding one `.sql` file under `schemas/`, holding only what pistachio manages; a construct it does not manage shows up as a diff and is a decision, not noise. It reaches the server through `PGHOST`/`PGUSER`/`PGPORT` alone, so `TEST_PISTA_CONN_STR` does not apply, and it resets and dumps `public` only, so a schema file lives in one schema. It needs a `pg_dump` at least as new as the server.

## Writing style

- Use ASCII characters only (no non-ASCII characters).
- Avoid exaggerated or roundabout expressions.
- Write simply and concisely, in plain, readable English.
- Write in prose.
- Model the documentation under `docs/` on the PostgreSQL reference manual: its tone, its structure and the way it states behavior.
- Every document in the repository, `README.md` included, is a technical document, not marketing. State what the tool does; do not sell it.
- In `CHANGELOG.md`, focus on the change in behavior rather than the change in implementation.
