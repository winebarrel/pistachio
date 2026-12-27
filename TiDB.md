# TiDB Cloud with PostgreSQL compatibility

This file records what a live TiDB Cloud cluster answered, so that a report
about it starts from evidence.

The findings were verified on 2026-12-27 against TiDB Cloud Starter
(`server_version` 17.0, build 20261220-cd40ca5).

- A range partition key must be `timestamp` or `timestamptz`. `PARTITION BY
  RANGE` on an `integer` column -> `RANGE partitioning currently requires a
  timestamp or timestamptz key` (SQLSTATE 0A000). A `timestamptz` key works.
  This is a limit of the server, and pistachio does not check for it: `plan`
  prints the statement and `apply` fails on it.
