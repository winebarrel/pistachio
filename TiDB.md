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
- The bound of a partition cannot be read. `pg_class.relpartbound` is NULL,
  a query on `pg_partitioned_table` fails with `complete PostgreSQL partition
  definitions and bounds are not available`, and
  `pg_get_partition_constraintdef` does not exist. So `dump` writes a
  partition as an `INHERITS` child, which the server refuses as a syntax
  error, and `plan` does not see a changed bound. Creating and dropping a
  partition works. `--skip-partition-child` leaves the partitions out, for a
  schema whose partitions another tool creates.
- `ALTER TABLE ... ADD COLUMN` on a partitioned table that has partitions ->
  `ALTER TABLE on partitioned table "t" is not supported while it has
  partitions` (SQLSTATE 0A000).
- `char(n)` is stored as `varchar(n)`. The catalog reports `character
  varying(n)`, and a value is not padded. So a schema that writes `char(n)`
  plans `ALTER COLUMN ... SET DATA TYPE character(n)` on every run, also
  after an `apply`. Write `varchar(n)`, as `dump` does. pistachio does not
  treat the two as equal, since they are different types in PostgreSQL.
- `pg_depend` has no row for a foreign key. PostgreSQL records there that the
  foreign key depends on the index of the key it references. So `plan` does
  not refuse to drop a primary key or a unique constraint that a remaining
  foreign key references, as it does on PostgreSQL. The server refuses it at
  `apply` with `cannot drop constraint ... because other objects depend on
  it` (SQLSTATE 2BP01), after the statements before it have run. Remove the
  foreign key from the schema together with the key.
