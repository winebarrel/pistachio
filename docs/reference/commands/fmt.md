# pista fmt

Format schema SQL files in place.

## Synopsis

```
pista fmt [option...] file...
pista fmt [option...] -
pista fmt --split=dir [option...] file...
```

## Description

`pista fmt` rewrites each file in place and prints the names of the files that changed. No database is read.

Without `--strip-renamed-from` and `--dsql-strip-async`, only the whitespace between the tokens changes. A quoted identifier loses its quotes when it means the same without them. A file that does not parse is reported and left unchanged. A file whose result would not have the same tokens as the input is also reported and left unchanged. The other files are still formatted. See [Formatting schema files](../../guides/formatting.md) for the layout rules.

`pista dump` writes its output through the same formatter, so a dump needs no formatting. With `--align`, pass it to both commands.

With `-` in place of the files, `pista fmt` reads the SQL from standard input and writes the formatted SQL to standard output, whether it changed or not. An editor can run it this way to format a buffer. With `--check`, it writes `-` instead when the input is not formatted. Input that does not parse is an error, and nothing is written to standard output. `-` cannot be combined with other files or with `--split`.

With `--split`, the input files are not changed. The statements are written to one file per object, each file formatted. A statement goes to the file of the object it defines or changes: `CREATE INDEX`, `ALTER TABLE`, `CREATE TRIGGER`, `CREATE POLICY` and `COMMENT ON` a column, a constraint, a trigger or a policy go to the file of their table, and `ALTER SEQUENCE` to the file of its sequence. `COMMENT ON INDEX` and `ALTER INDEX` go to the file of the table that the index is created on in the input. A statement keeps the comments and directives written before it, and a comment on the line of its semicolon. Overloaded routines share one file. The statements in a file are in the order of the input. A statement that belongs to no object, `SET` or `CREATE EXTENSION` for example, is an error, and so is a file that holds only comments. Then no file is written.

## Options

The [general options](index.md#general-options) apply as well.

`--check`
:   Write nothing. Report the files that are not formatted. Exit with 2 when there is at least one such file and no file failed. The environment variable is `PISTA_FMT_CHECK`.

`--align`
:   Align the column types in each `CREATE TABLE` and `CREATE TYPE ... AS (...)`, and the comments at the end of the column lines and of the label lines in each `CREATE TYPE ... AS ENUM (...)`. The environment variable is `PISTA_ALIGN`. See [Aligning columns](../../guides/formatting.md#aligning-columns).

`--split=`*dir*
:   Write one file per object into *dir* instead of formatting the files in place. This covers each table, view, enum, domain, composite type, sequence and routine. The files are named the way [`pista dump --split`](dump.md) names them, and a file that exists is overwritten. Names that collide are the exception. Overloaded routines share one file, and when a routine and a relation have the same name, the one that comes first in the input gets the name without a suffix. An object whose name is not qualified with a schema gets a file named `<name>.sql`, and is a different object from one that a qualified name gives, even when the schema would be the same. Standard output receives the path of each file written. This option cannot be used with `--check`, and cannot be set from the config file. The config file key `split` applies to `pista dump` only.

`--strip-renamed-from`
:   Remove every `-- pista:renamed-from` and `--< pista:renamed-from` directive, then format the file. A `-- pista:renamed-from` directive is removed only when it is on a line of its own, and its line goes with it. A `--< pista:renamed-from` directive is removed with the spaces before it, and the code on its line stays. Use this after the renames are applied. This option cannot be set from the config file.

`--dsql-strip-async`
:   Remove `ASYNC` from each `CREATE INDEX ASYNC` and `CREATE UNIQUE INDEX ASYNC`, then format the file. Amazon Aurora DSQL takes `ASYNC`, and PostgreSQL does not. The environment variable is `PISTA_DSQL_STRIP_ASYNC`. See [Aurora DSQL](../../guides/aurora-dsql.md).

## Exit status

The exit status is 0 when every file was formatted. With `--check`, it is 0 when every file was already formatted. It is 1 when a file could not be parsed or written, a statement belongs to no object under `--split`, or `-` is combined with other files or `--split`, and 80 on a usage error. With `--check`, it is 2 when a file is not formatted and no file failed.

## Environment

`PISTA_FMT_CHECK`, `PISTA_ALIGN` and `PISTA_DSQL_STRIP_ASYNC` are described above. `PISTA_CONFIG` and `PISTA_PAGER` are described under [Commands](index.md#environment).

## Examples

Format a directory, and check it in CI:

```bash
pista fmt schema/*.sql
pista fmt --check schema/*.sql
echo $?  # 0: formatted, 2: not formatted, 1: error
```

Split one schema file into one file per object:

```bash
pista fmt --split schema/ schema.sql
```

Format standard input, as an editor does:

```bash
pista fmt - < schema.sql
```

Remove the rename directives after the renames are applied:

```bash
pista fmt --strip-renamed-from schema/*.sql
```

## See also

[`pista dump`](dump.md), [Formatting schema files](../../guides/formatting.md)
