package command_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/cmd/command"
)

const unformattedSQL = `create table public.items (id integer not null, name text);`

const formattedSQL = `create table public.items (
    id integer not null,
    name text
);
`

func writeSQLFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))

	return path
}

func TestFmt_Run(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", unformattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, formattedSQL, string(got))
	assert.Equal(t, path+"\n", buf.String())
}

func TestFmt_Run_AlreadyFormatted(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", formattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, formattedSQL, string(got))
	assert.Empty(t, buf.String())
}

func TestFmt_Run_KeepsFileMode(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not carry the Unix permission bits")
	}

	path := writeSQLFile(t, "schema.sql", unformattedSQL)
	require.NoError(t, os.Chmod(path, 0o600))

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	require.NoError(t, cmd.Run(&buf))

	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

// A symlink is formatted through to the file it points at, and stays a
// symlink, as does a link to that link. The links and the file sit in
// different directories, so the temporary file has to go next to the file.
// The file keeps its mode.
func TestFmt_Run_Symlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating a symlink needs a privilege on Windows")
	}

	target := writeSQLFile(t, "schema.sql", unformattedSQL)
	require.NoError(t, os.Chmod(target, 0o600))
	link := filepath.Join(t.TempDir(), "link.sql")
	require.NoError(t, os.Symlink(target, link))
	chain := filepath.Join(t.TempDir(), "chain.sql")
	require.NoError(t, os.Symlink(link, chain))

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{chain}}
	require.NoError(t, cmd.Run(&buf))

	for _, l := range []string{chain, link} {
		info, err := os.Lstat(l)
		require.NoError(t, err)
		assert.NotZero(t, info.Mode()&os.ModeSymlink, "%s must stay a link", l)
	}

	got, err := os.ReadFile(target)
	require.NoError(t, err)
	assert.Equal(t, formattedSQL, string(got))
	assert.Equal(t, chain+"\n", buf.String())

	info, err := os.Stat(target)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())
}

func TestFmt_Run_Check(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", unformattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, Check: true}
	err := cmd.Run(&buf)
	require.ErrorIs(t, err, command.ErrFormatDiff)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, unformattedSQL, string(got), "--check must not write the file")
	assert.Equal(t, path+"\n", buf.String())
}

func TestFmt_Run_CheckFormatted(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", formattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, Check: true}
	require.NoError(t, cmd.Run(&buf))
	assert.Empty(t, buf.String())
}

// A file that fails takes precedence over a file that is not formatted, so
// the error is not ErrFormatDiff and pista exits with 1 rather than 2.
func TestFmt_Run_CheckWithParseError(t *testing.T) {
	broken := "CREATE TABLE (;\n"
	path := writeSQLFile(t, "broken.sql", broken)
	unformatted := writeSQLFile(t, "unformatted.sql", unformattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path, unformatted}, Check: true}
	err := cmd.Run(&buf)
	require.Error(t, err)
	require.NotErrorIs(t, err, command.ErrFormatDiff)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, broken, string(got))

	got, err = os.ReadFile(unformatted)
	require.NoError(t, err)
	assert.Equal(t, unformattedSQL, string(got), "--check must not write the file")
}

const renamedSQL = `-- pista:renamed-from public.old_items
create table public.items (id integer not null,
    -- pista:renamed-from title

    name text);

-- pista:renamed-from old_idx
create index items_name_idx on public.items (name);
`

const strippedSQL = `create table public.items (
    id integer not null,

    name text
);

create index items_name_idx on public.items (name);
`

// --strip-renamed-from removes the directives and formats what is left.
func TestFmt_Run_StripRenamedFrom(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", renamedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, StripRenamedFrom: true}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, strippedSQL, string(got))
	assert.Equal(t, path+"\n", buf.String())
}

// A directive between two blank lines leaves them both, and formatting folds
// them into one.
func TestFmt_Run_StripRenamedFromBlankLines(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", formattedSQL+"\n-- pista:renamed-from old_idx\n\n"+
		"create index items_name_idx on public.items (name);\n")

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, StripRenamedFrom: true}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, formattedSQL+"\ncreate index items_name_idx on public.items (name);\n", string(got))
}

// A file that holds nothing but directives ends up empty.
func TestFmt_Run_StripRenamedFromOnly(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", "-- pista:renamed-from old_items\n")

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, StripRenamedFrom: true}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Equal(t, path+"\n", buf.String())
}

// Without the flag, the directives stay.
func TestFmt_Run_KeepsRenamedFrom(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", "-- pista:renamed-from old_items\n"+formattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "-- pista:renamed-from old_items\n"+formattedSQL, string(got))
	assert.Empty(t, buf.String())
}

// With --check, a formatted file that still has a directive is reported and
// left as it was.
func TestFmt_Run_CheckStripRenamedFrom(t *testing.T) {
	content := "-- pista:renamed-from old_items\n" + formattedSQL
	path := writeSQLFile(t, "schema.sql", content)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, Check: true, StripRenamedFrom: true}
	err := cmd.Run(&buf)
	require.ErrorIs(t, err, command.ErrFormatDiff)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, content, string(got))
	assert.Equal(t, path+"\n", buf.String())
}

// A file that does not scan is reported and left as it was.
func TestFmt_Run_StripRenamedFromScanError(t *testing.T) {
	broken := "-- pista:renamed-from old_items\nSELECT 'abc\n"
	path := writeSQLFile(t, "broken.sql", broken)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, StripRenamedFrom: true}
	err := cmd.Run(&buf)
	require.Error(t, err)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, broken, string(got))
	assert.Empty(t, buf.String())
}

func TestFmt_Run_ParseErrorLeavesFile(t *testing.T) {
	broken := "CREATE TABLE (;\n"
	path := writeSQLFile(t, "broken.sql", broken)
	ok := writeSQLFile(t, "ok.sql", unformattedSQL)

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path, ok}}
	err := cmd.Run(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, broken, string(got), "a file that cannot be parsed is left as it was")

	// The files after it are still formatted.
	rest, err := os.ReadFile(ok)
	require.NoError(t, err)
	assert.Equal(t, formattedSQL, string(rest))
}

func TestFmt_Run_SeveralFiles(t *testing.T) {
	dir := t.TempDir()
	one := filepath.Join(dir, "one.sql")
	two := filepath.Join(dir, "two.sql")
	empty := filepath.Join(dir, "empty.sql")
	require.NoError(t, os.WriteFile(one, []byte(unformattedSQL), 0o644))
	require.NoError(t, os.WriteFile(two, []byte(formattedSQL), 0o644))
	require.NoError(t, os.WriteFile(empty, nil, 0o644))

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{one, two, empty}}
	require.NoError(t, cmd.Run(&buf))

	// Only the file that changed is named.
	assert.Equal(t, one+"\n", buf.String())

	got, err := os.ReadFile(empty)
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestFmt_Run_UnwritableDir(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a read-only directory does not stop a write on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "schema.sql")
	require.NoError(t, os.WriteFile(path, []byte(unformattedSQL), 0o644))
	require.NoError(t, os.Chmod(dir, 0o500))
	t.Cleanup(func() { os.Chmod(dir, 0o700) }) //nolint:errcheck

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	err := cmd.Run(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, unformattedSQL, string(got), "the file is left as it was")
}

func TestFmt_Run_UnreadableFile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not carry the Unix permission bits")
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads a file with no permission bits")
	}

	path := writeSQLFile(t, "schema.sql", unformattedSQL)
	require.NoError(t, os.Chmod(path, 0o000))

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}}
	err := cmd.Run(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")
}

// A directory resolves like a file but cannot be read, so it fails as one
// file rather than aborting the run. Unlike an unreadable file, this holds
// under root too.
func TestFmt_Run_Directory(t *testing.T) {
	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{t.TempDir()}}
	err := cmd.Run(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")
}

func TestFmt_Run_MissingFile(t *testing.T) {
	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{filepath.Join(t.TempDir(), "nope.sql")}}
	err := cmd.Run(&buf)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to format 1 file(s)")
}

// --dsql-strip-async removes ASYNC from a schema written for Aurora DSQL and
// formats what is left. Without it, the file does not parse.
func TestFmt_Run_DSQLStripAsync(t *testing.T) {
	async := "create table public.items (id integer not null, name text);\n\ncreate unique index async items_name_idx on public.items (name);\n"
	path := writeSQLFile(t, "schema.sql", async)

	var buf bytes.Buffer
	require.Error(t, (&command.Fmt{Files: []string{path}}).Run(&buf))

	buf.Reset()
	cmd := &command.Fmt{Files: []string{path}, DSQLStripAsync: true}
	require.NoError(t, cmd.Run(&buf))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, "create table public.items (\n    id integer not null,\n    name text\n);\n\ncreate unique index items_name_idx on public.items (name);\n", string(got))
	assert.Equal(t, path+"\n", buf.String())
}

// --align applies to the files written in place, to --check and to --split.
func TestFmt_Run_Align(t *testing.T) {
	const aligned = "create table public.items (\n    id   integer not null,\n    name text\n);\n"
	path := writeSQLFile(t, "schema.sql", formattedSQL)

	var buf bytes.Buffer
	require.ErrorIs(t, (&command.Fmt{Files: []string{path}, Align: true, Check: true}).Run(&buf), command.ErrFormatDiff)

	dir := t.TempDir()
	require.NoError(t, (&command.Fmt{Files: []string{path}, Align: true, Split: dir}).Run(&buf))
	got, err := os.ReadFile(filepath.Join(dir, "public.items.sql"))
	require.NoError(t, err)
	assert.Equal(t, aligned, string(got))

	require.NoError(t, (&command.Fmt{Files: []string{path}, Align: true}).Run(&buf))
	got, err = os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, aligned, string(got))

	require.NoError(t, (&command.Fmt{Files: []string{path}, Align: true, Check: true}).Run(&buf))
}

func TestFmt_Run_Split(t *testing.T) {
	src := "-- pista:renamed-from old_items\ncreate table items (id integer not null, name text);\ncreate unique index async items_name_idx on items (name);\ncreate table s.tags (id integer);\n"
	path := writeSQLFile(t, "schema.sql", src)
	dir := filepath.Join(t.TempDir(), "out")

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, Split: dir, StripRenamedFrom: true, DSQLStripAsync: true}
	require.NoError(t, cmd.Run(&buf))

	items, err := os.ReadFile(filepath.Join(dir, "items.sql"))
	require.NoError(t, err)
	assert.Equal(t, "create table items (\n    id integer not null,\n    name text\n);\n\ncreate unique index items_name_idx on items (name);\n", string(items))

	tags, err := os.ReadFile(filepath.Join(dir, "s.tags.sql"))
	require.NoError(t, err)
	assert.Equal(t, "create table s.tags (\n    id integer\n);\n", string(tags))

	assert.Equal(t, filepath.Join(dir, "items.sql")+"\n"+filepath.Join(dir, "s.tags.sql")+"\n", buf.String())

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, src, string(got), "the input is left as it is")
}

// A quoted PostgreSQL identifier may contain a slash, but --split must not
// turn it into a path beneath the output directory.
func TestFmt_Run_SplitRejectsIdentifierWithSlash(t *testing.T) {
	src := "create table \"subdir/items\" (id integer);\n"
	path := writeSQLFile(t, "schema.sql", src)
	dir := filepath.Join(t.TempDir(), "out")

	var buf bytes.Buffer
	cmd := &command.Fmt{Files: []string{path}, Split: dir}
	err := cmd.Run(&buf)
	require.ErrorContains(t, err, "unsafe name")
	assert.Empty(t, buf.String())

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	assert.Empty(t, entries)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	assert.Equal(t, src, string(got))
}

func TestFmt_Run_SplitMissingFile(t *testing.T) {
	cmd := &command.Fmt{Files: []string{filepath.Join(t.TempDir(), "missing.sql")}, Split: t.TempDir()}
	require.ErrorContains(t, cmd.Run(&bytes.Buffer{}), "failed to read SQL file")
}

func TestFmt_Run_SplitStripRenamedFromError(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", "create table t (id integer); 'unterminated\n")
	cmd := &command.Fmt{Files: []string{path}, Split: t.TempDir(), StripRenamedFrom: true}
	require.ErrorContains(t, cmd.Run(&bytes.Buffer{}), path+":")
}

func TestFmt_Run_SplitNoObject(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", "set search_path = x;\n")
	dir := filepath.Join(t.TempDir(), "out")
	cmd := &command.Fmt{Files: []string{path}, Split: dir}
	require.ErrorContains(t, cmd.Run(&bytes.Buffer{}), "statement belongs to no object")

	_, err := os.Stat(dir)
	assert.True(t, os.IsNotExist(err), "nothing is written")
}

func TestFmt_Run_SplitUnwritableDir(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", "create table t (id integer);\n")
	file := writeSQLFile(t, "file", "")
	cmd := &command.Fmt{Files: []string{path}, Split: filepath.Join(file, "out")}
	require.ErrorContains(t, cmd.Run(&bytes.Buffer{}), "failed to create directory")
}

// - reads standard input and writes the formatted SQL to standard output,
// whether it changed or not.
func TestFmt_Run_Stdin(t *testing.T) {
	for _, in := range []string{unformattedSQL, formattedSQL} {
		var buf bytes.Buffer
		cmd := &command.Fmt{Files: []string{"-"}, Stdin: strings.NewReader(in)}
		require.NoError(t, cmd.Run(&buf))
		assert.Equal(t, formattedSQL, buf.String())
	}
}

func TestFmt_Run_StdinOptions(t *testing.T) {
	var buf bytes.Buffer
	cmd := &command.Fmt{
		Files:            []string{"-"},
		Align:            true,
		StripRenamedFrom: true,
		DSQLStripAsync:   true,
		Stdin: strings.NewReader("create table public.items (\n-- pista:renamed-from old_id\nid integer, name text);\n" +
			"create index async items_name_idx on public.items (name);\n"),
	}
	require.NoError(t, cmd.Run(&buf))
	assert.Equal(t, "create table public.items (\n    id   integer,\n    name text\n);\n"+
		"create index items_name_idx on public.items (name);\n", buf.String())
}

// With --check, - is reported like a file, and the SQL is not written.
func TestFmt_Run_StdinCheck(t *testing.T) {
	var buf bytes.Buffer
	err := (&command.Fmt{Files: []string{"-"}, Check: true, Stdin: strings.NewReader(unformattedSQL)}).Run(&buf)
	require.ErrorIs(t, err, command.ErrFormatDiff)
	assert.Equal(t, "-\n", buf.String())

	buf.Reset()
	require.NoError(t, (&command.Fmt{Files: []string{"-"}, Check: true, Stdin: strings.NewReader(formattedSQL)}).Run(&buf))
	assert.Empty(t, buf.String())
}

// Input that does not parse is an error, and nothing is written, so an editor
// keeps its buffer.
func TestFmt_Run_StdinParseError(t *testing.T) {
	var buf bytes.Buffer
	err := (&command.Fmt{Files: []string{"-"}, Stdin: strings.NewReader("CREATE TABLE (;\n")}).Run(&buf)
	require.Error(t, err)
	require.NotErrorIs(t, err, command.ErrFormatDiff)
	assert.Empty(t, buf.String())
}

func TestFmt_Run_StdinReadError(t *testing.T) {
	var buf bytes.Buffer
	err := (&command.Fmt{Files: []string{"-"}, Stdin: iotest.ErrReader(errors.New("boom"))}).Run(&buf)
	require.ErrorContains(t, err, "boom")
	assert.Empty(t, buf.String())
}

// A failed write of the formatted SQL, such as to a closed pipe, is an error.
func TestFmt_Run_StdinWriteError(t *testing.T) {
	err := (&command.Fmt{Files: []string{"-"}, Stdin: strings.NewReader(unformattedSQL)}).Run(errWriter{})
	require.ErrorContains(t, err, "broken pipe")
}

func TestFmt_Run_StdinErrors(t *testing.T) {
	path := writeSQLFile(t, "schema.sql", formattedSQL)

	var buf bytes.Buffer
	err := (&command.Fmt{Files: []string{"-", path}, Stdin: strings.NewReader(formattedSQL)}).Run(&buf)
	require.EqualError(t, err, "- cannot be combined with other files")

	err = (&command.Fmt{Files: []string{"-"}, Split: t.TempDir(), Stdin: strings.NewReader(formattedSQL)}).Run(&buf)
	require.EqualError(t, err, "--split cannot read standard input")
	assert.Empty(t, buf.String())
}
