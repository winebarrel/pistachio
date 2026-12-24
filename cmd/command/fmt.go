package command

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/winebarrel/pistachio"
	"github.com/winebarrel/pistachio/dsql"
	"github.com/winebarrel/pistachio/format"
	"github.com/winebarrel/pistachio/parser"
)

// ErrFormatDiff is returned by Fmt.Run when --check is set and a file is not
// formatted. main maps it to exit code 2, the same as plan --check.
var ErrFormatDiff = errors.New("files need formatting")

// stdinName is the file name that stands for standard input.
const stdinName = "-"

type Fmt struct {
	Files []string `arg:"" help:"Path to the schema SQL file(s). - reads standard input and writes the result to standard output."`
	Check bool     `xor:"check-split" env:"PISTA_FMT_CHECK" help:"Report the files that are not formatted instead of writing them. Exits with code 2 when there are any."`
	// Split writes the files the way dump --split does, without a database.
	// The input files are left as they are. The config file key of the same
	// name is dump's: set here, it would split every pista fmt.
	Split string `type:"path" xor:"check-split" noconfig:"" help:"Write each table/view/enum/domain/composite type/sequence/routine, with the statements that change it, as a separate file in the specified directory. The input files are not changed."`
	Align bool   `env:"PISTA_ALIGN" help:"Align the column types, and the comments at the end of the column and enum label lines."`
	// StripRenamedFrom is for the cleanup after a rename has been applied.
	StripRenamedFrom bool `noconfig:"" help:"Remove every -- pista:renamed-from directive."`
	// DSQLStripAsync turns a schema written for Aurora DSQL into one
	// pistachio reads.
	DSQLStripAsync bool `env:"PISTA_DSQL_STRIP_ASYNC" help:"Remove ASYNC from CREATE INDEX ASYNC, which Aurora DSQL takes and PostgreSQL does not."`
	// Stdin is what - reads. It is os.Stdin when nil.
	Stdin io.Reader `kong:"-"`
}

func (cmd *Fmt) Run(w io.Writer) error {
	// The formatted SQL takes standard output, so - stands alone. kong cannot
	// say this in a tag: - is a value of Files, not a flag.
	if slices.Contains(cmd.Files, stdinName) {
		if len(cmd.Files) > 1 {
			return errors.New("- cannot be combined with other files")
		}
		if cmd.Split != "" {
			return errors.New("--split cannot read standard input")
		}
		return cmd.formatStdin(w)
	}
	if cmd.Split != "" {
		return cmd.split(w)
	}

	var failed, diff int

	for _, path := range cmd.Files {
		changed, err := cmd.formatFile(path, w)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pista: %s: %s\n", path, err) //nolint:errcheck
			failed++
			continue
		}
		if changed {
			diff++
		}
	}

	if failed > 0 {
		return fmt.Errorf("failed to format %d file(s)", failed)
	}

	if cmd.Check && diff > 0 {
		return ErrFormatDiff
	}

	return nil
}

// formatFile reports whether path was not formatted already. The file is
// rewritten unless --check is set, and its name is printed either way; a file
// that is already formatted is left alone and says nothing.
//
// A symlink is resolved once, up front, and the file it points at is what is
// read and written. Renaming over the link itself would replace it with a
// plain file and leave the file it pointed at as it was, and resolving after
// the read would let a link retargeted in between carry one file's text onto
// another.
func (cmd *Fmt) formatFile(path string, w io.Writer) (bool, error) {
	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false, err
	}

	src, err := os.ReadFile(target)
	if err != nil {
		return false, err
	}

	out, err := cmd.formatSQL(string(src))
	if err != nil {
		return false, err
	}

	if out == string(src) {
		return false, nil
	}

	if !cmd.Check {
		info, err := os.Stat(target)
		if err != nil {
			return false, err
		}
		if err := writeFileAtomic(target, out, info.Mode().Perm()); err != nil {
			return false, err
		}
	}

	fmt.Fprintln(w, path) //nolint:errcheck

	return true, nil
}

// formatStdin formats standard input. The result goes to w whether it
// changed or not, so an editor can replace its buffer with it. With --check,
// - is reported the way a file is, and the SQL is not written.
func (cmd *Fmt) formatStdin(w io.Writer) error {
	r := cmd.Stdin
	if r == nil {
		r = os.Stdin
	}

	src, err := io.ReadAll(r)
	if err != nil {
		return err
	}

	out, err := cmd.formatSQL(string(src))
	if err != nil {
		return err
	}

	if cmd.Check {
		if out == string(src) {
			return nil
		}
		fmt.Fprintln(w, stdinName) //nolint:errcheck
		return ErrFormatDiff
	}

	_, err = io.WriteString(w, out)
	return err
}

// formatSQL applies the changes the flags ask for, then lays the SQL out.
func (cmd *Fmt) formatSQL(sql string) (string, error) {
	in, err := cmd.prepare(sql)
	if err != nil {
		return "", err
	}

	return format.Format(in, format.Options{Align: cmd.Align})
}

// prepare applies the changes the flags ask for before the SQL is laid out.
func (cmd *Fmt) prepare(sql string) (string, error) {
	if cmd.DSQLStripAsync {
		sql = dsql.StripAsync(sql)
	}
	if cmd.StripRenamedFrom {
		return format.StripRenamedFrom(sql)
	}
	return sql, nil
}

// split writes one file per object into the --split directory and prints
// the path of each.
func (cmd *Fmt) split(w io.Writer) error {
	sources, err := parser.ReadSQLFiles(cmd.Files)
	if err != nil {
		return err
	}

	for i := range sources {
		if sources[i].SQL, err = cmd.prepare(sources[i].SQL); err != nil {
			return fmt.Errorf("%s: %w", sources[i].Name, err)
		}
	}

	files, err := pistachio.SplitSources(sources, format.Options{Align: cmd.Align})
	if err != nil {
		return err
	}

	if err := os.MkdirAll(cmd.Split, 0o755); err != nil {
		return fmt.Errorf("failed to create directory: %w", err)
	}

	if _, err := writeDumpFiles(cmd.Split, files); err != nil {
		return err
	}

	for _, name := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintln(w, filepath.Join(cmd.Split, name)) //nolint:errcheck
	}

	return nil
}

// writeFileAtomic writes content next to path and renames it over path, so a
// failure partway through leaves the original file as it was. The checks run
// in order: a rename that follows a failed write would put a half-written file
// where the original was. The rename replaces the name, not the inode, so a
// hard link to the file keeps the old content; the atomicity and the other
// names cannot both be kept.
func writeFileAtomic(path, content string, perm os.FileMode) error {
	dir, base := filepath.Dir(path), filepath.Base(path)

	tmp, err := os.CreateTemp(dir, base+".pista-*")
	if err != nil {
		return err
	}
	name := tmp.Name()

	defer func() {
		tmp.Close()     //nolint:errcheck
		os.Remove(name) //nolint:errcheck
	}()

	if _, err := tmp.WriteString(content); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(name, perm); err != nil {
		return err
	}

	return os.Rename(name, path)
}
