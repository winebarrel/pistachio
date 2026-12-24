package command

import (
	"errors"
	"io"

	"github.com/winebarrel/pistachio"
)

// ErrDiffChanges is returned by Diff.Run when --check is set and the diff
// contains executable DDL. main maps it to exit code 2. Suppressed drops
// alone do not trigger it.
var ErrDiffChanges = errors.New("diff contains changes")

type Diff struct {
	// Schemas is the one connection option diff reads. No database is opened,
	// but the parser qualifies an unqualified name with the first entry, and
	// only objects in these schemas are compared, the same way plan reads the
	// catalog.
	Schemas []string `short:"n" env:"PISTA_SCHEMAS" default:"public" help:"Schemas to compare. Unqualified names are qualified with the first."`
	pistachio.DiffOptions
	Check bool `env:"PISTA_CHECK" help:"Exit with code 2 when the diff contains executable changes."`
}

// AfterApply trims each schema name the way the global option does.
func (cmd *Diff) AfterApply() error {
	trimSchemas(cmd.Schemas)
	return nil
}

// Validate refuses a wrong number of files while kong parses the command
// line, so the error is a usage error. No tag can say it: the count depends
// on --git.
func (cmd *Diff) Validate() error {
	return cmd.ValidateFiles()
}

func (cmd *Diff) Run(w io.Writer) error {
	client := pistachio.NewClient(&pistachio.Options{Schemas: cmd.Schemas})

	result, err := client.Diff(&cmd.DiffOptions)
	if err != nil {
		return err
	}

	// No header comment: unlike plan there is no connection to name, and the
	// object counts of a file say little, so the output is the DDL alone.
	// The body is written the same way as plan.
	writePlanResult(w, result)

	if result.Refused != nil {
		return result.Refused
	}

	if cmd.Check && result.HasChanges {
		return ErrDiffChanges
	}

	return nil
}
