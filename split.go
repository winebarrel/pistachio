package pistachio

import (
	"fmt"
	"strings"

	"github.com/winebarrel/pistachio/format"
	"github.com/winebarrel/pistachio/parser"
)

// SplitSources splits schema SQL into one file per object, named the way
// dump --split names them, and lays each file out the way pista fmt does.
// The statements keep the text they were written with. An unqualified name
// gives a file name without a schema, as dump --omit-schema writes.
func SplitSources(sources []parser.Source, opts format.Options) (map[string]string, error) {
	objs, err := parser.SplitObjects(sources)
	if err != nil {
		return nil, err
	}

	files := make(map[string]string, len(objs))
	seen := make(map[string]bool)

	for _, obj := range objs {
		name := uniqueFileName(seen, toFileName(obj.Schema, obj.Name))
		seen[strings.ToLower(name)] = true

		out, err := format.Format(obj.SQL, opts)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		files[name] = out
	}

	return files, nil
}
