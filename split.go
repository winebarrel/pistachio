package pistachio

import (
	"fmt"
	"strings"

	"github.com/winebarrel/pistachio/format"
	"github.com/winebarrel/pistachio/parser"
)

// SplitSources splits schema SQL into one file per object, named the way
// dump --split names them, and lays each file out the way pista fmt does.
// The statements keep the text they were written with.
func SplitSources(sources []parser.Source, defaultSchema string) (map[string]string, error) {
	objs, err := parser.SplitObjects(sources, defaultSchema)
	if err != nil {
		return nil, err
	}

	files := make(map[string]string, len(objs))
	seen := make(map[string]bool)

	for _, obj := range objs {
		name := uniqueFileName(seen, toFileName(obj.Schema, obj.Name))
		seen[strings.ToLower(name)] = true

		out, err := format.Format(obj.SQL)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		files[name] = out
	}

	return files, nil
}
