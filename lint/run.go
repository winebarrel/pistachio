package lint

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/document"
	"github.com/winebarrel/pistachio/model"
	"github.com/winebarrel/pistachio/parser"
)

// Violation is one object for which a rule is false. Position is where the
// object is declared, and empty for SQL that came from no file.
type Violation struct {
	Position string
	Object   string
	Rule     string
	Message  string
}

func (v Violation) String() string {
	return withPosition(v.Position, v.Object+": "+v.Rule+": "+v.Message)
}

func withPosition(pos, s string) string {
	if pos == "" {
		return s
	}
	return pos + ": " + s
}

// target is one object to check, with the variables a rule of its kind reads.
type target struct {
	key   parser.LintTarget
	label string
	vars  map[string]any
}

// Run checks every object of the parse result against the rules, in the order
// the files declare the objects, and returns the objects a rule is false for.
// A table marked -- pista:ignore is not checked, nor is anything on it.
// schemas resolves an unqualified domain name, as document.New does.
func (l *Linter) Run(r *parser.ParseResult, schemas []string) ([]Violation, error) {
	targets := collectTargets(r, schemas)

	l.warnUnknownNames(r, targets)

	var violations []Violation
	for _, t := range targets {
		ignored := r.LintIgnores[t.key]
		if slices.Contains(ignored, parser.LintIgnoreAll) {
			continue
		}
		pos := position(r, t.key)
		for _, rule := range l.Rules {
			if rule.On != t.key.Kind || slices.Contains(ignored, rule.Name) {
				continue
			}
			ok, err := l.check(rule, t.vars, t.label, withPosition(pos, t.label))
			if err != nil {
				return nil, err
			}
			if !ok {
				violations = append(violations, Violation{Position: pos, Object: t.label, Rule: rule.Name, Message: rule.Message})
			}
		}
	}

	return violations, nil
}

// check evaluates one rule and reports whether its object passes: assert is
// true, or when is false. label names the object in what debug() writes, and
// where names it in an error.
func (l *Linter) check(rule *Rule, vars map[string]any, label, where string) (bool, error) {
	l.trace.object, l.trace.rule = label, rule.Name
	where += ": " + rule.Name
	if rule.when != nil {
		applies, err := evalBool(rule.when, vars, "when", where)
		if err != nil {
			return false, err
		}
		if !applies {
			return true, nil
		}
	}
	vars, err := evalLets(rule.Let, vars, where)
	if err != nil {
		return false, err
	}
	return evalBool(rule.program, vars, "assert", where)
}

// evalLets evaluates the values of let in order and returns vars with them
// added. vars itself is shared by every rule, so it is left alone.
func evalLets(lets []Let, vars map[string]any, where string) (map[string]any, error) {
	if len(lets) == 0 {
		return vars, nil
	}
	vars = maps.Clone(vars)
	for _, l := range lets {
		out, _, err := l.program.Eval(vars)
		if err != nil {
			return nil, fmt.Errorf("%s: let %s: %w", where, l.Name, err)
		}
		vars[l.Name] = out
	}
	return vars, nil
}

// evalBool evaluates the program of the field assert or when. A rule whose
// type CEL could not tell at compile time can still return something else.
func evalBool(program cel.Program, vars map[string]any, field, where string) (bool, error) {
	out, _, err := program.Eval(vars)
	if err != nil {
		return false, fmt.Errorf("%s: %w", where, err)
	}
	b, ok := out.(types.Bool)
	if !ok {
		return false, fmt.Errorf("%s: %s returned %s, not bool", where, field, out.Type().TypeName())
	}
	return bool(b), nil
}

// collectTargets lists the objects to check. Each object is read from the JSON
// document that pista parse writes, so a rule sees the same fields. The
// document's maps carry no order once decoded, so the order comes from the
// parse result.
func collectTargets(r *parser.ParseResult, schemas []string) []target {
	doc := document.New(r, schemas)
	// The document is built here from a parse result, so it always encodes,
	// and what it encodes to always decodes.
	encoded := must(json.Marshal(doc, json.Deterministic(true), model.JSONMarshalers))
	var root map[string]any
	mustNoError(json.Unmarshal(encoded, &root))

	jsonTables, _ := root["tables"].(map[string]any)
	jsonViews, _ := root["views"].(map[string]any)

	var targets []target
	add := func(key parser.LintTarget, label string, vars map[string]any) {
		vars["doc"] = root
		targets = append(targets, target{key: key, label: label, vars: vars})
	}

	if doc.Tables != nil {
		for fqtn, t := range doc.Tables.All() {
			if t.Ignore {
				continue
			}
			table, _ := jsonTables[fqtn].(map[string]any)
			add(parser.LintTarget{Kind: parser.LintTable, Table: fqtn}, "table "+fqtn, map[string]any{"table": table})

			// A partition child declares no columns of its own. The entries it
			// has hold only a comment on an inherited column.
			if !t.IsPartitionChild() {
				columns, _ := table["columns"].([]any)
				for _, c := range columns {
					column, _ := c.(map[string]any)
					name, _ := column["name"].(string)
					add(parser.LintTarget{Kind: parser.LintColumn, Table: fqtn, Name: name},
						"column "+fqtn+"."+model.Ident(name), map[string]any{"table": table, "column": column})
				}
			}

			addIndexes(add, fqtn, table, t.Indexes)

			fks, _ := table["foreign_keys"].(map[string]any)
			if t.ForeignKeys != nil {
				for name := range t.ForeignKeys.Keys() {
					add(parser.LintTarget{Kind: parser.LintForeignKey, Table: fqtn, Name: name},
						"foreign key "+model.Ident(name)+" on "+fqtn, map[string]any{"table": table, "fk": fks[name]})
				}
			}
		}
	}

	// An index on a materialized view is checked with the view as table.
	if doc.Views != nil {
		for fqvn, v := range doc.Views.All() {
			if v.Ignore {
				continue
			}
			view, _ := jsonViews[fqvn].(map[string]any)
			label := "view " + fqvn
			if v.Materialized {
				label = "materialized view " + fqvn
			}
			add(parser.LintTarget{Kind: parser.LintView, Table: fqvn}, label, map[string]any{"view": view})
			addIndexes(add, fqvn, view, v.Indexes)
		}
	}

	return targets
}

func addIndexes(add func(parser.LintTarget, string, map[string]any), fqtn string, table map[string]any, indexes *orderedmap.Map[string, *document.Index]) {
	if indexes == nil {
		return
	}
	jsonIndexes, _ := table["indexes"].(map[string]any)
	for name, idx := range indexes.All() {
		add(parser.LintTarget{Kind: parser.LintIndex, Table: fqtn, Name: name},
			"index "+model.Ident(idx.Schema, idx.Name), map[string]any{"table": table, "index": jsonIndexes[name]})
	}
}

func position(r *parser.ParseResult, key parser.LintTarget) string {
	if p, ok := r.Positions[key]; ok {
		return p.String()
	}
	return ""
}

// warnUnknownNames writes a warning for each name in a -- pista:lint-ignore
// that no rule of the kinds it reaches has. Such a name turns nothing off,
// which is most likely a typo. A directive on a table that is not checked is
// left alone.
func (l *Linter) warnUnknownNames(r *parser.ParseResult, targets []target) {
	labels := map[parser.LintTarget]string{}
	for _, t := range targets {
		labels[t.key] = t.label
	}
	names := map[parser.LintKind]map[string]bool{}
	for _, rule := range l.Rules {
		if names[rule.On] == nil {
			names[rule.On] = map[string]bool{}
		}
		names[rule.On][rule.Name] = true
	}

	for _, d := range r.LintIgnoreDirectives {
		first := d.Targets[0]
		label, checked := labels[first]
		if !checked {
			continue
		}
		var kinds []string
		for _, k := range d.Targets {
			if !slices.Contains(kinds, string(k.Kind)) {
				kinds = append(kinds, string(k.Kind))
			}
		}
		for _, name := range d.Rules {
			known := name == parser.LintIgnoreAll
			for _, k := range d.Targets {
				known = known || names[k.Kind][name]
			}
			if !known {
				fmt.Fprintf(l.trace.w, "warning: %s: -- pista:lint-ignore names no %s rule %s\n", //nolint:errcheck
					withPosition(position(r, first), label), strings.Join(kinds, " or "), name)
			}
		}
	}
}
