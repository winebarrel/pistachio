package lint

import (
	"io"
	"strings"

	"github.com/winebarrel/pistachio/parser"
)

// lintStatement is the on of a plan rule, which checks a statement of a plan
// rather than an object of a schema file.
const lintStatement parser.LintKind = "statement"

// planKinds lists the values of on in a plan rule file.
var planKinds = []parser.LintKind{lintStatement}

// Statement is one statement of a plan, as a rule reads it in stmt and plan.
// Names are written as they are, without quotes. A string that does not apply
// to the statement is empty.
type Statement struct {
	// Action is create, alter, drop, rename or comment.
	Action string `json:"action"`
	// Kind is the kind of object the statement is on.
	Kind   string `json:"kind"`
	Schema string `json:"schema"`
	// Table is the table, view or materialized view the object is on, and the
	// object itself when it is one.
	Table string `json:"table"`
	Name  string `json:"name"`
	// NewName is the name a rename gives.
	NewName      string `json:"new_name"`
	Concurrently bool   `json:"concurrently"`
	// NewTable is true when the plan creates Table.
	NewTable bool `json:"new_table"`
	// Touch is none, scan, may_rewrite or rewrite, and Blocks nothing, writes
	// or reads_and_writes. They are the classification of --explain.
	Touch  string `json:"touch"`
	Blocks string `json:"blocks"`
	// Actions lists the actions of an ALTER TABLE.
	Actions []Action `json:"actions"`
	SQL     string   `json:"sql"`
}

// Action is one action of an ALTER TABLE. Name is the column, constraint or
// trigger it is on.
type Action struct {
	Action string `json:"action"`
	Name   string `json:"name"`
}

// PlanViolation is one statement of a plan for which a rule is false.
type PlanViolation struct {
	// Index is the position of the statement in the plan.
	Index   int
	Rule    string
	Message string
}

// PlanLinter holds the rules that LoadPlan read.
type PlanLinter struct {
	linter Linter
}

// LoadPlan reads plan rules, which are on: statement. It reads the paths as
// Load does.
func LoadPlan(paths []string, stderr io.Writer) (*PlanLinter, error) {
	l, err := load(paths, stderr, planKinds)
	if err != nil {
		return nil, err
	}
	return &PlanLinter{linter: *l}, nil
}

// Run checks every statement against the rules and returns the statements a
// rule is false for, in the order of the plan.
func (l *PlanLinter) Run(stmts []Statement) ([]PlanViolation, error) {
	var violations []PlanViolation
	for i, stmt := range stmts {
		// A statement has no position in a file, so its first line names it.
		label, _, _ := strings.Cut(stmt.SQL, "\n")
		vars := map[string]any{"stmt": stmt, "plan": stmts}
		for _, rule := range l.linter.Rules {
			ok, err := l.linter.check(rule, vars, label, label)
			if err != nil {
				return nil, err
			}
			if !ok {
				violations = append(violations, PlanViolation{Index: i, Rule: rule.Name, Message: rule.Message})
			}
		}
	}
	return violations, nil
}
