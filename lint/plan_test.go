package lint_test

import (
	"bytes"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/lint"
)

// The plan rules in the repository.
func TestPlanRuleSet(t *testing.T) {
	linter, err := lint.LoadPlan([]string{filepath.Join("..", "rules", "plan")}, &bytes.Buffer{})
	require.NoError(t, err)

	violations, err := linter.Run([]lint.Statement{
		{Action: "drop", Kind: "index", Schema: "public", Name: "changed"},
		{Action: "create", Kind: "index", Schema: "public", Name: "changed"},
		{Action: "drop", Kind: "index", Schema: "public", Name: "dropped"},
		{Action: "create", Kind: "index", Schema: "other", Name: "dropped"},
		{Action: "drop", Kind: "table", Schema: "public", Name: "added"},
		{Action: "create", Kind: "index", Schema: "public", Name: "added"},
	})
	require.NoError(t, err)
	assert.Equal(t, []lint.PlanViolation{
		{Index: 0, Rule: "no-redefine-index", Message: "create the index under a new name with -- pista:replaces"},
	}, violations)
}

func TestLoadPlan_Errors(t *testing.T) {
	for _, tt := range []struct{ name, rule, want string }{
		{"kind of pista lint", `{name: r, on: table, assert: "true", message: m}`, "rule r: on: table is for pista lint; --plan-rules takes on: statement"},
		{"unknown kind", `{name: r, on: statment, assert: "true", message: m}`, `rule r: on must be statement, not "statment"`},
		{"misspelled field", `{name: r, on: statement, assert: stmt.knd == "index", message: m}`, "undefined field 'knd'"},
		{"misspelled field in a macro", `{name: r, on: statement, assert: 'plan.all(s, s.nme != "")', message: m}`, "undefined field 'nme'"},
		{"misspelled field of an action", `{name: r, on: statement, assert: 'stmt.actions.all(a, a.nme != "")', message: m}`, "undefined field 'nme'"},
		{"no doc", `{name: r, on: statement, assert: "doc.size() == 0", message: m}`, "undeclared reference to 'doc'"},
		{"let over a variable", `{name: r, on: statement, let: [{name: plan, expr: "1"}], assert: "true", message: m}`, "let plan is already defined"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, t.TempDir(), "rules.yml", "rules:\n  - "+tt.rule+"\n")
			_, err := lint.LoadPlan([]string{path}, &bytes.Buffer{})
			require.ErrorContains(t, err, tt.want)
		})
	}
}

// pista lint refuses a plan rule rather than passing over it.
func TestLoad_StatementRule(t *testing.T) {
	_, err := lint.Load([]string{filepath.Join("..", "rules", "plan")}, &bytes.Buffer{})
	require.ErrorContains(t, err, "rule no-redefine-index: on: statement is for --plan-rules of plan, apply and diff")
}

func TestPlanLinter_Debug(t *testing.T) {
	path := writeFile(t, t.TempDir(), "rules.yml", `
rules:
  - name: r
    on: statement
    assert: debug("actions", stmt.actions).size() == 1 && debug("stmt", stmt).name == "t"
    message: m
`)
	var stderr bytes.Buffer
	linter, err := lint.LoadPlan([]string{path}, &stderr)
	require.NoError(t, err)

	violations, err := linter.Run([]lint.Statement{{Name: "t", SQL: "ALTER TABLE t\n    ADD a int;", Actions: []lint.Action{{Action: "add_column", Name: "a"}}}})
	require.NoError(t, err)
	assert.Empty(t, violations)
	assert.Contains(t, stderr.String(), `debug: ALTER TABLE t: r: actions = [{"action":"add_column","name":"a"}]`)
	assert.Contains(t, stderr.String(), `"name":"t"`)
}

func TestPlanLinter_EvalError(t *testing.T) {
	for _, tt := range []struct{ name, fields, want string }{
		{"when", `when: 'stmt.actions[0].name == "a"', assert: "true"`, "index out of bounds"},
		{"let", `let: [{name: x, expr: "stmt.actions[0].name"}], assert: x == "a"`, "let x: index out of bounds"},
		{"assert", `assert: 'stmt.actions[0].name == "a"'`, "index out of bounds"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, t.TempDir(), "rules.yml", "rules:\n  - {name: r, on: statement, message: m, "+tt.fields+"}\n")
			linter, err := lint.LoadPlan([]string{path}, &bytes.Buffer{})
			require.NoError(t, err)
			_, err = linter.Run([]lint.Statement{{SQL: "DROP TABLE t;"}})
			require.ErrorContains(t, err, "DROP TABLE t;: r: "+tt.want)
		})
	}
}
