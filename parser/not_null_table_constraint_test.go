package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A NOT NULL written as a table constraint, in CREATE TABLE or in a later
// ALTER TABLE, reads as the NOT NULL written on the column. PostgreSQL 18
// merges the two the same way.
func TestParseSQL_NotNullTableConstraint(t *testing.T) {
	tests := []struct {
		sql  string
		name *string
	}{
		{"CREATE TABLE public.t (a integer, CONSTRAINT t_a_nn NOT NULL a);", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer, NOT NULL a);", nil},
		{"CREATE TABLE public.t (CONSTRAINT t_a_nn NOT NULL a, a integer);", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer NOT NULL, CONSTRAINT t_a_nn NOT NULL a);", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer CONSTRAINT t_a_nn NOT NULL, NOT NULL a);", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer CONSTRAINT t_a_nn NOT NULL, CONSTRAINT t_a_nn NOT NULL a);", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer);\nALTER TABLE public.t ADD CONSTRAINT t_a_nn NOT NULL a;", new("t_a_nn")},
		{"CREATE TABLE public.t (a integer);\nALTER TABLE ONLY public.t ADD NOT NULL a;", nil},
	}

	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			result, err := parseSQLNoFile(tt.sql, "public")
			require.NoError(t, err)
			col := result.Tables.Get("public.t").Columns.Get("a")
			assert.True(t, col.NotNull)
			assert.Equal(t, tt.name, col.NotNullName)
			assert.Equal(t, 0, result.Tables.Get("public.t").Constraints.Len())
		})
	}
}

// The errors for a column that does not exist and for two names are the ones
// PostgreSQL 18 raises. NO INHERIT has no place in the model.
func TestParseSQL_NotNullTableConstraintError(t *testing.T) {
	tests := []struct {
		sql string
		err string
	}{
		{
			"CREATE TABLE public.t (a integer, CONSTRAINT t_b_nn NOT NULL b);",
			`column "b" of relation "t" does not exist`,
		},
		{
			"CREATE TABLE public.t (a integer CONSTRAINT x NOT NULL, CONSTRAINT y NOT NULL a);",
			`conflicting not-null constraint names "x" and "y"`,
		},
		{
			"CREATE TABLE public.t (a integer, CONSTRAINT x NOT NULL a, CONSTRAINT y NOT NULL a);",
			`conflicting not-null constraint names "x" and "y"`,
		},
		{
			"CREATE TABLE public.t (a integer CONSTRAINT x NOT NULL);\nALTER TABLE public.t ADD CONSTRAINT y NOT NULL a;",
			`conflicting not-null constraint names "x" and "y"`,
		},
		{
			"CREATE TABLE public.t (a integer);\nALTER TABLE public.t ADD CONSTRAINT t_b_nn NOT NULL b;",
			`column "b" of relation "t" does not exist`,
		},
		{
			"CREATE TABLE public.t (a integer, CONSTRAINT t_a_nn NOT NULL a NO INHERIT);",
			"column a: NOT NULL NO INHERIT is not supported",
		},
	}

	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			_, err := parseSQLNoFile(tt.sql, "public")
			assert.EqualError(t, err, tt.err)
		})
	}
}

// NOT VALID marks the column's NOT NULL unvalidated, the way ALTER TABLE ...
// ADD leaves it. On a column that is NOT NULL already, PostgreSQL keeps the
// validated one, and so does the parser.
func TestParseSQL_NotNullTableConstraintNotValid(t *testing.T) {
	tests := []struct {
		sql      string
		notValid bool
		name     *string
	}{
		{"CREATE TABLE public.t (a integer);\nALTER TABLE public.t ADD CONSTRAINT t_a_nn NOT NULL a NOT VALID;", true, new("t_a_nn")},
		{"CREATE TABLE public.t (a integer);\nALTER TABLE public.t ADD NOT NULL a NOT VALID;", true, nil},
		{"CREATE TABLE public.t (a integer, CONSTRAINT t_a_nn NOT NULL a NOT VALID);", true, new("t_a_nn")},
		{"CREATE TABLE public.t (a integer NOT NULL);\nALTER TABLE public.t ADD NOT NULL a NOT VALID;", false, nil},
	}

	for _, tt := range tests {
		t.Run(tt.sql, func(t *testing.T) {
			result, err := parseSQLNoFile(tt.sql, "public")
			require.NoError(t, err)
			col := result.Tables.Get("public.t").Columns.Get("a")
			assert.True(t, col.NotNull)
			assert.Equal(t, tt.notValid, col.NotNullNotValid)
			assert.Equal(t, tt.name, col.NotNullName)
		})
	}
}
