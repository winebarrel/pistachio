package pistachio_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio"
	"github.com/winebarrel/pistachio/format"
	"github.com/winebarrel/pistachio/parser"
)

func TestSplitSources(t *testing.T) {
	files, err := pistachio.SplitSources([]parser.Source{{Name: "a.sql", SQL: `
create table "My Table" (id integer, name text);
create index my_table_name on "My Table" (name);
create table "my table" (id integer);
create function t() returns integer language sql as $$ select 1 $$;
create table s.t (id integer);
create table t (id integer);
`}}, format.Options{})
	require.NoError(t, err)

	assert.Equal(t, map[string]string{
		"My_Table.sql":   "create table \"My Table\" (\n    id integer,\n    name text\n);\n\ncreate index my_table_name on \"My Table\" (name);\n",
		"my_table_2.sql": "create table \"my table\" (\n    id integer\n);\n",
		"t.sql":          "create function t() returns integer language sql as $$ select 1 $$;\n",
		"s.t.sql":        "create table s.t (\n    id integer\n);\n",
		"t_2.sql":        "create table t (\n    id integer\n);\n",
	}, files)
}

func TestSplitSources_Error(t *testing.T) {
	_, err := pistachio.SplitSources([]parser.Source{{Name: "a.sql", SQL: "set search_path = x;\n"}}, format.Options{})
	require.ErrorContains(t, err, "statement belongs to no object")
}
