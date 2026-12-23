package parser

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseMetaArg(t *testing.T) {
	tests := []struct {
		name string
		arg  string
		want []metaEntry
	}{
		{"one pair", "owner=team-a", []metaEntry{{"owner", "team-a", 0}}},
		{"several pairs", "a=1 b=2\tc=3", []metaEntry{{"a", "1", 0}, {"b", "2", 4}, {"c", "3", 8}}},
		{"extra spaces", "  a=1   b=2  ", []metaEntry{{"a", "1", 2}, {"b", "2", 8}}},
		{"equals in the value", "expr=a=b", []metaEntry{{"expr", "a=b", 0}}},
		{"key alone", "pii", []metaEntry{{"pii", "", 0}}},
		{"key and equals", "pii=", []metaEntry{{"pii", "", 0}}},
		{"non-ASCII value", "note=\u30e1\u30fc\u30eb", []metaEntry{{"note", "\u30e1\u30fc\u30eb", 0}}},
		{"quotes inside a bare value", `a=x'y"z`, []metaEntry{{"a", `x'y"z`, 0}}},
		{"quoted value", "note='a b' c=d", []metaEntry{{"note", "a b", 0}, {"c", "d", 11}}},
		{"doubled quote", "memo='It''s ok'", []metaEntry{{"memo", "It's ok", 0}}},
		{"empty quoted value", "a=''", []metaEntry{{"a", "", 0}}},
		{"quoted value at the end", "a='x'", []metaEntry{{"a", "x", 0}}},
		{"key characters", "A-z_0.9=v", []metaEntry{{"A-z_0.9", "v", 0}}},
		{"trailing comment", "owner=team-a -- managed by the data team", []metaEntry{{"owner", "team-a", 0}}},
		{"comment with no text", "a=1 --", []metaEntry{{"a", "1", 0}}},
		{"comment right after the dashes", "a=1 --note b=2", []metaEntry{{"a", "1", 0}}},
		{"comment after a quoted value", "a='x' -- note", []metaEntry{{"a", "x", 0}}},
		{"dashes in a quoted value", "a='x -- y'", []metaEntry{{"a", "x -- y", 0}}},
		{"dashes in a bare value", "a=x--y b=--", []metaEntry{{"a", "x--y", 0}, {"b", "--", 7}}},
		{"key with one dash", "-a=1", []metaEntry{{"-a", "1", 0}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseMetaArg(tt.arg)
			require.Nil(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestParseMetaArg_Error(t *testing.T) {
	tests := []struct {
		name   string
		arg    string
		msg    string
		offset int
	}{
		{"no key", "a=1 =x", "-- pista:meta: missing key before =", 4},
		{"invalid key", "a=1 own:er=x", "-- pista:meta: invalid key own:er (letters, digits, _, . and - only)", 4},
		{"non-ASCII key", "\u540d\u524d=x", "-- pista:meta: invalid key \u540d\u524d (letters, digits, _, . and - only)", 0},
		{"quote in the key", "'a'=x", "-- pista:meta: invalid key 'a' (letters, digits, _, . and - only)", 0},
		{"unterminated quote", "a=1 note='a b", "-- pista:meta: unterminated quoted value", 9},
		{"text after the closing quote", "note='a'b", "-- pista:meta: a space must follow the closing quote", 8},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseMetaArg(tt.arg)
			require.NotNil(t, err)
			assert.Equal(t, tt.msg, err.msg)
			assert.Equal(t, tt.offset, err.offset)
		})
	}
}

func TestValidateDirectives_Meta(t *testing.T) {
	assert.NoError(t, validateDirectives("-- pista:meta owner=team-a\nCREATE TABLE t (id int);"))
	assert.NoError(t, validateDirectives("-- pista:meta owner=team-a\r\nCREATE TABLE t (id int);"))

	err := validateDirectives("-- pista:meta\nCREATE TABLE t (id int);")
	require.Error(t, err)
	assert.Equal(t, "-- pista:meta requires an argument", err.Error())

	err = validateDirectives("-- pista:meta   \nCREATE TABLE t (id int);")
	require.Error(t, err)
	assert.Equal(t, "-- pista:meta requires an argument", err.Error())

	// A comment alone is no argument.
	err = validateDirectives("-- pista:meta -- note\nCREATE TABLE t (id int);")
	require.Error(t, err)
	assert.Equal(t, "-- pista:meta requires an argument", err.Error())

	// The offset points into the file, at the item in error.
	sql := "CREATE TABLE t (\n  -- pista:meta a=1 note='x\n  id int\n);"
	err = validateDirectives(sql)
	require.Error(t, err)
	var located *locatedError
	require.ErrorAs(t, err, &located)
	assert.Equal(t, "-- pista:meta: unterminated quoted value", located.msg)
	assert.Equal(t, "'x", sql[located.offset:located.offset+2])

	// A directive in a block comment is checked too.
	err = validateDirectives("/*\n-- pista:meta a b=c=d 'x'=1\n*/\nCREATE TABLE t (id int);")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid key 'x'")

	// A name that only starts with meta is an unknown directive.
	err = validateDirectives("-- pista:metadata a=1\nCREATE TABLE t (id int);")
	require.Error(t, err)
	assert.Equal(t, "unknown directive: -- pista:metadata", err.Error())
}

func TestParseSQL_Meta(t *testing.T) {
	mail := "\u30e1\u30fc\u30eb"
	result, err := parseSQLWithPublicSchema(`
-- pista:meta owner=team-a note='` + mail + ` x'
-- pista:meta pii
CREATE TABLE users (
    id bigint NOT NULL,
    -- pista:meta pii=true
    -- pista:lint-ignore
    email text NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id),
    name text
);

-- pista:meta kind=report
CREATE VIEW user_names AS SELECT name FROM users;

-- pista:meta kind=cache
CREATE MATERIALIZED VIEW user_count AS SELECT count(*) FROM users;

CREATE INDEX users_name_idx ON users (name);

CREATE TABLE plain (id int);
`)
	require.NoError(t, err)

	assert.Equal(t, map[MetaObject]map[string]string{
		{Name: "public.users"}:                  {"owner": "team-a", "note": mail + " x", "pii": ""},
		{Name: "public.users", Column: "email"}: {"pii": "true"},
		{View: true, Name: "public.user_names"}: {"kind": "report"},
		{View: true, Name: "public.user_count"}: {"kind": "cache"},
	}, result.Meta)
}

func TestParseSQL_MetaDuplicateKey(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		at   string
	}{
		{"on another line", "-- pista:meta a=1 b=2\n-- pista:meta b=3\nCREATE TABLE t (id int);", "b=3\n"},
		{"on the same line", "-- pista:meta a=1 a\nCREATE VIEW v AS SELECT 1;", "a\n"},
		{"on a column", "CREATE TABLE t (\n  -- pista:meta a=1\n  -- pista:meta a=2\n  id int\n);", "a=2\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseSQLWithPublicSchema(tt.sql)
			require.Error(t, err)
			located, ok := errors.AsType[*locatedError](err)
			require.True(t, ok)
			assert.Contains(t, located.msg, "-- pista:meta: duplicate key ")
			assert.Equal(t, tt.at, tt.sql[located.offset:located.offset+len(tt.at)])
		})
	}
}

// A key repeated on objects of their own is not a duplicate.
func TestParseSQL_MetaSameKeyOnOtherObjects(t *testing.T) {
	result, err := parseSQLWithPublicSchema(`
-- pista:meta a=1
CREATE TABLE t (
    -- pista:meta a=2
    x int,
    -- pista:meta a=3
    y int
);
`)
	require.NoError(t, err)
	assert.Equal(t, map[MetaObject]map[string]string{
		{Name: "public.t"}:              {"a": "1"},
		{Name: "public.t", Column: "x"}: {"a": "2"},
		{Name: "public.t", Column: "y"}: {"a": "3"},
	}, result.Meta)
}

func TestMetaKey_UnmarshalText(t *testing.T) {
	for text, want := range map[string]MetaKey{
		"note":            {Key: "note"},
		"table:owner":     {On: "table", Key: "owner"},
		"column:pii":      {On: "column", Key: "pii"},
		"view:data.owner": {On: "view", Key: "data.owner"},
	} {
		t.Run(text, func(t *testing.T) {
			var got MetaKey
			require.NoError(t, got.UnmarshalText([]byte(text)))
			assert.Equal(t, want, got)
		})
	}

	for text, want := range map[string]string{
		"tabel:owner": "tabel:owner: the kind must be table, column or view, not tabel",
		":owner":      ":owner: the kind must be table, column or view, not empty",
		"":            "invalid key \"\" (letters, digits, _, . and - only)",
		"table:":      "invalid key \"\" (letters, digits, _, . and - only)",
		"owner=a":     "invalid key \"owner=a\" (letters, digits, _, . and - only)",
		"table:a:b":   "invalid key \"a:b\" (letters, digits, _, . and - only)",
	} {
		t.Run("error "+text, func(t *testing.T) {
			var got MetaKey
			assert.EqualError(t, got.UnmarshalText([]byte(text)), want)
		})
	}
}

func TestParseSQLSources_AllowedMetaKeys(t *testing.T) {
	allowed := []MetaKey{
		{On: "table", Key: "owner"}, {On: "view", Key: "owner"}, {On: "column", Key: "pii"}, {Key: "note"},
	}
	tests := []struct {
		name string
		sql  string
		// msg is empty for SQL that parses, and at is the text the error
		// points at.
		msg string
		at  string
	}{
		{name: "allowed keys", sql: `-- pista:meta owner=a note=x
CREATE TABLE t (
    -- pista:meta pii note=y
    id int,
    name text  --< pista:meta pii
);
-- pista:meta owner=b note=z
CREATE VIEW v AS SELECT 1 AS a;
-- pista:meta owner=b
CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a;`},
		{
			name: "misspelt table key", sql: "-- pista:meta note=x onwer=a\nCREATE TABLE t (id int);",
			msg: "-- pista:meta: key onwer is not allowed on a table", at: "onwer=a",
		},
		{
			name: "second line", sql: "-- pista:meta note=x\n-- pista:meta onwer=a\nCREATE TABLE t (id int);",
			msg: "-- pista:meta: key onwer is not allowed on a table", at: "onwer=a",
		},
		{
			name: "case differs", sql: "-- pista:meta Owner=a\nCREATE TABLE t (id int);",
			msg: "-- pista:meta: key Owner is not allowed on a table", at: "Owner=a",
		},
		{
			name: "column key on a table", sql: "-- pista:meta pii\nCREATE TABLE t (id int);",
			msg: "-- pista:meta: key pii is not allowed on a table", at: "pii\n",
		},
		{
			name: "table key on a column", sql: "CREATE TABLE t (\n    -- pista:meta owner=a\n    id int\n);",
			msg: "-- pista:meta: key owner is not allowed on a column", at: "owner=a",
		},
		{
			name: "view", sql: "-- pista:meta pii\nCREATE VIEW v AS SELECT 1 AS a;",
			msg: "-- pista:meta: key pii is not allowed on a view", at: "pii\n",
		},
		{
			name: "materialized view", sql: "-- pista:meta pii\nCREATE MATERIALIZED VIEW v AS SELECT 1 AS a;",
			msg: "-- pista:meta: key pii is not allowed on a view", at: "pii\n",
		},
		{
			name: "postfix on a table", sql: "CREATE TABLE t (  --< pista:meta onwer=a\n    id int\n);",
			msg: "--< pista:meta: key onwer is not allowed on a table", at: "onwer=a",
		},
		{
			name: "postfix on a column", sql: "CREATE TABLE t (\n    id int  --<pista:meta note=x ppi\n);",
			msg: "--< pista:meta: key ppi is not allowed on a column", at: "ppi\n",
		},
		{
			name: "CRLF", sql: "-- pista:meta owner=a pii\r\nCREATE TABLE t (id int);",
			msg: "-- pista:meta: key pii is not allowed on a table", at: "pii\r",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseSQLWithSchema(tt.sql, "public", nil, allowed...)
			if tt.msg == "" {
				require.NoError(t, err)
				return
			}
			located, ok := errors.AsType[*locatedError](err)
			require.True(t, ok, "%v", err)
			assert.Equal(t, tt.msg, located.msg)
			assert.Equal(t, tt.at, tt.sql[located.offset:located.offset+len(tt.at)])

			// With no list, every key is allowed.
			_, err = parseSQLWithSchema(tt.sql, "public", nil)
			require.NoError(t, err)
		})
	}
}

func TestParseSQLSources_AllowedMetaKeyPosition(t *testing.T) {
	_, err := ParseSQLSourcesWithSchema([]Source{
		{Name: "a.sql", SQL: "CREATE TABLE a (id int);\n"},
		{Name: "b.sql", SQL: "-- pista:meta onwer=a\nCREATE TABLE b (id int);\n"},
	}, "public", MetaKey{Key: "owner"})
	require.ErrorContains(t, err, "key onwer is not allowed on a table")
	assert.ErrorContains(t, err, "b.sql:1:15")
}
