package format_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/format"
)

func TestFormat_Align(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
		// keepsSpace marks an input that writes two tokens with nothing
		// between them. Aligning puts a space there, and a run without the
		// option keeps it, so the result differs from formatting the input.
		keepsSpace bool
	}{
		{
			name: "types and trailing comments",
			input: `CREATE TABLE public.users (id bigint NOT NULL, -- key
  email varchar(255) DEFAULT 'a' NOT NULL, -- mail
  note text,
  n int -- last
);
`,
			expected: `CREATE TABLE public.users (
    id    bigint NOT NULL,                   -- key
    email varchar(255) DEFAULT 'a' NOT NULL, -- mail
    note  text,
    n     int -- last
);
`,
		},
		{
			name: "a constraint line takes no part",
			input: `CREATE TABLE t (
    a int, -- a
    bb int, -- b
    LIKE other,
    CONSTRAINT a_long_constraint_name CHECK (a > 0), -- c
    -- on its own line
    PRIMARY KEY (a)
);
`,
			expected: `CREATE TABLE t (
    a  int, -- a
    bb int, -- b
    LIKE other,
    CONSTRAINT a_long_constraint_name CHECK (a > 0), -- c
    -- on its own line
    PRIMARY KEY (a)
);
`,
		},
		{
			name:  "composite type",
			input: `CREATE TYPE addr AS (zip text, street text);`,
			expected: `CREATE TYPE addr AS (
    zip    text,
    street text
);
`,
		},
		{
			name: "enum labels",
			input: `CREATE TYPE st AS ENUM ('a', -- a
  'bbb', /* b */
  U&'!0061' UESCAPE '!' -- c
);
CREATE TYPE none AS ENUM ();
`,
			expected: `CREATE TYPE st AS ENUM (
    'a',                  -- a
    'bbb',                /* b */
    U&'!0061' UESCAPE '!' -- c
);
CREATE TYPE none AS ENUM (
);
`,
		},
		{
			name: "enum labels are grouped as columns are",
			input: `CREATE TYPE st AS ENUM (
    'a', -- a
    'bbb', -- b

    'c', -- c
    'long_label',
    'd', -- d
    'eee', -- e
    -- on its own line
    'ff', -- f
    'g' -- g
);
`,
			expected: `CREATE TYPE st AS ENUM (
    'a',   -- a
    'bbb', -- b

    'c', -- c
    'long_label',
    'd',   -- d
    'eee', -- e
    -- on its own line
    'ff', -- f
    'g'   -- g
);
`,
		},
		{
			name: "a blank line starts a new group",
			input: `CREATE TABLE t (
    id bigint, -- key
    name varchar(10), -- name


    -- address
    very_long_column_name text, -- a
    zip integer, -- b
    x int,

    y int
);
`,
			expected: `CREATE TABLE t (
    id   bigint,      -- key
    name varchar(10), -- name

    -- address
    very_long_column_name text,    -- a
    zip                   integer, -- b
    x                     int,

    y int
);
`,
		},
		{
			name: "a comment on its own line starts a new group",
			input: `CREATE TABLE t (
    -- key
    id bigint, -- a
    name varchar(10), -- b
    -- address
    -- of the user
    very_long_column_name text, -- c
    zip integer, -- d
    /* two
       lines */
    x int,
    yyy int
);
`,
			expected: `CREATE TABLE t (
    -- key
    id   bigint,      -- a
    name varchar(10), -- b
    -- address
    -- of the user
    very_long_column_name text,    -- c
    zip                   integer, -- d
    /* two
       lines */
    x   int,
    yyy int
);
`,
		},
		{
			name: "a constraint starts a new group",
			input: `CREATE TABLE t (
    id bigint, -- a
    name varchar(10), -- b
    CHECK (id > 0),
    very_long_column_name text, -- c
    memo text,
    zip integer, -- d
    LIKE other,
    x int
);
`,
			expected: `CREATE TABLE t (
    id   bigint,      -- a
    name varchar(10), -- b
    CHECK (id > 0),
    very_long_column_name text, -- c
    memo                  text,
    zip                   integer, -- d
    LIKE other,
    x int
);
`,
		},
		{
			name: "a column without a comment splits the comments only",
			input: `CREATE TABLE t (
    id int, -- a
    name varchar(100), -- b
    long_name text,
    x int, -- c
    y bigint -- d
);
`,
			expected: `CREATE TABLE t (
    id        int,          -- a
    name      varchar(100), -- b
    long_name text,
    x         int,   -- c
    y         bigint -- d
);
`,
		},
		{
			name: "a column over several lines ends the group",
			input: `CREATE TABLE t (
    a int,
    bb int
        DEFAULT 1,
    cccc int,
    d int
);
`,
			expected: `CREATE TABLE t (
    a  int,
    bb int
    DEFAULT 1,
    cccc int,
    d    int
);
`,
		},
		{
			name: "a comment in front of a column on its line keeps the group",
			input: `CREATE TABLE t (
    id bigint,
    /* c */ name text,
    n int
);
`,
			expected: `CREATE TABLE t (
    id           bigint,
    /* c */ name text,
    n            int
);
`,
		},
		{
			name: "each statement is aligned on its own",
			input: `CREATE TABLE a (a int, bb int);
CREATE TABLE b (a int, bbbb int);
`,
			expected: `CREATE TABLE a (
    a  int,
    bb int
);
CREATE TABLE b (
    a    int,
    bbbb int
);
`,
		},
		{
			name: "existing padding is recomputed",
			input: `CREATE TABLE t (
    a          int,       -- a
    bb         int        -- b
);
`,
			expected: `CREATE TABLE t (
    a  int, -- a
    bb int  -- b
);
`,
		},
		{
			name:  "the width is the one without the dropped quotes",
			input: `CREATE TABLE t ("a" int, "Bb"int,--x` + "\n" + `c int);`,
			expected: `CREATE TABLE t (
    a    int,
    "Bb" int, --x
    c    int
);
`,
			keepsSpace: true,
		},
		{
			name:  "a quoted type written against its column",
			input: `CREATE TABLE t (a"b", cc int);`,
			expected: `CREATE TABLE t (
    a  b,
    cc int
);
`,
		},
		{
			name:  "the width counts characters",
			input: `CREATE TABLE t ("` + "\u00e9\u00e9" + `" int, a int);`,
			expected: `CREATE TABLE t (
    "` + "\u00e9\u00e9" + `" int,
    a    int
);
`,
		},
		{
			name: "a column over several lines",
			input: `CREATE TABLE t (
    a int
        DEFAULT 1, -- a
    bbb
        int, -- b
    cc /* c */ int, -- cc
    d text DEFAULT 'x
y', -- d
    e int -- e
);
`,
			expected: `CREATE TABLE t (
    a int
    DEFAULT 1, -- a
    bbb
    int, -- b
    cc /* c */ int, -- cc
    d text DEFAULT 'x
y', -- d
    e int -- e
);
`,
		},
		{
			name:     "a typed table and a partition child have no list",
			input:    "CREATE TABLE c PARTITION OF p DEFAULT;\nCREATE TABLE o OF addr;\n",
			expected: "CREATE TABLE c PARTITION OF p DEFAULT;\nCREATE TABLE o OF addr;\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := format.Options{Align: true}
			out, err := format.Format(tt.input, opts)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, out)

			again, err := format.Format(out, opts)
			require.NoError(t, err)
			assert.Equal(t, out, again, "aligning is idempotent")

			// Without the option the padding goes away again.
			plain, err := format.Format(tt.input, format.Options{})
			require.NoError(t, err)
			back, err := format.Format(out, format.Options{})
			require.NoError(t, err)
			if !tt.keepsSpace {
				assert.Equal(t, plain, back)
			}
		})
	}
}
