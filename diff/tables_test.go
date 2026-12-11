package diff

import (
	"strings"
	"testing"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/internal/pgast"
	"github.com/winebarrel/pistachio/model"
)

func newTable(schema, name string) *model.Table {
	return &model.Table{
		Schema:      schema,
		Name:        name,
		Columns:     orderedmap.New[string, *model.Column](),
		Constraints: orderedmap.New[string, *model.Constraint](),
		ForeignKeys: orderedmap.New[string, *model.ForeignKey](),
		Indexes:     orderedmap.New[string, *model.Index](),
		Policies:    orderedmap.New[string, *model.Policy](),
		Triggers:    orderedmap.New[string, *model.Trigger](),
	}
}

func TestDiffTables_newTable(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("users_pkey", &model.Constraint{Name: "users_pkey", Definition: "PRIMARY KEY (id)"})
	desired.Set("public.users", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 1)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE public.users")
}

func TestDiffTables_newTable_withExtras(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Indexes.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Table: "users", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	tbl.Comment = new("Users table")
	desired.Set("public.users", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 3)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE")
	assert.Contains(t, result.Stmts[1], "CREATE INDEX idx_name")
	assert.Contains(t, result.Stmts[2], "COMMENT ON TABLE")
}

func TestDiffTables_newTable_notValidCheck(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "users")
	tbl.Columns.Set("age", &model.Column{Name: "age", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("chk_age", &model.Constraint{
		Name: "chk_age", Type: model.ConstraintType('c'), Definition: "CHECK (age > 0)",
	})
	desired.Set("public.users", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 2)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE public.users")
	assert.NotContains(t, result.Stmts[0], "chk_age")
	assert.Equal(t, "ALTER TABLE ONLY public.users ADD CONSTRAINT chk_age CHECK (age > 0) NOT VALID;", result.Stmts[1])
}

func TestDiffTables_newTable_withExtras_perDirective(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Indexes.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Table: "users", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})
	desired.Set("public.users", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 2)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE")
	assert.Equal(t, "CREATE INDEX CONCURRENTLY idx_name ON public.users USING btree (name);", result.Stmts[1])
	assert.True(t, result.HasConcurrently)
}

func TestDiffTables_modifyTable_addIndex_perDirective(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	current.Set("public.users", ct)

	dt := newTable("public", "users")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	dt.Indexes.Set("idx_id", &model.Index{Schema: "public", Name: "idx_id", Table: "users", Definition: "CREATE INDEX idx_id ON public.users USING btree (id)", Concurrently: true})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 1)
	assert.Contains(t, result.Stmts[0], "CREATE INDEX CONCURRENTLY")
	assert.True(t, result.HasConcurrently)
}

// partitionedTable returns a partitioned table with one index on it, the
// partition of parent when parent is not empty.
func partitionedTable(name, parent, idxName string) *model.Table {
	tbl := newTable("public", name)
	if parent != "" {
		tbl.PartitionOf = new("public." + parent)
		tbl.PartitionBound = new("FOR VALUES IN (1)")
	}
	tbl.Partitioned = true
	tbl.PartitionDef = new("LIST (id)")
	tbl.Indexes.Set(idxName, &model.Index{Schema: "public", Name: idxName, Table: name, Definition: "CREATE INDEX " + idxName + " ON public." + name + " USING btree (id)"})
	return tbl
}

func TestDiffTables_newPartitionedTable_indexesAfterPartitions(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	top := partitionedTable("m", "", "m_id_idx")
	top.Indexes.Get("m_id_idx").Comment = new("by id")
	top.Comment = new("metrics")
	mid := partitionedTable("m_1", "m", "m_1_id_idx")
	leaf := newTable("public", "m_1_a")
	leaf.PartitionOf = new("public.m_1")
	leaf.PartitionBound = new("FOR VALUES IN (1)")
	leaf.Indexes.Set("m_1_a_id_idx", &model.Index{Schema: "public", Name: "m_1_a_id_idx", Table: "m_1_a", Definition: "CREATE INDEX m_1_a_id_idx ON public.m_1_a USING btree (id)"})
	desired.Set("public.m", top)
	desired.Set("public.m_1", mid)
	desired.Set("public.m_1_a", leaf)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)

	// The table comment stays with the table, and the leaf's index with the
	// leaf.
	assert.Len(t, result.Stmts, 5)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE public.m ")
	assert.Equal(t, "COMMENT ON TABLE public.m IS 'metrics';", result.Stmts[1])
	assert.Contains(t, result.Stmts[2], "CREATE TABLE public.m_1 ")
	assert.Contains(t, result.Stmts[3], "CREATE TABLE public.m_1_a ")
	assert.Equal(t, "CREATE INDEX m_1_a_id_idx ON public.m_1_a USING btree (id);", result.Stmts[4])

	// The middle level's index comes first, then the top's and its comment.
	assert.Equal(t, []string{
		"CREATE INDEX m_1_id_idx ON public.m_1 USING btree (id);",
		"CREATE INDEX m_id_idx ON public.m USING btree (id);",
		"COMMENT ON INDEX public.m_id_idx IS 'by id';",
	}, result.PartitionedIndexStmts)
}

// logsIndex returns a btree index named name on public.table over cols.
func logsIndex(table, name, cols string) *model.Index {
	return &model.Index{Schema: "public", Name: name, Table: table, Definition: "CREATE INDEX " + name + " ON public." + table + " USING btree (" + cols + ")"}
}

// logsTable returns public.name with the given indexes, a partition of
// public.parent when parent is not empty.
func logsTable(name, parent string, indexes ...*model.Index) *model.Table {
	tbl := newTable("public", name)
	if parent != "" {
		tbl.PartitionOf = new("public." + parent)
		tbl.PartitionBound = new("FOR VALUES IN (1)")
	}
	for _, idx := range indexes {
		tbl.Indexes.Set(idx.Name, idx)
	}
	return tbl
}

func TestParentIndexCopies(t *testing.T) {
	renamed := logsIndex("logs", "logs_at_idx", "at")
	renamed.RenameFrom = new("logs_old_idx")
	badRename := logsIndex("logs", "logs_at_idx", "at")
	badRename.RenameFrom = new("logs_missing_idx")
	inherits := logsTable("logs_old", "", logsIndex("logs_old", "logs_old_at_idx", "at"))
	inherits.PartitionOf = new("public.logs")

	tests := []struct {
		name    string
		current []*model.Table
		desired []*model.Table
		want    map[string]bool
	}{
		{
			name:    "existing parent with the index",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
			},
			want: map[string]bool{"logs_1_at_idx": true},
		},
		{
			name:    "another name",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_by_at", "at")),
			},
			want: map[string]bool{},
		},
		{
			name:    "another definition",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at DESC")),
			},
			want: map[string]bool{},
		},
		{
			name:    "parent index added in the plan",
			current: []*model.Table{logsTable("logs", "")},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
			},
			want: map[string]bool{},
		},
		{
			name:    "parent index changed in the plan",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "id"))},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
			},
			want: map[string]bool{},
		},
		{
			name:    "parent index renamed in the plan",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_old_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", renamed),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
			},
			want: map[string]bool{"logs_1_at_idx": true},
		},
		{
			name:    "parent index rename with no source",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_old_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", badRename),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
			},
			want: nil,
		},
		{
			name:    "new parent that gets the copy",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at"))},
			desired: []*model.Table{
				logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
				logsTable("logs_1_a", "logs_1", logsIndex("logs_1_a", "logs_1_a_at_idx", "at")),
			},
			want: map[string]bool{"logs_1_a_at_idx": true},
		},
		{
			name:    "new parent that does not get the copy",
			current: []*model.Table{logsTable("logs", "")},
			desired: []*model.Table{
				logsTable("logs", ""),
				logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at")),
				logsTable("logs_1_a", "logs_1", logsIndex("logs_1_a", "logs_1_a_at_idx", "at")),
			},
			want: map[string]bool{},
		},
		{
			name:    "parent left out",
			current: nil,
			desired: []*model.Table{logsTable("logs_1", "logs", logsIndex("logs_1", "logs_1_at_idx", "at"))},
			want:    nil,
		},
		{
			name:    "INHERITS child",
			current: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at"))},
			desired: []*model.Table{logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")), inherits},
			want:    nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := orderedmap.New[string, *model.Table]()
			for _, tbl := range tt.current {
				current.Set(tbl.FQTN(), tbl)
			}
			desired := orderedmap.New[string, *model.Table]()
			for _, tbl := range tt.desired {
				desired.Set(tbl.FQTN(), tbl)
			}
			child := tt.desired[len(tt.desired)-1]
			assert.Equal(t, tt.want, parentIndexCopies(current, desired, child))
		})
	}
}

func TestIsPartitionIndexCopy(t *testing.T) {
	parentIdx := logsIndex("logs", "logs_at_idx", "at")
	assert.True(t, IsPartitionIndexCopy(logsIndex("logs_1", "logs_1_at_idx", "at"), parentIdx))
	assert.False(t, IsPartitionIndexCopy(logsIndex("logs_1", "logs_1_by_at", "at"), parentIdx))
	assert.False(t, IsPartitionIndexCopy(logsIndex("logs_1", "logs_1_at_idx", "at DESC"), parentIdx))
}

// A new partition's copy of its parent's index is created with the partition,
// so only its comment is written.
func TestDiffTables_newPartition_parentIndexCopy(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	current.Set("public.logs", logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")))
	desired.Set("public.logs", logsTable("logs", "", logsIndex("logs", "logs_at_idx", "at")))
	copied := logsIndex("logs_1", "logs_1_at_idx", "at")
	copied.Comment = new("copy")
	desired.Set("public.logs_1", logsTable("logs_1", "logs", copied))

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	require.Len(t, result.Stmts, 2)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE public.logs_1 PARTITION OF public.logs")
	assert.Equal(t, "COMMENT ON INDEX public.logs_1_at_idx IS 'copy';", result.Stmts[1])
}

func TestDiffTables_modifyPartitionedTable_addIndex(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := partitionedTable("logs", "", "logs_id_idx")
	ct.Indexes = orderedmap.New[string, *model.Index]()
	current.Set("public.logs", ct)
	desired.Set("public.logs", partitionedTable("logs", "", "logs_id_idx"))

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
	assert.Equal(t, []string{"CREATE INDEX logs_id_idx ON public.logs USING btree (id);"}, result.PartitionedIndexStmts)
}

// CONCURRENTLY on an index of a partitioned table stops the diff wherever the
// index would be created or dropped. A drop the policy skips runs nothing and
// is only reported.
func TestPartitionedIndexConcurrently(t *testing.T) {
	const wantErr = "index public.logs_id_idx: CONCURRENTLY is not supported on partitioned table public.logs"
	concurrentIndexes := func() *orderedmap.Map[string, *model.Index] {
		idx := partitionedTable("logs", "", "logs_id_idx").Indexes
		idx.Get("logs_id_idx").Concurrently = true
		return idx
	}
	empty := orderedmap.New[string, *model.Index]()

	t.Run("create", func(t *testing.T) {
		_, err := diffIndexes(empty, concurrentIndexes(), nil, nil, true, allowAllDrops{})
		require.EqualError(t, err, wantErr)
	})

	t.Run("drop", func(t *testing.T) {
		_, err := diffIndexes(concurrentIndexes(), empty, nil, nil, true, allowAllDrops{})
		require.EqualError(t, err, wantErr)
	})

	t.Run("skipped drop", func(t *testing.T) {
		result, err := diffIndexes(concurrentIndexes(), empty, nil, nil, true, denyAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, result.Stmts)
		assert.Equal(t, []string{"-- skipped: DROP INDEX CONCURRENTLY public.logs_id_idx;"}, result.DisallowedDropStmts)
	})

	t.Run("new table", func(t *testing.T) {
		tbl := partitionedTable("logs", "", "logs_id_idx")
		tbl.Indexes = concurrentIndexes()
		_, _, _, _, err := newTableExtras(tbl, nil)
		require.EqualError(t, err, wantErr)
	})

	t.Run("new table through DiffTables", func(t *testing.T) {
		tbl := partitionedTable("logs", "", "logs_id_idx")
		tbl.Indexes = concurrentIndexes()
		desired := orderedmap.New[string, *model.Table]()
		desired.Set("public.logs", tbl)
		_, err := DiffTables(orderedmap.New[string, *model.Table](), desired, allowAllDrops{})
		require.EqualError(t, err, wantErr)
	})

	t.Run("plain table", func(t *testing.T) {
		result, err := diffIndexes(empty, concurrentIndexes(), nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{"CREATE INDEX CONCURRENTLY logs_id_idx ON public.logs USING btree (id);"}, result.Stmts)
	})
}

// A rename directive naming a policy or trigger the table does not have
// stops the diff, on a plain table and on a partition child alike.
func TestDiffTables_RenameSourceMissing(t *testing.T) {
	tests := []struct {
		name    string
		table   func() *model.Table
		set     func(*model.Table)
		wantErr string
	}{
		{
			name:  "policy on plain table",
			table: func() *model.Table { return newTable("public", "events") },
			set: func(tbl *model.Table) {
				tbl.Policies.Set("p_new", newPolicy("p_new", 'r', withUsing("true"), renameFrom("p_old")))
			},
			wantErr: "rename source policy p_old not found",
		},
		{
			name:  "trigger on plain table",
			table: func() *model.Table { return newTable("public", "events") },
			set: func(tbl *model.Table) {
				tbl.Triggers = triggers(newTrigger("events_new", insertDef, withTriggerRenameFrom("events_old")))
			},
			wantErr: "rename source trigger events_old not found",
		},
		{
			name:  "policy on partition child",
			table: func() *model.Table { return partitionedTable("events_1", "events", "events_1_id_idx") },
			set: func(tbl *model.Table) {
				tbl.Policies.Set("p_new", newPolicy("p_new", 'r', withUsing("true"), renameFrom("p_old")))
			},
			wantErr: "rename source policy p_old not found",
		},
		{
			name:  "trigger on partition child",
			table: func() *model.Table { return partitionedTable("events_1", "events", "events_1_id_idx") },
			set: func(tbl *model.Table) {
				tbl.Triggers = triggers(newTrigger("events_new", insertDef, withTriggerRenameFrom("events_old")))
			},
			wantErr: "rename source trigger events_old not found",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cur := tc.table()
			des := tc.table()
			tc.set(des)
			current := orderedmap.New[string, *model.Table]()
			current.Set(cur.FQTN(), cur)
			desired := orderedmap.New[string, *model.Table]()
			desired.Set(des.FQTN(), des)

			_, err := DiffTables(current, desired, allowAllDrops{})
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestPartitionDepth(t *testing.T) {
	tables := orderedmap.New[string, *model.Table]()
	top := partitionedTable("m", "", "m_id_idx")
	mid := partitionedTable("m_1", "m", "m_1_id_idx")
	tables.Set("public.m", top)
	tables.Set("public.m_1", mid)

	assert.Equal(t, 0, partitionDepth(tables, top))
	assert.Equal(t, 1, partitionDepth(tables, mid))
	// A parent outside the map, as a filter leaves it, counts as one level
	// and ends the count, so the partition still comes before a top level.
	assert.Equal(t, 1, partitionDepth(tables, partitionedTable("x_1", "x", "x_1_id_idx")))
}

func TestIndexColumns(t *testing.T) {
	tables := orderedmap.New[string, *model.Table]()
	top := partitionedTable("m", "", "m_id_idx")
	top.Columns.Set("id", &model.Column{Name: "id", TypeName: "text"})
	mid := partitionedTable("m_1", "m", "m_1_id_idx")
	tables.Set("public.m", top)
	tables.Set("public.m_1", mid)
	leaf := partitionedTable("m_1_a", "m_1", "m_1_a_id_idx")
	current := newTable("public", "m_1_a")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "text", Collation: new(`"C"`)})

	assert.Same(t, top.Columns, indexColumns(tables, top, top))
	assert.Same(t, top.Columns, indexColumns(tables, leaf, current))
	// A filter that leaves the parent out leaves the child's own columns.
	orphan := partitionedTable("x_1", "x", "x_1_id_idx")
	assert.Same(t, current.Columns, indexColumns(tables, orphan, current))
}

func TestDiffTables_retypedColumns(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "t")
	ct.Columns.Set("a", &model.Column{Name: "a", TypeName: "integer"})
	ct.Columns.Set("b", &model.Column{Name: "b", TypeName: "text"})
	ct.Columns.Set("c", &model.Column{Name: "c", TypeName: "text"})
	current.Set("public.t", ct)
	dt := newTable("public", "t")
	dt.Columns.Set("a", &model.Column{Name: "a", TypeName: "bigint"})
	dt.Columns.Set("b", &model.Column{Name: "b", TypeName: "text", Collation: new(`"C"`)})
	dt.Columns.Set("c", &model.Column{Name: "c", TypeName: "text"})
	desired.Set("public.t", dt)

	// The change reaches every level of partitions, which declare no columns
	// of their own and are listed under the parent's column.
	cp := newTable("public", "t_1")
	cp.PartitionOf = new("public.t")
	cp.PartitionBound = new("DEFAULT")
	cp.Columns.Set("a", &model.Column{Name: "a", TypeName: "integer"})
	current.Set("public.t_1", cp)
	dp := newTable("public", "t_1")
	dp.PartitionOf = new("public.t")
	dp.PartitionBound = new("DEFAULT")
	dp.Columns.Set("a", &model.Column{Name: "a", TypeName: "bigint"})
	desired.Set("public.t_1", dp)
	cpp := newTable("public", "t_1_x")
	cpp.PartitionOf = new("public.t_1")
	cpp.PartitionBound = new("DEFAULT")
	current.Set("public.t_1_x", cpp)
	desired.Set("public.t_1_x", cpp)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []RetypedColumn{
		{Name: "public.t.a", Current: "public.t.a"},
		{Name: "public.t_1.a", Current: "public.t_1.a"},
		{Name: "public.t_1_x.a", Current: "public.t_1_x.a"},
		{Name: "public.t.b", Current: "public.t.b"},
		{Name: "public.t_1.b", Current: "public.t_1.b"},
		{Name: "public.t_1_x.b", Current: "public.t_1_x.b"},
	}, result.RetypedColumns)
}

func TestDiffTables_retypedColumns_renamed(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "t")
	ct.Columns.Set("n", &model.Column{Name: "n", TypeName: "integer"})
	ct.Columns.Set("k", &model.Column{Name: "k", TypeName: "integer"})
	current.Set("public.t", ct)

	// The catalog knows the renamed table and column by their old names. A
	// RenameFrom whose source is gone was applied earlier.
	dt := newTable("public", "u")
	dt.RenameFrom = new("public.t")
	dt.Columns.Set("m", &model.Column{Name: "m", TypeName: "bigint", RenameFrom: new("n")})
	dt.Columns.Set("k", &model.Column{Name: "k", TypeName: "bigint", RenameFrom: new("gone")})
	desired.Set("public.u", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []RetypedColumn{
		{Name: "public.u.m", Current: "public.t.n"},
		{Name: "public.u.k", Current: "public.t.k"},
	}, result.RetypedColumns)
}

func TestDiffTables_dropTable(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	current.Set("public.users", newTable("public", "users"))

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"DROP TABLE public.users;"}, result.DropStmts)
}

func TestDiffTables_dropTable_withFK(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	users := newTable("public", "users")
	current.Set("public.users", users)

	posts := newTable("public", "posts")
	posts.ForeignKeys.Set("posts_user_id_fkey", &model.ForeignKey{
		Name: "posts_user_id_fkey", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)",
		Schema: "public",
		Table:  "posts",
	})
	current.Set("public.posts", posts)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.posts DROP CONSTRAINT posts_user_id_fkey;"}, result.FKDropStmts)
	assert.Equal(t, []string{"DROP TABLE public.users;", "DROP TABLE public.posts;"}, result.DropStmts)
}

func TestDiffTables_renameTable_dropFK(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	users := newTable("public", "users")
	current.Set("public.users", users)
	desired.Set("public.users", newTable("public", "users"))

	posts := newTable("public", "posts")
	posts.ForeignKeys.Set("posts_user_id_fkey", &model.ForeignKey{
		Name: "posts_user_id_fkey", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)",
		Schema: "public",
		Table:  "posts",
	})
	current.Set("public.posts", posts)

	articles := newTable("public", "articles")
	articles.RenameFrom = new("public.posts")
	desired.Set("public.articles", articles)

	// FK drops run before the rename, so they name the table the old way.
	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.posts DROP CONSTRAINT posts_user_id_fkey;"}, result.FKDropStmts)
	assert.Equal(t, []string{"ALTER TABLE public.posts RENAME TO articles;"}, result.Stmts)
}

func TestDiffTables_dropTable_withFK_denied(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	users := newTable("public", "users")
	current.Set("public.users", users)

	posts := newTable("public", "posts")
	posts.ForeignKeys.Set("posts_user_id_fkey", &model.ForeignKey{
		Name: "posts_user_id_fkey", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)",
		Schema: "public",
		Table:  "posts",
	})
	current.Set("public.posts", posts)

	result, err := DiffTables(current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.FKDropStmts)
	assert.Empty(t, result.DropStmts)
	assert.Equal(t, []string{
		"-- skipped: DROP TABLE public.users;",
		"-- skipped: ALTER TABLE public.posts DROP CONSTRAINT posts_user_id_fkey;",
		"-- skipped: DROP TABLE public.posts;",
	}, result.DisallowedDropStmts)
}

func TestNormalizeDropChecker_nil(t *testing.T) {
	dc := normalizeDropChecker(nil)
	assert.False(t, dc.IsDropAllowed("table"))
}

func TestNormalizeDropChecker_nonNil(t *testing.T) {
	dc := normalizeDropChecker(allowAllDrops{})
	assert.True(t, dc.IsDropAllowed("table"))
}

func TestDiffTables_nilDropChecker(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	current.Set("public.users", newTable("public", "users"))

	// nil DropChecker should not panic, drops should be denied
	result, err := DiffTables(current, desired, nil)
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

func TestDiffTables_dropTable_denied(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	current.Set("public.users", newTable("public", "users"))

	result, err := DiffTables(current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
	assert.Empty(t, result.DropStmts)
	assert.Equal(t, []string{"-- skipped: DROP TABLE public.users;"}, result.DisallowedDropStmts)
}

func TestDiffColumns_dropColumn_denied(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	stmts, _, drops, disallowed, err := diffColumns("public.users", current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Empty(t, drops)
	assert.Equal(t, []string{"-- skipped: ALTER TABLE public.users DROP COLUMN name;"}, disallowed)
}

func TestDiffTables_noChange(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl1 := newTable("public", "users")
	tbl1.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	current.Set("public.users", tbl1)

	tbl2 := newTable("public", "users")
	tbl2.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	desired.Set("public.users", tbl2)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

// The sequence statement lands after every column statement, so a --bulk-alter
// run of ALTER TABLE on one table stays in a single statement.
func TestDiffColumns_serialWideningOrder(t *testing.T) {
	seq := "public.t_id_seq"
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "serial", NotNull: true, SerialSequence: &seq})
	current.Set("a", &model.Column{Name: "a", TypeName: "smallint"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "bigserial", NotNull: true})
	desired.Set("a", &model.Column{Name: "a", TypeName: "integer"})

	stmts, _, _, _, err := diffColumns("public.t", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.t ALTER COLUMN id SET DATA TYPE bigint;",
		"ALTER TABLE public.t ALTER COLUMN a SET DATA TYPE integer;",
		"ALTER SEQUENCE public.t_id_seq AS bigint;",
	}, stmts)
}

func TestDiffColumns_generatedToggle(t *testing.T) {
	// One side STORED GENERATED, the other not, must error; PostgreSQL
	// has no in-place toggle for GENERATED.
	current := orderedmap.New[string, *model.Column]()
	current.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * quantity"),
	})
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("total", &model.Column{
		Name:     "total",
		TypeName: "numeric(10,2)",
		NotNull:  true,
	})
	_, _, _, _, err := diffColumns("public.products", current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot toggle GENERATED")
}

func TestDiffColumns_generatedExpressionChange(t *testing.T) {
	// Both sides STORED GENERATED but the expression text differs: SET
	// EXPRESSION changes it in place.
	current := orderedmap.New[string, *model.Column]()
	current.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * quantity"),
	})
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * quantity * 2"),
	})
	stmts, _, _, _, err := diffColumns("public.products", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.products ALTER COLUMN total SET EXPRESSION AS (price * quantity * 2);"}, stmts)
}

func TestExpressionChangedColumns(t *testing.T) {
	current := newTable("public", "products")
	current.Columns.Set("total", &model.Column{Name: "total", TypeName: "numeric(10,2)", Generated: 's', Default: new("price * quantity")})
	current.Columns.Set("tax", &model.Column{Name: "tax", TypeName: "numeric(10,2)", Generated: 's', Default: new("price * 0.1")})
	current.Constraints.Set("products_price_check", &model.Constraint{
		Name: "products_price_check", Type: model.ConstraintType('c'), Definition: "CHECK (price > 0)",
	})

	desired := newTable("public", "products")
	desired.Columns.Set("total", &model.Column{Name: "total", TypeName: "numeric(10,2)", Generated: 's', Default: new("price * quantity * 2")})
	desired.Columns.Set("tax", &model.Column{Name: "tax", TypeName: "numeric(10,2)", Generated: 's', Default: new("price * 0.1")})

	// A CHECK does not stop SET EXPRESSION on a stored column.
	cols, err := expressionChangedColumns("public.products", current, desired)
	require.NoError(t, err)
	assert.Equal(t, []string{"public.products.total"}, cols)
}

func TestExpressionChangedColumns_virtualWithCheck(t *testing.T) {
	current := newTable("public", "products")
	current.Columns.Set("total", &model.Column{Name: "total", TypeName: "numeric(10,2)", Generated: 'v', Default: new("price * quantity")})
	current.Constraints.Set("products_price_check", &model.Constraint{
		Name: "products_price_check", Type: model.ConstraintType('c'), Definition: "CHECK (price > 0)",
	})

	desired := newTable("public", "products")
	desired.Columns.Set("total", &model.Column{Name: "total", TypeName: "numeric(10,2)", Generated: 'v', Default: new("price * quantity * 2")})

	_, err := expressionChangedColumns("public.products", current, desired)
	require.EqualError(t, err, "column public.products.total: PostgreSQL cannot change the expression of a virtual generated column on a table with a CHECK constraint")
}

func TestDiffColumns_generatedExpressionTopLevelCastAdded(t *testing.T) {
	// Adding a top-level cast on the desired side must NOT slip through;
	// the strict equalSelectExpr (no DEFAULT-style symmetric top-level
	// strip) reports the change. Regression for the Copilot review on
	// PR #207.
	current := orderedmap.New[string, *model.Column]()
	current.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * quantity"),
	})
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("(price * quantity)::numeric(10,2)"),
	})
	stmts, _, _, _, err := diffColumns("public.products", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.products ALTER COLUMN total SET EXPRESSION AS ((price * quantity)::numeric(10,2));"}, stmts)
}

func TestDiffColumns_generatedExpressionEqualCastAsymmetric(t *testing.T) {
	// Asymmetric cast (current has `::numeric` cast on a column that the
	// desired side leaves bare) must NOT trigger the error; equalSelectExpr
	// strips current-only TypeCasts.
	current := orderedmap.New[string, *model.Column]()
	current.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * (quantity)::numeric"),
	})
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("total", &model.Column{
		Name:      "total",
		TypeName:  "numeric(10,2)",
		Generated: 's',
		Default:   new("price * quantity"),
	})
	_, _, _, _, err := diffColumns("public.products", current, desired, allowAllDrops{})
	require.NoError(t, err)
}

func TestDiffColumns_addColumn(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ADD COLUMN name text NOT NULL;", stmts[0])
}

func TestDiffColumns_dropColumn(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	stmts, _, drops, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Equal(t, []string{"ALTER TABLE public.users DROP COLUMN name;"}, drops)
}

func TestDiffColumns_alterType(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "varchar(100)"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ALTER COLUMN name SET DATA TYPE text;", stmts[0])
}

func TestDiffColumns_typeModCaseOnly_noChange(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("zone", &model.Column{Name: "zone", TypeName: "geometry(Polygon,4326)"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("zone", &model.Column{Name: "zone", TypeName: "geometry(polygon,4326)"})

	stmts, _, _, _, err := diffColumns("public.moderation_zones", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffColumns_alterType_withCollation(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "varchar(100)"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Contains(t, stmts[0], `COLLATE "en_US"`)
}

func TestDiffColumns_alterCollation_change(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"fr_FR"`)})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER TABLE public.users ALTER COLUMN name SET DATA TYPE text COLLATE "fr_FR";`}, stmts)
}

func TestDiffColumns_alterCollation_add(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{`ALTER TABLE public.users ALTER COLUMN name SET DATA TYPE text COLLATE "en_US";`}, stmts)
}

func TestDiffColumns_alterCollation_drop(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN name SET DATA TYPE text;"}, stmts)
}

func TestDiffColumns_alterCollation_unchanged(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffColumns_alterDefault_set(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("age", &model.Column{Name: "age", TypeName: "integer"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("age", &model.Column{Name: "age", TypeName: "integer", Default: new("0")})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ALTER COLUMN age SET DEFAULT 0;", stmts[0])
}

func TestDiffColumns_alterDefault_drop(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("age", &model.Column{Name: "age", TypeName: "integer", Default: new("0")})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("age", &model.Column{Name: "age", TypeName: "integer"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ALTER COLUMN age DROP DEFAULT;", stmts[0])
}

func TestDiffColumns_alterNotNull_set(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ALTER COLUMN name SET NOT NULL;", stmts[0])
}

func TestDiffColumns_alterNotNull_drop(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text"})

	stmts, notNullDrops, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL;"}, notNullDrops)
}

func TestDiffColumns_renameNotNullConstraint(t *testing.T) {
	oldName := "users_name_nn_old"
	newName := "users_name_nn_new"

	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &oldName})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &newName})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users RENAME CONSTRAINT users_name_nn_old TO users_name_nn_new;"}, stmts)
}

func TestDiffColumns_notNullName_sameName_isNoOp(t *testing.T) {
	name := "users_name_nn"

	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffColumns_notNullName_addOrDrop_isNoOp(t *testing.T) {
	name := "users_name_nn"

	// Adding a name to an existing unnamed NOT NULL: no-op in v1.
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)

	// Dropping a name from a named NOT NULL: also no-op in v1.
	current = orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	desired = orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	stmts, _, _, _, err = diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffColumns_renameNotNullConstraint_skipsIdentityColumn(t *testing.T) {
	// Identity columns are implicitly NOT NULL, and Table.SQL / addColumnSQL
	// intentionally do not render "CONSTRAINT <name> NOT NULL" on identity
	// columns. The rename branch must therefore also skip them; emitting a
	// RENAME CONSTRAINT here would surface a name the dumper hides.
	oldName := "users_id_nn_old"
	newName := "users_id_nn_new"

	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{
		Name: "id", TypeName: "integer", NotNull: true,
		NotNullName: &oldName, Identity: model.ColumnIdentity('a'),
	})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{
		Name: "id", TypeName: "integer", NotNull: true,
		NotNullName: &newName, Identity: model.ColumnIdentity('a'),
	})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffColumns_setNotNull_withDesiredName_ignoresName(t *testing.T) {
	// Nullable -> NOT NULL with explicit desired name. v1 emits SET NOT NULL only;
	// the name is not applied (it would require PG18's standalone ADD CONSTRAINT
	// NOT NULL syntax).
	name := "users_name_nn"

	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN name SET NOT NULL;"}, stmts)
}

func TestDiffColumns_dropNotNull_loseCurrentName(t *testing.T) {
	// NOT NULL with explicit current name -> nullable. DROP NOT NULL implicitly
	// drops the constraint (and the name with it).
	name := "users_name_nn"

	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: &name})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", TypeName: "text"})

	stmts, notNullDrops, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL;"}, notNullDrops)
}

func TestDiffColumns_addColumn_withNotNullName(t *testing.T) {
	name := "users_email_nn"

	current := orderedmap.New[string, *model.Column]()
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullName: &name})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users ADD COLUMN email text CONSTRAINT users_email_nn NOT NULL;"}, stmts)
}

func TestDiffColumns_identitySkipsNotNull(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", Identity: model.ColumnIdentity('a')})

	stmts, notNullDrops, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Empty(t, notNullDrops)
}

func TestNotNullValiditySQL_addNotValid(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullNotValid: true})
	desired.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullNotValid: true, NotNullName: new("users_email_nn")})

	stmts, added := notNullValiditySQL("public.users", "users", current, desired)
	assert.Equal(t, []string{
		"ALTER TABLE public.users ADD CONSTRAINT users_name_not_null NOT NULL name NOT VALID;",
		"ALTER TABLE public.users ADD CONSTRAINT users_email_nn NOT NULL email NOT VALID;",
	}, stmts)
	assert.False(t, added)
}

func TestNotNullValiditySQL_viaNotValid(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})

	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullViaNotValid: true})
	// A new column is added NOT NULL, so the directive does nothing for it.
	desired.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullViaNotValid: true})

	stmts, added := notNullValiditySQL("public.users", "users", current, desired)
	assert.Equal(t, []string{
		"ALTER TABLE public.users ADD CONSTRAINT users_name_not_null NOT NULL name NOT VALID;",
		"ALTER TABLE public.users VALIDATE CONSTRAINT users_name_not_null;",
	}, stmts)
	assert.True(t, added)
}

func TestNotNullValiditySQL_validate(t *testing.T) {
	tests := []struct {
		name        string
		currentName *string
		desiredName *string
		want        string
	}{
		{"unnamed", nil, nil, "old_users_name_not_null"},
		{"current name", new("users_name_nn"), nil, "users_name_nn"},
		{"both named", new("users_name_nn"), new("users_name_nn2"), "users_name_nn2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			current := newTable("public", "old_users")
			current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullNotValid: true, NotNullName: tc.currentName})

			desired := newTable("public", "users")
			desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullName: tc.desiredName})

			stmts, added := notNullValiditySQL("public.users", "old_users", current, desired)
			assert.Equal(t, []string{"ALTER TABLE public.users VALIDATE CONSTRAINT " + tc.want + ";"}, stmts)
			assert.False(t, added)
		})
	}
}

func TestNotNullValiditySQL_validatedToNotValid(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true})

	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullNotValid: true})

	stmts, added := notNullValiditySQL("public.users", "users", current, desired)
	assert.Equal(t, []string{
		"ALTER TABLE public.users ALTER COLUMN name DROP NOT NULL;",
		"ALTER TABLE public.users ADD CONSTRAINT users_name_not_null NOT NULL name NOT VALID;",
	}, stmts)
	assert.False(t, added)
}

func TestNotNullValiditySQL_noChange(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullNotValid: true})

	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, NotNullNotValid: true, Identity: model.ColumnIdentity('a')})
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullNotValid: true})

	stmts, added := notNullValiditySQL("public.users", "users", current, desired)
	assert.Empty(t, stmts)
	assert.False(t, added)
}

func TestDiffTables_notNullViaNotValid(t *testing.T) {
	cur := newTable("public", "users")
	cur.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})
	des := newTable("public", "users")
	des.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, NotNullViaNotValid: true})

	current := orderedmap.New[string, *model.Table]()
	current.Set("public.users", cur)
	desired := orderedmap.New[string, *model.Table]()
	desired.Set("public.users", des)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.True(t, result.HasNotNullViaNotValid)
	assert.Equal(t, []string{
		"ALTER TABLE public.users ADD CONSTRAINT users_name_not_null NOT NULL name NOT VALID;",
		"ALTER TABLE public.users VALIDATE CONSTRAINT users_name_not_null;",
	}, result.Stmts)
}

func TestAddColumnSQL_basic(t *testing.T) {
	col := &model.Column{Name: "name", TypeName: "text", NotNull: true}
	assert.Equal(t, "ALTER TABLE public.users ADD COLUMN name text NOT NULL;", addColumnSQL("public.users", col))
}

func TestAddColumnSQL_withDefault(t *testing.T) {
	col := &model.Column{Name: "active", TypeName: "boolean", Default: new("true")}
	assert.Equal(t, "ALTER TABLE public.users ADD COLUMN active boolean DEFAULT true;", addColumnSQL("public.users", col))
}

func TestAddColumnSQL_withCollation(t *testing.T) {
	col := &model.Column{Name: "name", TypeName: "text", Collation: new(`"en_US"`)}
	assert.Contains(t, addColumnSQL("public.users", col), `COLLATE "en_US"`)
}

func TestAddColumnSQL_identityAlways(t *testing.T) {
	col := &model.Column{Name: "id", TypeName: "integer", Identity: model.ColumnIdentity('a')}
	sql := addColumnSQL("public.users", col)
	assert.Contains(t, sql, "GENERATED ALWAYS AS IDENTITY")
	assert.NotContains(t, sql, "NOT NULL")
}

func TestAddColumnSQL_identityByDefault(t *testing.T) {
	col := &model.Column{Name: "id", TypeName: "integer", Identity: model.ColumnIdentity('d')}
	assert.Contains(t, addColumnSQL("public.users", col), "GENERATED BY DEFAULT AS IDENTITY")
}

func TestAddColumnSQL_generatedStored(t *testing.T) {
	col := &model.Column{Name: "full", TypeName: "text", Generated: model.ColumnGenerated('s'), Default: new("first || last")}
	assert.Contains(t, addColumnSQL("public.users", col), "GENERATED ALWAYS AS (first || last) STORED")
}

func TestAddColumnSQL_identitySequenceOptions(t *testing.T) {
	col := &model.Column{
		Name:     "id",
		TypeName: "bigint",
		Identity: model.ColumnIdentity('a'),
		IdentitySeq: &model.IdentitySequence{
			Start: 50, Min: 1, Max: 9223372036854775807, Increment: 2, Cache: 10,
		},
	}
	assert.Equal(t,
		"ALTER TABLE public.users ADD COLUMN id bigint GENERATED ALWAYS AS IDENTITY (START WITH 50 INCREMENT BY 2 CACHE 10);",
		addColumnSQL("public.users", col))
}

func TestIdentitySeqClauses(t *testing.T) {
	def := new(model.DefaultIdentitySequence("integer", 1))

	tests := []struct {
		name     string
		current  *model.IdentitySequence
		desired  *model.IdentitySequence
		expected []string
	}{
		{
			name:    "one side is not an identity column",
			current: nil,
			desired: def,
		},
		{
			name:    "unchanged",
			current: def,
			desired: new(model.DefaultIdentitySequence("integer", 1)),
		},
		{
			name:    "every option changes",
			current: def,
			desired: &model.IdentitySequence{
				Start: 100, Min: 10, Max: 1000, Increment: 5, Cache: 20, Cycle: true,
			},
			expected: []string{
				"SET START WITH 100",
				"SET INCREMENT BY 5",
				"SET MINVALUE 10",
				"SET MAXVALUE 1000",
				"SET CACHE 20",
				"SET CYCLE",
			},
		},
		{
			name: "back to the defaults",
			current: &model.IdentitySequence{
				Start: 100, Min: 1, Max: 2147483647, Increment: 1, Cache: 1, Cycle: true,
			},
			desired:  def,
			expected: []string{"SET START WITH 1", "SET NO CYCLE"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, identitySeqClauses(tt.current, tt.desired))
		})
	}
}

func TestDiffConstraints_add(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age > 0);"}, stmts)
}

func TestDiffConstraints_drop(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users DROP CONSTRAINT chk_age;"}, stmts)
}

func TestDiffConstraints_drop_denied(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()

	stmts, _, disallowed, _, err := diffConstraintStmts("public.users", current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
	assert.Equal(t, []string{"-- skipped: ALTER TABLE public.users DROP CONSTRAINT chk_age;"}, disallowed)
}

func TestDiffConstraints_change_denied_alwaysExecutes(t *testing.T) {
	// Definition changes go through DROP+ADD regardless of policy because
	// PostgreSQL has no ALTER CONSTRAINT for definitions.
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age >= 18)", Validated: true})

	stmts, _, disallowed, _, err := diffConstraintStmts("public.users", current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, disallowed)
	assert.Equal(t, []string{
		"ALTER TABLE public.users DROP CONSTRAINT chk_age;",
		"ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age >= 18);",
	}, stmts)
}

func TestDiffConstraints_change(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age >= 18)", Validated: true})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_age;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age >= 18);", stmts[1])
}

func TestDiffConstraints_addNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: false})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age > 0) NOT VALID;", stmts[0])
}

func TestDiffConstraints_validatedToNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: false})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_age;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age > 0) NOT VALID;", stmts[1])
}

func TestDiffConstraints_notValidToValidated(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: false})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users VALIDATE CONSTRAINT chk_age;", stmts[0])
}

func TestDiffConstraints_bothNotValid_noChange(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: false})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: false})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_changeDefinitionAndValidated(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_age", &model.Constraint{Name: "chk_age", Definition: "CHECK (age >= 18)", Validated: false})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_age;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_age CHECK (age >= 18) NOT VALID;", stmts[1])
}

func TestDiffConstraints_renameAndNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_old", &model.Constraint{Name: "chk_old", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age > 0)", Validated: false, RenameFrom: new("chk_old")})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_old;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_new CHECK (age > 0) NOT VALID;", stmts[1])
}

func TestDiffConstraints_renameAndChangeDefinition(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_old", &model.Constraint{Name: "chk_old", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age >= 18)", Validated: true, RenameFrom: new("chk_old")})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_old;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_new CHECK (age >= 18);", stmts[1])
}

func TestDiffConstraints_renameAndValidate(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_old", &model.Constraint{Name: "chk_old", Definition: "CHECK (age > 0)", Validated: false})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age > 0)", Validated: true, RenameFrom: new("chk_old")})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users RENAME CONSTRAINT chk_old TO chk_new;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users VALIDATE CONSTRAINT chk_new;", stmts[1])
}

func TestDiffConstraints_renameOnly(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_old", &model.Constraint{Name: "chk_old", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age > 0)", Validated: true, RenameFrom: new("chk_old")})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users RENAME CONSTRAINT chk_old TO chk_new;", stmts[0])
}

func TestDiffConstraints_renameAlreadyAppliedAndNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age > 0)", Validated: false, RenameFrom: new("chk_old")})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_new;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_new CHECK (age > 0) NOT VALID;", stmts[1])
}

func TestSameConstraintDef_usingIndex(t *testing.T) {
	current := &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('u'), Definition: "UNIQUE (email)", Validated: true}

	// The promotion renames the index to the constraint's name, so the index
	// the desired form names never survives to compare against: an existing
	// constraint of the same name, type and deferral satisfies the form.
	usingIndex := &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('u'), Definition: "UNIQUE USING INDEX users_email_idx", IndexName: "users_email_idx", Validated: true}
	assert.True(t, sameConstraintDef(current, usingIndex))

	primaryKey := &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('p'), Definition: "PRIMARY KEY USING INDEX users_email_idx", IndexName: "users_email_idx", Validated: true}
	assert.False(t, sameConstraintDef(current, primaryKey))

	deferrable := &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('u'), Definition: "UNIQUE USING INDEX users_email_idx DEFERRABLE", IndexName: "users_email_idx", Deferrable: true, Validated: true}
	assert.False(t, sameConstraintDef(current, deferrable))
}

func TestUsingIndexNames(t *testing.T) {
	cons := orderedmap.New[string, *model.Constraint]()
	cons.Set("users_pkey", &model.Constraint{Name: "users_pkey", Type: model.ConstraintType('p'), Definition: "PRIMARY KEY (id)"})
	assert.Nil(t, usingIndexNames(orderedmap.New[string, *model.Constraint](), cons))

	cons.Set("users_email_key", &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('u'), Definition: "UNIQUE USING INDEX users_email_key", IndexName: "users_email_key"})
	assert.Equal(t, map[string]bool{"users_email_key": false}, usingIndexNames(orderedmap.New[string, *model.Constraint](), cons))

	// Once the constraint exists, it has taken the index over.
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("users_email_key", &model.Constraint{Name: "users_email_key", Type: model.ConstraintType('u'), Definition: "UNIQUE (email)"})
	assert.Equal(t, map[string]bool{"users_email_key": true}, usingIndexNames(current, cons))
}

func TestDiffConstraints_usingIndexAddApart(t *testing.T) {
	// The ADD of a USING INDEX constraint comes back apart, so the caller can
	// put it after the CREATE INDEX of the index it takes over.
	current := orderedmap.New[string, *model.Constraint]()
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("users_pkey", &model.Constraint{Name: "users_pkey", Type: model.ConstraintType('p'), Definition: "PRIMARY KEY USING INDEX users_id_idx", IndexName: "users_id_idx", Validated: true})
	desired.Set("users_name_check", &model.Constraint{Name: "users_name_check", Type: model.ConstraintType('c'), Definition: "CHECK (name <> '')", Validated: true})

	stmts, _, _, usingIndexStmts, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users ADD CONSTRAINT users_name_check CHECK (name <> '');"}, stmts)
	assert.Equal(t, []string{"ALTER TABLE public.users ADD CONSTRAINT users_pkey PRIMARY KEY USING INDEX users_id_idx;"}, usingIndexStmts)
}

func TestDiffIndexes_addTakenOverInPlan(t *testing.T) {
	// A USING INDEX constraint the plan adds needs its index created first.
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("users_email_idx", &model.Index{Schema: "public", Name: "users_email_idx", Definition: "CREATE UNIQUE INDEX users_email_idx ON public.users USING btree (email)"})

	idxResult, err := diffIndexes(current, desired, nil, map[string]bool{"users_email_idx": false}, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE UNIQUE INDEX users_email_idx ON public.users USING btree (email);"}, idxResult.Stmts)
}

func TestDiffIndexes_dropConsumedByUsingIndex(t *testing.T) {
	// The index a desired USING INDEX constraint takes over is not dropped,
	// even when the index-drop policy would allow it.
	current := orderedmap.New[string, *model.Index]()
	current.Set("users_email_key", &model.Index{Schema: "public", Name: "users_email_key", Definition: "CREATE UNIQUE INDEX users_email_key ON public.users USING btree (email)"})
	desired := orderedmap.New[string, *model.Index]()

	idxResult, err := diffIndexes(current, desired, nil, map[string]bool{"users_email_key": true}, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.Stmts)
	assert.Empty(t, idxResult.DisallowedDropStmts)
}

func TestDiffIndexes_addConsumedByUsingIndex(t *testing.T) {
	// The index a desired USING INDEX constraint owns is not read back as a
	// plain index, so its declaration next to the constraint is not a
	// missing index.
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("users_email_idx", &model.Index{Schema: "public", Name: "users_email_idx", Definition: "CREATE UNIQUE INDEX users_email_idx ON public.users USING btree (email)"})

	idxResult, err := diffIndexes(current, desired, nil, map[string]bool{"users_email_idx": true}, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.Stmts)
}

func TestDiffIndexes_add(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE INDEX idx_name ON public.users USING btree (name);"}, idxResult.Stmts)
}

func TestDiffIndexes_drop(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"DROP INDEX public.idx_name;"}, idxResult.Stmts)
}

func TestDiffIndexes_dropAttached(t *testing.T) {
	// Removed from desired or changed, an attached index is left to its
	// parent's index either way.
	current := orderedmap.New[string, *model.Index]()
	current.Set("logs_2025_at_idx", &model.Index{Schema: "public", Name: "logs_2025_at_idx", Definition: "CREATE INDEX logs_2025_at_idx ON public.logs_2025 USING btree (at)", Attached: true})
	current.Set("logs_2025_id_idx", &model.Index{Schema: "public", Name: "logs_2025_id_idx", Definition: "CREATE INDEX logs_2025_id_idx ON public.logs_2025 USING btree (id)", Attached: true})
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("logs_2025_id_idx", &model.Index{Schema: "public", Name: "logs_2025_id_idx", Definition: "CREATE INDEX logs_2025_id_idx ON public.logs_2025 USING btree (id, at)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, denyAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE INDEX logs_2025_id_idx ON public.logs_2025 USING btree (id, at);"}, idxResult.Stmts)
	assert.Empty(t, idxResult.DisallowedDropStmts)
}

func TestDiffIndexes_drop_denied(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()

	idxResult, err := diffIndexes(current, desired, nil, nil, false, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.Stmts)
	assert.Equal(t, []string{"-- skipped: DROP INDEX public.idx_name;"}, idxResult.DisallowedDropStmts)
}

func TestDiffIndexes_change_denied_alwaysExecutes(t *testing.T) {
	// Definition changes go through DROP+CREATE regardless of policy because
	// PostgreSQL has no ALTER INDEX for definitions.
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING hash (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.DisallowedDropStmts)
	assert.Len(t, idxResult.Stmts, 2)
	assert.Equal(t, "DROP INDEX public.idx_name;", idxResult.Stmts[0])
}

func TestDiffIndexes_change(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING hash (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, idxResult.Stmts, 2)
	assert.Equal(t, "DROP INDEX public.idx_name;", idxResult.Stmts[0])
	assert.Equal(t, "CREATE INDEX idx_name ON public.users USING hash (name);", idxResult.Stmts[1])
}

func TestDiffIndexes_comment(t *testing.T) {
	const def = "CREATE INDEX idx_name ON public.users USING btree (name)"

	t.Run("added", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def, Comment: new("Lookup by name")})

		idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{"COMMENT ON INDEX public.idx_name IS 'Lookup by name';"}, idxResult.Stmts)
	})

	t.Run("removed", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def, Comment: new("Lookup by name")})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def})

		idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{"COMMENT ON INDEX public.idx_name IS NULL;"}, idxResult.Stmts)
	})

	t.Run("unchanged", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def, Comment: new("Lookup by name")})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def, Comment: new("Lookup by name")})

		idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, idxResult.Stmts)
	})

	t.Run("recreated", func(t *testing.T) {
		// The recreate takes the comment with it, so the same comment on both
		// sides still has to be applied again.
		current := orderedmap.New[string, *model.Index]()
		current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: def, Comment: new("Lookup by name")})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("idx_name", &model.Index{
			Schema: "public", Name: "idx_name",
			Definition: "CREATE INDEX idx_name ON public.users USING hash (name)",
			Comment:    new("Lookup by name"),
		})

		idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"DROP INDEX public.idx_name;",
			"CREATE INDEX idx_name ON public.users USING hash (name);",
			"COMMENT ON INDEX public.idx_name IS 'Lookup by name';",
		}, idxResult.Stmts)
	})
}

func TestDiffIndexes_add_uniqueConcurrently_perDirective(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE UNIQUE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE UNIQUE INDEX CONCURRENTLY idx_name ON public.users USING btree (name);"}, idxResult.Stmts)
}

func TestDiffIndexes_add_perIndexConcurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE INDEX CONCURRENTLY idx_name ON public.users USING btree (name);"}, idxResult.Stmts)
}

func TestDiffIndexes_drop_pureDrop_neverConcurrently(t *testing.T) {
	// Pure drops (index removed from desired) never use CONCURRENTLY because
	// catalog-derived indexes don't carry the Concurrently directive.
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"DROP INDEX public.idx_name;"}, idxResult.Stmts)
}

func TestDiffIndexes_drop_pureDrop_currentConcurrentlyForced(t *testing.T) {
	// When setConcurrentlyDirectives sets Concurrently on the current
	// index, the pure-drop branch falls back to that flag and emits
	// DROP INDEX CONCURRENTLY.
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})
	desired := orderedmap.New[string, *model.Index]()

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"DROP INDEX CONCURRENTLY public.idx_name;"}, idxResult.Stmts)
	assert.True(t, idxResult.HasConcurrently)
}

func TestDiffIndexes_change_perIndexConcurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING hash (name)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, idxResult.Stmts, 2)
	assert.Equal(t, "DROP INDEX CONCURRENTLY public.idx_name;", idxResult.Stmts[0])
	assert.Equal(t, "CREATE INDEX CONCURRENTLY idx_name ON public.users USING hash (name);", idxResult.Stmts[1])
}

func TestDiffIndexes_mixedConcurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})
	desired.Set("idx_email", &model.Index{Schema: "public", Name: "idx_email", Definition: "CREATE INDEX idx_email ON public.users USING btree (email)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, idxResult.Stmts, 2)
	assert.Equal(t, "CREATE INDEX CONCURRENTLY idx_name ON public.users USING btree (name);", idxResult.Stmts[0])
	assert.Equal(t, "CREATE INDEX idx_email ON public.users USING btree (email);", idxResult.Stmts[1])
}

func TestDiffIndexes_rename_perIndexConcurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: "CREATE INDEX old_idx ON public.users USING btree (name)"})

	oldName := "old_idx"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	// Rename should NOT use CONCURRENTLY even with per-index directive
	assert.Equal(t, []string{"ALTER INDEX public.old_idx RENAME TO new_idx;"}, idxResult.Stmts)
	assert.False(t, idxResult.HasConcurrently)
}

func TestDiffIndexes_partialIndex_concurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_active", &model.Index{Schema: "public", Name: "idx_active", Definition: "CREATE INDEX idx_active ON public.users USING btree (name) WHERE (active = true)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, idxResult.Stmts, 1)
	assert.Contains(t, idxResult.Stmts[0], "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, idxResult.Stmts[0], "WHERE")
	assert.True(t, idxResult.HasConcurrently)
}

func TestDiffIndexes_expressionIndex_concurrently(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_lower", &model.Index{Schema: "public", Name: "idx_lower", Definition: "CREATE INDEX idx_lower ON public.users USING btree (lower(name))", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, idxResult.Stmts, 1)
	assert.Contains(t, idxResult.Stmts[0], "CREATE INDEX CONCURRENTLY")
	assert.Contains(t, idxResult.Stmts[0], "lower")
	assert.True(t, idxResult.HasConcurrently)
}

func TestDiffIndexes_hasConcurrently_directive(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx_name", &model.Index{Schema: "public", Name: "idx_name", Definition: "CREATE INDEX idx_name ON public.users USING btree (name)", Concurrently: true})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.True(t, idxResult.HasConcurrently)
}

func TestCreateIndexSQL_parseError(t *testing.T) {
	_, err := createIndexSQL("NOT VALID SQL {{{{", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse index definition")
}

func TestCreateIndexSQL_notIndexStmt(t *testing.T) {
	_, err := createIndexSQL("SELECT 1", true)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected IndexStmt")
}

func TestDropIndexSQL_concurrently(t *testing.T) {
	stmt, err := dropIndexSQL("public", "idx_name", true)
	require.NoError(t, err)
	assert.Equal(t, "DROP INDEX CONCURRENTLY public.idx_name;", stmt)
}

func TestDropIndexSQL_noConcurrently(t *testing.T) {
	stmt, err := dropIndexSQL("public", "idx_name", false)
	require.NoError(t, err)
	assert.Equal(t, "DROP INDEX public.idx_name;", stmt)
}

func TestDiffForeignKeys_add(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})

	_, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id);", addStmts[0])
}

func TestDiffForeignKeys_addNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})

	_, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) NOT VALID;", addStmts[0])
}

func TestDiffForeignKeys_drop(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.orders DROP CONSTRAINT fk_user;"}, dropStmts)
	assert.Empty(t, addStmts)
}

func TestDiffForeignKeys_drop_denied(t *testing.T) {
	// Pure FK removals (FK absent from desired while the owning table stays)
	// honor --allow-drop=foreign_key.
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()

	dropStmts, addStmts, disallowed, err := diffForeignKeys("public.orders", "public", false, current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Empty(t, addStmts)
	assert.Equal(t, []string{"-- skipped: ALTER TABLE public.orders DROP CONSTRAINT fk_user;"}, disallowed)
}

func TestDiffForeignKeys_change_denied_alwaysExecutes(t *testing.T) {
	// FK definition changes still go through DROP+ADD even when foreign_key
	// drops are denied.
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", Validated: true,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, disallowed, err := diffForeignKeys("public.orders", "public", false, current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, disallowed)
	assert.Equal(t, []string{"ALTER TABLE public.orders DROP CONSTRAINT fk_user;"}, dropStmts)
	require.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;", addStmts[0])
}

func TestDiffForeignKeys_renamedAndChanged_denied_alwaysExecutes(t *testing.T) {
	// Renamed FK with definition change -> DROP (old name) + ADD (new name).
	// The new name is in desired so it's not a "pure removal"; deny does not
	// suppress it.
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_old", &model.ForeignKey{
		Name: "fk_old", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", Validated: true, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, disallowed, err := diffForeignKeys("public.orders", "public", false, current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, disallowed)
	assert.Equal(t, []string{"ALTER TABLE public.orders DROP CONSTRAINT fk_old;"}, dropStmts)
	require.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_new FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;", addStmts[0])
}

func TestDiffConstraints_renamedAndChanged_denied_alwaysExecutes(t *testing.T) {
	// Renamed-with-definition-change goes through DROP (old name) + ADD (new
	// name). Since the new name still exists in desired, it is not a "pure
	// removal" and is not suppressed by the deny policy.
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_old", &model.Constraint{Name: "chk_old", Definition: "CHECK (age > 0)", Validated: true})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_new", &model.Constraint{Name: "chk_new", Definition: "CHECK (age >= 18)", Validated: true, RenameFrom: new("chk_old")})

	stmts, _, disallowed, _, err := diffConstraintStmts("public.users", current, desired, denyAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, disallowed)
	require.Len(t, stmts, 2)
	assert.Equal(t, "ALTER TABLE public.users DROP CONSTRAINT chk_old;", stmts[0])
	assert.Equal(t, "ALTER TABLE public.users ADD CONSTRAINT chk_new CHECK (age >= 18);", stmts[1])
}

func TestDiffComments_tableComment_add(t *testing.T) {
	current := newTable("public", "users")
	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Comment = new("Users table")

	stmts := diffComments(current, desired)
	assert.Equal(t, []string{"COMMENT ON TABLE public.users IS 'Users table';"}, stmts)
}

func TestDiffComments_tableComment_drop(t *testing.T) {
	current := newTable("public", "users")
	current.Comment = new("Users table")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	stmts := diffComments(current, desired)
	assert.Equal(t, []string{"COMMENT ON TABLE public.users IS NULL;"}, stmts)
}

func TestDiffComments_columnComment_add(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})
	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", Comment: new("User name")})

	stmts := diffComments(current, desired)
	assert.Equal(t, []string{"COMMENT ON COLUMN public.users.name IS 'User name';"}, stmts)
}

func TestDiffComments_columnComment_drop(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", Comment: new("User name")})
	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})

	stmts := diffComments(current, desired)
	assert.Equal(t, []string{"COMMENT ON COLUMN public.users.name IS NULL;"}, stmts)
}

func TestDiffComments_newColumn(t *testing.T) {
	current := newTable("public", "users")
	desired := newTable("public", "users")
	desired.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", Comment: new("new col comment")})

	stmts := diffComments(current, desired)
	assert.Len(t, stmts, 1)
	assert.Equal(t, "COMMENT ON COLUMN public.users.name IS 'new col comment';", stmts[0])
}

func TestEqualTypeName(t *testing.T) {
	assert.True(t, equalTypeName("integer", "integer", "public"))
	assert.True(t, equalTypeName("serial", "integer", "public"))
	assert.True(t, equalTypeName("integer", "serial", "public"))
	assert.True(t, equalTypeName("bigserial", "bigint", "public"))
	assert.True(t, equalTypeName("smallserial", "smallint", "public"))
	assert.False(t, equalTypeName("integer", "text", "public"))
	// A schema-qualified user type matches the unqualified form the catalog
	// reports for a type in the search path.
	assert.True(t, equalTypeName("public.addr", "addr", "public"))
	assert.True(t, equalTypeName("addr", "public.addr", "public"))
	assert.True(t, equalTypeName("public.addr[]", "addr[]", "public"))
	// A different-named type still differs.
	assert.False(t, equalTypeName("public.addr", "public.other", "public"))
	// A quoted schema qualifier is stripped too.
	assert.True(t, equalTypeName(`"My Schema".addr`, "addr", `"My Schema"`))
	// The catalog reports a modifier the way the type writes it back, which
	// need not match the case PostgreSQL parsed the declaration with.
	assert.True(t, equalTypeName("geometry(Polygon,4326)", "geometry(polygon,4326)", "public"))
	assert.True(t, equalTypeName("geometry(Polygon,4326)[]", "geometry(polygon,4326)[]", "public"))
	assert.True(t, equalTypeName("public.geometry(Polygon,4326)", "geometry(polygon,4326)", "public"))
	assert.False(t, equalTypeName("geometry(Polygon,4326)", "geometry(point,4326)", "public"))
	// The type name is not folded, so two quoted names differing in case are
	// still two types.
	assert.False(t, equalTypeName(`"Addr"`, `"addr"`, "public"))
}

func TestEqualTypeName_Exported(t *testing.T) {
	assert.True(t, EqualTypeName("serial", "integer", "public"))
	assert.False(t, EqualTypeName("integer", "text", "public"))
}

func TestNormalizeCheckExpr_Exported(t *testing.T) {
	result, con, err := pgast.ParseConstraintDefStrict("CHECK (iv = ANY (ARRAY['01:00:00'::interval, '02:00:00'::interval]))")
	require.NoError(t, err)
	con.RawExpr = NormalizeCheckExpr(con.RawExpr)
	def, err := pgast.DeparseConstraintDef(result)
	require.NoError(t, err)
	assert.Equal(t, "CHECK (iv IN ('01:00:00'::interval, '02:00:00'::interval))", def)
}

func TestFoldTypeMod(t *testing.T) {
	assert.Equal(t, "geometry(polygon,4326)", foldTypeMod("geometry(Polygon,4326)"))
	// A type name without a modifier is untouched, quoted or not.
	assert.Equal(t, "integer", foldTypeMod("integer"))
	assert.Equal(t, `"MyType"`, foldTypeMod(`"MyType"`))
	// Only the modifier is folded; the type name keeps its case.
	assert.Equal(t, `"MyType"(3)`, foldTypeMod(`"MyType"(3)`))
	// An array bound follows the modifier and is folded with it.
	assert.Equal(t, "geometry(polygon,4326)[]", foldTypeMod("geometry(Polygon,4326)[]"))
}

func TestSchemaOf(t *testing.T) {
	assert.Equal(t, "public", schemaOf("public.people"))
	assert.Equal(t, `"My Schema"`, schemaOf(`"My Schema".people`))
	// A quoted schema containing a dot: the dot inside quotes is not a separator.
	assert.Equal(t, `"a.b"`, schemaOf(`"a.b".people`))
	// No top-level dot yields "".
	assert.Empty(t, schemaOf("people"))
}

func TestEqualDefault(t *testing.T) {
	assert.True(t, equalDefault(nil, nil))
	assert.False(t, equalDefault(new("0"), nil))
	assert.False(t, equalDefault(nil, new("0")))
	assert.True(t, equalDefault(new("0"), new("0")))
	assert.True(t, equalDefault(new("'hello'::text"), new("'hello'")))
	assert.False(t, equalDefault(new("0"), new("1")))
}

func TestEqualDefault_nullMatchesNone(t *testing.T) {
	// PostgreSQL stores no default for a NULL constant of the column's type.
	assert.True(t, equalDefault(nil, new("NULL")))
	assert.True(t, equalDefault(nil, new("NULL::integer")))
	assert.False(t, equalDefault(new("NULL::character varying"), nil))
	assert.False(t, equalDefault(nil, new("'NULL'")))
}

func TestEqualDefault_Exported(t *testing.T) {
	assert.True(t, EqualDefault(new("nextval('s'::regclass)"), new("nextval('s'::regclass)")))
	assert.False(t, EqualDefault(new("nextval('s'::regclass)"), new("0")))
}

func TestEqualDefault_distinctFromNull(t *testing.T) {
	// A DEFAULT is stored through the same rewrite. It cannot name a column,
	// so both operands are constants.
	assert.True(t, equalDefault(new("('x' IS NOT NULL)"), new("('x' IS DISTINCT FROM NULL)")))
}

func TestEqualDefault_currentTimeCastStripped(t *testing.T) {
	// pg_get_expr emits `'00:00:00'::time without time zone` on a time column
	// DEFAULT; user typically writes the bare literal.
	assert.True(t, equalDefault(
		new("'00:00:00'::time without time zone"),
		new("'00:00:00'"),
	))
}

func TestEqualDefault_currentDateCastStripped(t *testing.T) {
	assert.True(t, equalDefault(
		new("'2020-01-01'::date"),
		new("'2020-01-01'"),
	))
}

func TestEqualDefault_currentTimestampCastStripped(t *testing.T) {
	assert.True(t, equalDefault(
		new("'2020-01-01 00:00:00'::timestamp without time zone"),
		new("'2020-01-01 00:00:00'"),
	))
}

func TestEqualDefault_currentNegativeIntCastStripped(t *testing.T) {
	// Negative integer DEFAULT: DB emits `'-40'::integer`, user writes `-40`.
	// Requires the numeric Sval->Ival coercion alongside the cast strip.
	assert.True(t, equalDefault(
		new("'-40'::integer"),
		new("-40"),
	))
}

func TestEqualDefault_currentNumericFloatCastStripped(t *testing.T) {
	assert.True(t, equalDefault(
		new("'12.34'::numeric"),
		new("12.34"),
	))
}

func TestEqualDefault_currentNestedCastStripped(t *testing.T) {
	// Cast nested inside an expression (e.g. `(now() - '18 years'::interval)`):
	// top-level is AExpr, not TypeCast, so the old parseDefault top-level strip
	// didn't reach this position.
	assert.True(t, equalDefault(
		new("now() - '18 years'::interval"),
		new("now() - '18 years'"),
	))
}

func TestEqualDefault_expressionCastToTextLike(t *testing.T) {
	// The text-like cast strip must not hide a change of an expression cast
	// to or from a text-like type.
	assert.False(t, equalDefault(new("(now())::date"), new("now()::text")))
	assert.False(t, equalDefault(new("(now())::date"), new("now()::varchar")))
	assert.False(t, equalDefault(new("(now())::text"), new("now()::date")))
	assert.True(t, equalDefault(new("(now())::text"), new("now()::text")))
	assert.True(t, equalDefault(new("(now())::character varying"), new("now()::varchar")))
	assert.True(t, equalDefault(new("(now())::character varying(5)"), new("now()::varchar(5)")))
	// A schema named text is not a text cast.
	assert.True(t, equalDefault(new("(lower('X'::text))::status"), new("lower('X')::text.status")))
}

func TestEqualDefault_bothExplicitCastsMatch(t *testing.T) {
	assert.True(t, equalDefault(
		new("'0'::integer"),
		new("'0'::integer"),
	))
}

func TestEqualDefault_currentStringCastVsDesiredNumericCast(t *testing.T) {
	// Asymmetric A_Const kind under matching top-level casts: current's
	// cast wraps an Sval ("0"), desired's cast wraps an Ival (0). Both
	// casts get stripped symmetrically; the Sval->numeric coercion must
	// look through the peer's still-present TypeCast to decide that the
	// peer "will be" numeric after its own strip; otherwise the surviving
	// Sval `'0'` diffs against the desired bare `0`.
	assert.True(t, equalDefault(
		new("'0'::integer"),
		new("0::integer"),
	))
}

func TestEqualDefault_castsDifferTypesStillEqual(t *testing.T) {
	// Unlike equalConstraintDef, equalDefault treats `'0'::bigint` and
	// `'0'::integer` as equal: the symmetric top-level cast strip applies
	// to both sides (pg_get_expr always wraps DEFAULTs in a cast, and the
	// column type; not the literal's cast; drives the eventual storage),
	// so the two collapse to the same `'0'` and compare equal.
	assert.True(t, equalDefault(
		new("'0'::bigint"),
		new("'0'::integer"),
	))
}

func TestEqualDefault_desiredCastCurrentBareStillEqual(t *testing.T) {
	// Symmetric top-level cast strip also covers the reverse direction:
	// user wrote `0::integer` but DB stored the value natively without a
	// cast (pg_get_expr returns just `0`). They compare equal so this case
	// does not produce a perpetual SET DEFAULT diff loop on every apply.
	assert.True(t, equalDefault(
		new("0"),
		new("0::integer"),
	))
}

func TestEqualDefault_currentBigintCastStripped(t *testing.T) {
	// Bigint values that don't fit in int32 take the Fval fallback path
	// inside numericAConstFromString; verify the coerce still matches
	// the user's bare numeric.
	assert.True(t, equalDefault(
		new("'9000000000'::bigint"),
		new("9000000000"),
	))
}

func TestEqualDefault_currentLargeNumericCastStripped(t *testing.T) {
	// Numeric literals beyond float64 range exercise the ErrRange-accept
	// branch in numericAConstFromString.
	assert.True(t, equalDefault(
		new("'1e400'::numeric"),
		new("1e400"),
	))
}

func TestEqualDefault_customNumericNamedTypeNotCoerced(t *testing.T) {
	// Same guard as the CHECK-constraint version: a user-defined type
	// matching a built-in numeric name does not gate the Sval->numeric
	// coercion, so the surviving Sval still compares unequal to a
	// desired bare integer.
	assert.False(t, equalDefault(
		new("'0'::myapp.int4"),
		new("0"),
	))
}

// A cast on an expression stays in the catalog only when it was written and
// changes something, so it is compared rather than stripped.
func TestEqualDefault_expressionCast(t *testing.T) {
	cur := "(now())::timestamp(0) with time zone"

	t.Run("same cast", func(t *testing.T) {
		assert.True(t, equalDefault(new(cur), new("now()::timestamp(0) with time zone")))
		assert.True(t, equalDefault(new(cur), new("now()::timestamptz(0)")))
	})

	t.Run("time zone dropped", func(t *testing.T) {
		assert.False(t, equalDefault(new(cur), new("now()::timestamp(0)")))
	})

	t.Run("precision changed", func(t *testing.T) {
		assert.False(t, equalDefault(new(cur), new("now()::timestamp(3) with time zone")))
	})

	t.Run("internal type name", func(t *testing.T) {
		assert.True(t, equalDefault(new("(length('x'::text))::bigint"), new("length('x')::int8")))
	})

	t.Run("user-defined type", func(t *testing.T) {
		// The catalog leaves out a schema on the search_path.
		assert.True(t, equalDefault(new("(lower('X'::text))::status"), new("lower('X')::public.status")))
		assert.False(t, equalDefault(new("(lower('X'::text))::status"), new("lower('X')::public.mood")))
	})

	t.Run("other type", func(t *testing.T) {
		assert.False(t, equalDefault(new("(now())::date"), new("now()::timestamp")))
	})

	t.Run("cast removed", func(t *testing.T) {
		assert.False(t, equalDefault(new("(now())::date"), new("now()")))
	})

	t.Run("literal on one side", func(t *testing.T) {
		assert.False(t, equalDefault(new("(now())::date"), new("'2020-01-01'::date")))
		assert.False(t, equalDefault(new("'2020-01-01'::date"), new("now()::date")))
	})

	t.Run("cast on a cast", func(t *testing.T) {
		assert.True(t, equalDefault(new("('now'::text)::date"), new("'now'::text::date")))
	})

	t.Run("cast that changes nothing", func(t *testing.T) {
		// PostgreSQL drops it, so the catalog has none.
		assert.True(t, equalDefault(new("now()"), new("now()::timestamptz")))
	})
}

func TestCompareFKDef_formatting(t *testing.T) {
	a := "FOREIGN KEY (user_id) REFERENCES users(id)"
	b := "FOREIGN KEY (user_id) REFERENCES users (id)"
	equal, _ := compareFKDef(a, b, "public", "public", "public")
	assert.True(t, equal)
}

func TestCompareFKDef_different(t *testing.T) {
	a := "FOREIGN KEY (user_id) REFERENCES users(id)"
	b := "FOREIGN KEY (user_id) REFERENCES orders(id)"
	equal, deferralOnly := compareFKDef(a, b, "public", "public", "public")
	assert.False(t, equal)
	assert.False(t, deferralOnly)
}

func TestDiffTables_newTable_withForeignKey(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "orders")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.ForeignKeys.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired.Set("public.orders", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, result.Stmts, 1)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE")
	assert.Len(t, result.FKAddStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id);", result.FKAddStmts[0])
}

func TestCompareFKDef_implicitPublicSchema(t *testing.T) {
	a := "FOREIGN KEY (user_id) REFERENCES users(id)"
	b := "FOREIGN KEY (user_id) REFERENCES public.users(id)"
	equal, _ := compareFKDef(a, b, "public", "public", "public")
	assert.True(t, equal)
}

func TestCompareFKDef_implicitNonPublicSchema(t *testing.T) {
	a := "FOREIGN KEY (item_id) REFERENCES items(id)"
	b := "FOREIGN KEY (item_id) REFERENCES myapp.items(id)"
	equal, _ := compareFKDef(a, b, "myapp", "myapp", "myapp")
	assert.True(t, equal)
}

func TestCompareFKDef_implicitNonPublicSchema_different(t *testing.T) {
	a := "FOREIGN KEY (item_id) REFERENCES items(id)"
	b := "FOREIGN KEY (item_id) REFERENCES other.items(id)"
	equal, _ := compareFKDef(a, b, "myapp", "myapp", "myapp")
	assert.False(t, equal)
}

// A bare reference and a qualified one, apart from the deferral clause: the
// bare side's RefSchema and the owning schema both find the match.
func TestCompareFKDef_bareDeferralOnly(t *testing.T) {
	const bare = "FOREIGN KEY (base_id) REFERENCES base(id)"
	const deferred = "FOREIGN KEY (base_id) REFERENCES public.base(id) DEFERRABLE"

	equal, deferralOnly := compareFKDef(bare, deferred, "public", "public", "app")
	assert.False(t, equal)
	assert.True(t, deferralOnly)

	equal, deferralOnly = compareFKDef(deferred, bare, "public", "app", "public")
	assert.False(t, equal)
	assert.True(t, deferralOnly)

	equal, deferralOnly = compareFKDef(bare, "FOREIGN KEY (base_id) REFERENCES other.base(id) DEFERRABLE", "public", "other", "app")
	assert.False(t, equal)
	assert.False(t, deferralOnly)
}

func TestCompareFKDef_parseError(t *testing.T) {
	// When both fail to parse, falls back to string comparison
	equal, deferralOnly := compareFKDef("not sql", "not sql", "public", "public", "public")
	assert.True(t, equal)
	assert.False(t, deferralOnly)

	equal, _ = compareFKDef("not sql", "other", "public", "public", "public")
	assert.False(t, equal)
}

func TestEqualDefault_parseError(t *testing.T) {
	// When both fail to parse, falls back to string comparison
	assert.True(t, equalDefault(new(")))invalid"), new(")))invalid")))
	assert.False(t, equalDefault(new(")))invalid"), new(")))other")))
}

func TestEqualViewDef_parseError(t *testing.T) {
	// When normalization fails, falls back to string comparison
	assert.True(t, equalViewDef(")))invalid", ")))invalid"))
	assert.False(t, equalViewDef(")))invalid", ")))other"))
}

func TestDiffForeignKeys_change(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", Validated: true,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, append(dropStmts, addStmts...), 2)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_user;", dropStmts[0])
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;", addStmts[0])
}

// A key in app referencing base: the catalog prints the reference bare when
// its schema is on the search_path, and a missing schema is filled from the
// key's own RefSchema or from the owning table's.
func TestDiffForeignKeys_crossSchemaRef(t *testing.T) {
	fk := func(def, refSchema string) *orderedmap.Map[string, *model.ForeignKey] {
		m := orderedmap.New[string, *model.ForeignKey]()
		m.Set("item_base_id_fkey", &model.ForeignKey{
			Name: "item_base_id_fkey", Definition: def, Validated: true,
			Schema: "app", Table: "item",
			RefSchema: new(refSchema), RefTable: new("base"),
		})
		return m
	}
	const bare = "FOREIGN KEY (base_id) REFERENCES base(id)"

	tests := []struct {
		name    string
		current *orderedmap.Map[string, *model.ForeignKey]
		desired *orderedmap.Map[string, *model.ForeignKey]
		changed bool
	}{
		{"qualified", fk(bare, "public"), fk("FOREIGN KEY (base_id) REFERENCES public.base(id)", "public"), false},
		// Both bare: both resolve through the search_path, whatever the
		// parser took for the default schema.
		{"both bare", fk(bare, "public"), fk(bare, "app"), false},
		// A hand-written bare name for a table in the owning table's schema
		// matches the catalog's qualified one, whatever the parser took it for.
		{"bare in owning schema", fk("FOREIGN KEY (base_id) REFERENCES app.base(id)", "app"), fk(bare, "public"), false},
		// The catalog qualifies public.base under an empty search_path, and a
		// bare desired name the parser put in public matches it.
		{"bare desired in public", fk("FOREIGN KEY (base_id) REFERENCES public.base(id)", "public"), fk(bare, "public"), false},
		{"moved to another schema", fk(bare, "public"), fk("FOREIGN KEY (base_id) REFERENCES other.base(id)", "other"), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dropStmts, addStmts, _, err := diffForeignKeys("app.item", "app", false, tt.current, tt.desired, allowAllDrops{})
			require.NoError(t, err)
			if tt.changed {
				assert.Equal(t, []string{"ALTER TABLE app.item DROP CONSTRAINT item_base_id_fkey;"}, dropStmts)
				assert.Len(t, addStmts, 1)
			} else {
				assert.Empty(t, append(dropStmts, addStmts...))
			}
		})
	}
}

func TestDiffForeignKeys_validatedToNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, dropStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_user;", dropStmts[0])
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) NOT VALID;", addStmts[0])
}

func TestDiffForeignKeys_notValidToValidated(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders VALIDATE CONSTRAINT fk_user;", addStmts[0])
}

func TestDiffForeignKeys_deferral(t *testing.T) {
	const plain = "FOREIGN KEY (user_id) REFERENCES users(id)"
	const deferred = "FOREIGN KEY (user_id) REFERENCES users(id) DEFERRABLE INITIALLY DEFERRED"

	fk := func(def string, deferrable, deferredMode, validated, inherited bool) *model.ForeignKey {
		f := &model.ForeignKey{Schema: "public", Table: "orders"}
		f.Name = "fk_user"
		f.Definition = def
		f.Deferrable = deferrable
		f.Deferred = deferredMode
		f.Validated = validated
		f.Inherited = inherited
		return f
	}
	run := func(currentFk, desiredFk *model.ForeignKey) (drop, add []string) {
		current := orderedmap.New[string, *model.ForeignKey]()
		current.Set("fk_user", currentFk)
		desired := orderedmap.New[string, *model.ForeignKey]()
		desired.Set("fk_user", desiredFk)
		dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
		require.NoError(t, err)
		return dropStmts, addStmts
	}

	t.Run("added", func(t *testing.T) {
		drop, add := run(fk(plain, false, false, true, false), fk(deferred, true, true, true, false))
		assert.Empty(t, drop)
		assert.Equal(t, []string{"ALTER TABLE public.orders ALTER CONSTRAINT fk_user DEFERRABLE INITIALLY DEFERRED;"}, add)
	})

	t.Run("removed", func(t *testing.T) {
		drop, add := run(fk(deferred, true, true, true, false), fk(plain, false, false, true, false))
		assert.Empty(t, drop)
		assert.Equal(t, []string{"ALTER TABLE public.orders ALTER CONSTRAINT fk_user NOT DEFERRABLE;"}, add)
	})

	t.Run("initially immediate", func(t *testing.T) {
		immediate := "FOREIGN KEY (user_id) REFERENCES users(id) DEFERRABLE"
		drop, add := run(fk(deferred, true, true, true, false), fk(immediate, true, false, true, false))
		assert.Empty(t, drop)
		assert.Equal(t, []string{"ALTER TABLE public.orders ALTER CONSTRAINT fk_user DEFERRABLE;"}, add)
	})

	t.Run("validated alongside", func(t *testing.T) {
		drop, add := run(fk(plain, false, false, false, false), fk(deferred, true, true, true, false))
		assert.Empty(t, drop)
		assert.Equal(t, []string{
			"ALTER TABLE public.orders ALTER CONSTRAINT fk_user DEFERRABLE INITIALLY DEFERRED;",
			"ALTER TABLE public.orders VALIDATE CONSTRAINT fk_user;",
		}, add)
	})

	t.Run("becomes not valid", func(t *testing.T) {
		drop, add := run(fk(plain, false, false, true, false), fk(deferred, true, true, false, false))
		assert.Equal(t, []string{"ALTER TABLE public.orders DROP CONSTRAINT fk_user;"}, drop)
		require.Len(t, add, 1)
		assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) DEFERRABLE INITIALLY DEFERRED NOT VALID;", add[0])
	})

	t.Run("partition copy is left alone", func(t *testing.T) {
		drop, add := run(fk(plain, false, false, true, true), fk(deferred, true, true, true, false))
		assert.Empty(t, drop)
		assert.Empty(t, add)
	})

	t.Run("partition copy is left alone when it is also validated", func(t *testing.T) {
		// A NOT VALID key on a partitioned table needs 18. The parent's
		// VALIDATE reaches the copy the way its ALTER does, so the copy takes
		// neither statement.
		drop, add := run(fk(plain, false, false, false, true), fk(deferred, true, true, true, false))
		assert.Empty(t, drop)
		assert.Empty(t, add)
	})

	t.Run("definition change still recreates", func(t *testing.T) {
		cascade := "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED"
		drop, add := run(fk(plain, false, false, true, false), fk(cascade, true, true, true, false))
		assert.Equal(t, []string{"ALTER TABLE public.orders DROP CONSTRAINT fk_user;"}, drop)
		require.Len(t, add, 1)
		assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED;", add[0])
	})
}

// A partition's copy of the parent's key takes no statement, whether the
// definition changed or the desired schema dropped the key altogether.
func TestDiffForeignKeys_partitionCopy(t *testing.T) {
	copyFk := func() *model.ForeignKey {
		f := &model.ForeignKey{Schema: "public", Table: "orders_2025"}
		f.Name = "fk_user"
		f.Definition = "FOREIGN KEY (user_id) REFERENCES users(id)"
		f.Validated = true
		f.Inherited = true
		return f
	}

	t.Run("definition change", func(t *testing.T) {
		current := orderedmap.New[string, *model.ForeignKey]()
		current.Set("fk_user", copyFk())
		desired := orderedmap.New[string, *model.ForeignKey]()
		changed := copyFk()
		changed.Inherited = false
		changed.Definition = "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE"
		desired.Set("fk_user", changed)

		drop, add, _, err := diffForeignKeys("public.orders_2025", "public", false, current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, drop)
		assert.Empty(t, add)
	})

	t.Run("dropped", func(t *testing.T) {
		current := orderedmap.New[string, *model.ForeignKey]()
		current.Set("fk_user", copyFk())
		desired := orderedmap.New[string, *model.ForeignKey]()

		drop, add, disallowed, err := diffForeignKeys("public.orders_2025", "public", false, current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, drop)
		assert.Empty(t, add)
		assert.Empty(t, disallowed)
	})

	t.Run("dropped with drops denied", func(t *testing.T) {
		// The copy is not a drop the policy has to allow or skip, so it is
		// not reported as one either.
		current := orderedmap.New[string, *model.ForeignKey]()
		current.Set("fk_user", copyFk())
		desired := orderedmap.New[string, *model.ForeignKey]()

		drop, add, disallowed, err := diffForeignKeys("public.orders_2025", "public", false, current, desired, denyAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, drop)
		assert.Empty(t, add)
		assert.Empty(t, disallowed)
	})
}

// The deferral half of compareFKDef: the clause alone separates two
// definitions, or something else does.
func TestCompareFKDef_deferralOnly(t *testing.T) {
	const plain = "FOREIGN KEY (user_id) REFERENCES users(id)"
	const deferred = "FOREIGN KEY (user_id) REFERENCES users(id) DEFERRABLE INITIALLY DEFERRED"

	equal, deferralOnly := compareFKDef(plain, deferred, "public", "public", "public")
	assert.False(t, equal)
	assert.True(t, deferralOnly)

	equal, deferralOnly = compareFKDef(plain, "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE DEFERRABLE", "public", "public", "public")
	assert.False(t, equal)
	assert.False(t, deferralOnly)

	// Two identical definitions are equal, which is not the same answer as
	// the deferral clause being all that differs.
	equal, deferralOnly = compareFKDef(deferred, deferred, "public", "public", "public")
	assert.True(t, equal)
	assert.False(t, deferralOnly)
}

func TestDiffForeignKeys_bothNotValid_noChange(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Empty(t, addStmts)
}

func TestDiffForeignKeys_changeDefinitionAndValidated(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", Validated: false,
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, dropStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_user;", dropStmts[0])
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE NOT VALID;", addStmts[0])
}

func TestDiffForeignKeys_renameAndValidate(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_old", &model.ForeignKey{
		Name: "fk_old", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Len(t, addStmts, 2)
	assert.Equal(t, "ALTER TABLE public.orders RENAME CONSTRAINT fk_old TO fk_new;", addStmts[0])
	assert.Equal(t, "ALTER TABLE public.orders VALIDATE CONSTRAINT fk_new;", addStmts[1])
}

func TestDiffForeignKeys_renameOnly(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_old", &model.ForeignKey{
		Name: "fk_old", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders RENAME CONSTRAINT fk_old TO fk_new;", addStmts[0])
}

func TestDiffForeignKeys_renameAndNotValid(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_old", &model.ForeignKey{
		Name: "fk_old", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, dropStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_old;", dropStmts[0])
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_new FOREIGN KEY (user_id) REFERENCES users(id) NOT VALID;", addStmts[0])
}

func TestDiffForeignKeys_renameAlreadyAppliedAndNotValid(t *testing.T) {
	// Rename fk_old->fk_new was already applied in DB (current has fk_new).
	// Desired still has RenameFrom but also changes Validated.
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: false, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, dropStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_new;", dropStmts[0])
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_new FOREIGN KEY (user_id) REFERENCES users(id) NOT VALID;", addStmts[0])
}

func TestDiffForeignKeys_renameAndChangeDefinition(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk_old", &model.ForeignKey{
		Name: "fk_old", Definition: "FOREIGN KEY (user_id) REFERENCES users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", Definition: "FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE", Validated: true, RenameFrom: new("fk_old"),
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, dropStmts, 1)
	assert.Equal(t, "ALTER TABLE public.orders DROP CONSTRAINT fk_old;", dropStmts[0])
	assert.Len(t, addStmts, 1)
	assert.Equal(t, "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_new FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;", addStmts[0])
}

func TestDiffTable_partitionChild(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"

	current := newTable("public", "events_2024")
	current.PartitionOf = &parent
	current.PartitionBound = &bound

	desired := newTable("public", "events_2024")
	desired.PartitionOf = &parent
	desired.PartitionBound = &bound
	desired.Indexes.Set("idx_new", &model.Index{Schema: "public", Name: "idx_new", Definition: "CREATE INDEX idx_new ON public.events_2024 (id)"})

	tableResult, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.NoError(t, err)
	assert.Len(t, tableResult.Stmts, 1)
	assert.Contains(t, tableResult.Stmts[0], "CREATE INDEX idx_new")
}

func TestDiffTable_checkDropAfterSetNotNull(t *testing.T) {
	newUsers := func() (*model.Table, *model.Table) {
		current := newTable("public", "users")
		current.Columns.Set("email", &model.Column{Name: "email", TypeName: "text"})
		current.Columns.Set("code", &model.Column{Name: "code", TypeName: "integer"})
		current.Constraints.Set("users_email_check", &model.Constraint{
			Name: "users_email_check", Type: model.ConstraintType('c'),
			Definition: "CHECK ((email IS NOT NULL))", Validated: true,
		})

		desired := newTable("public", "users")
		desired.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true})
		desired.Columns.Set("code", &model.Column{Name: "code", TypeName: "integer"})
		return current, desired
	}

	t.Run("after the column statements", func(t *testing.T) {
		current, desired := newUsers()
		result, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT users_email_check;",
		}, result.Stmts)
	})

	t.Run("before them on a table with a type change", func(t *testing.T) {
		current, desired := newUsers()
		desired.Columns.Get("code").TypeName = "bigint"
		result, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"ALTER TABLE public.users DROP CONSTRAINT users_email_check;",
			"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
			"ALTER TABLE public.users ALTER COLUMN code SET DATA TYPE bigint;",
		}, result.Stmts)
	})
}

func TestNotNullViaCheckSQL(t *testing.T) {
	newPair := func() (*model.Table, *model.Table) {
		current := newTable("public", "users")
		current.Columns.Set("email", &model.Column{Name: "email", TypeName: "text"})
		desired := newTable("public", "users")
		desired.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullViaCheck: true})
		return current, desired
	}
	check := func(validated bool) *model.Constraint {
		return &model.Constraint{
			Name: "users_email_not_null_check", Type: model.ConstraintType('c'),
			Definition: "CHECK ((email IS NOT NULL))", Validated: validated,
		}
	}

	t.Run("adds, validates, sets and drops", func(t *testing.T) {
		current, desired := newPair()
		stmts, setNotNull, names := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ADD CONSTRAINT users_email_not_null_check CHECK (email IS NOT NULL) NOT VALID;",
			"ALTER TABLE public.users VALIDATE CONSTRAINT users_email_not_null_check;",
			"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT users_email_not_null_check;",
		}, stmts)
		assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;"}, setNotNull)
		assert.Empty(t, names)
	})

	t.Run("resumes after a NOT VALID check", func(t *testing.T) {
		current, desired := newPair()
		current.Constraints.Set("users_email_not_null_check", check(false))
		stmts, _, names := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{
			"ALTER TABLE public.users VALIDATE CONSTRAINT users_email_not_null_check;",
			"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT users_email_not_null_check;",
		}, stmts)
		assert.Equal(t, map[string]bool{"users_email_not_null_check": true}, names)
	})

	t.Run("resumes after a validated check", func(t *testing.T) {
		current, desired := newPair()
		current.Constraints.Set("users_email_not_null_check", check(true))
		stmts, _, _ := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT users_email_not_null_check;",
		}, stmts)
	})

	t.Run("drops a check left after SET NOT NULL", func(t *testing.T) {
		current, desired := newPair()
		current.Columns.Get("email").NotNull = true
		current.Constraints.Set("users_email_not_null_check", check(true))
		stmts, setNotNull, _ := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{"ALTER TABLE public.users DROP CONSTRAINT users_email_not_null_check;"}, stmts)
		assert.Empty(t, setNotNull)
	})

	t.Run("renamed column", func(t *testing.T) {
		current, _ := newPair()
		old := "email"
		desired := newTable("public", "users")
		desired.Columns.Set("mail", &model.Column{Name: "mail", TypeName: "text", NotNull: true, NotNullViaCheck: true, RenameFrom: &old})
		stmts, _, _ := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ADD CONSTRAINT users_mail_not_null_check CHECK (mail IS NOT NULL) NOT VALID;",
			"ALTER TABLE public.users VALIDATE CONSTRAINT users_mail_not_null_check;",
			"ALTER TABLE public.users ALTER COLUMN mail SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT users_mail_not_null_check;",
		}, stmts)
	})

	t.Run("long names are shortened", func(t *testing.T) {
		long := strings.Repeat("c", 60)
		current := newTable("public", "users")
		current.Columns.Set(long, &model.Column{Name: long, TypeName: "text"})
		desired := newTable("public", "users")
		desired.Columns.Set(long, &model.Column{Name: long, TypeName: "text", NotNull: true, NotNullViaCheck: true})
		stmts, _, _ := notNullViaCheckSQL("public.users", current, desired)
		name := "users_" + strings.Repeat("c", 42) + "_not_null_check"
		assert.Len(t, name, 63)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ADD CONSTRAINT " + name + " CHECK (" + long + " IS NOT NULL) NOT VALID;",
			"ALTER TABLE public.users VALIDATE CONSTRAINT " + name + ";",
			"ALTER TABLE public.users ALTER COLUMN " + long + " SET NOT NULL;",
			"ALTER TABLE public.users DROP CONSTRAINT " + name + ";",
		}, stmts)
	})

	t.Run("a plain SET NOT NULL when desired declares the check", func(t *testing.T) {
		current, desired := newPair()
		desired.Constraints.Set("users_email_not_null_check", check(true))
		stmts, setNotNull, names := notNullViaCheckSQL("public.users", current, desired)
		assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;"}, stmts)
		assert.Empty(t, setNotNull)
		assert.Empty(t, names)
	})

	t.Run("another constraint holds the name", func(t *testing.T) {
		for name, con := range map[string]*model.Constraint{
			"unique": {Name: "users_email_not_null_check", Type: model.ConstraintType('u'), Definition: "UNIQUE (email)", Validated: true},
			"other check": {
				Name: "users_email_not_null_check", Type: model.ConstraintType('c'),
				Definition: "CHECK ((email <> ''::text))", Validated: true,
			},
			"check on another column": {
				Name: "users_email_not_null_check", Type: model.ConstraintType('c'),
				Definition: "CHECK ((name IS NOT NULL))", Validated: true,
			},
		} {
			t.Run(name, func(t *testing.T) {
				current, desired := newPair()
				current.Constraints.Set("users_email_not_null_check", con)
				stmts, setNotNull, names := notNullViaCheckSQL("public.users", current, desired)
				assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;"}, stmts)
				assert.Empty(t, setNotNull)
				assert.Empty(t, names)

				current.Columns.Get("email").NotNull = true
				stmts, _, names = notNullViaCheckSQL("public.users", current, desired)
				assert.Empty(t, stmts)
				assert.Empty(t, names)
			})
		}
	})

	t.Run("nothing to do", func(t *testing.T) {
		for name, edit := range map[string]func(current, desired *model.Table){
			"column already NOT NULL": func(current, _ *model.Table) { current.Columns.Get("email").NotNull = true },
			"desired column nullable": func(_, desired *model.Table) { desired.Columns.Get("email").NotNull = false },
			"no directive":            func(_, desired *model.Table) { desired.Columns.Get("email").NotNullViaCheck = false },
			"identity": func(_, desired *model.Table) {
				desired.Columns.Get("email").Identity = model.ColumnIdentity('a')
			},
			"new column": func(current, _ *model.Table) {
				current.Columns = orderedmap.New[string, *model.Column]()
			},
		} {
			t.Run(name, func(t *testing.T) {
				current, desired := newPair()
				edit(current, desired)
				stmts, _, _ := notNullViaCheckSQL("public.users", current, desired)
				assert.Empty(t, stmts)
			})
		}
	})
}

func TestDiffTable_notNullViaCheck(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("email", &model.Column{Name: "email", TypeName: "text"})
	current.Constraints.Set("users_email_not_null_check", &model.Constraint{
		Name: "users_email_not_null_check", Type: model.ConstraintType('c'),
		Definition: "CHECK ((email IS NOT NULL))", Validated: false,
	})
	current.Constraints.Set("users_email_check", &model.Constraint{
		Name: "users_email_check", Type: model.ConstraintType('c'),
		Definition: "CHECK ((email <> ''::text))", Validated: true,
	})
	desired := newTable("public", "users")
	desired.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullViaCheck: true})
	desired.Constraints.Set("users_email_check", &model.Constraint{
		Name: "users_email_check", Type: model.ConstraintType('c'),
		Definition: "CHECK ((email <> ''::text))", Validated: true,
	})

	// The CHECK the directive owns is not a drop the policy gates.
	result, err := diffTable(current, desired, current.Name, nil, denyAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.users VALIDATE CONSTRAINT users_email_not_null_check;",
		"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;",
		"ALTER TABLE public.users DROP CONSTRAINT users_email_not_null_check;",
	}, result.Stmts)
	assert.Empty(t, result.DisallowedDropStmts)
	assert.Equal(t, []string{"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;"}, result.ViaCheckSetNotNull)
}

func TestDiffTables_notNullViaCheck(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	ct := newTable("public", "users")
	ct.Columns.Set("email", &model.Column{Name: "email", TypeName: "text"})
	current.Set("public.users", ct)
	desired := orderedmap.New[string, *model.Table]()
	dt := newTable("public", "users")
	dt.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullViaCheck: true})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.True(t, result.HasNotNullViaCheck)
	assert.Equal(t, map[string]bool{"ALTER TABLE public.users ALTER COLUMN email SET NOT NULL;": true}, result.StandaloneStmts)
}

func TestDiffColumns_backfill(t *testing.T) {
	fill := "''"

	t.Run("new column", func(t *testing.T) {
		current := orderedmap.New[string, *model.Column]()
		current.Set("id", &model.Column{Name: "id", TypeName: "integer"})
		desired := orderedmap.New[string, *model.Column]()
		desired.Set("id", &model.Column{Name: "id", TypeName: "integer"})
		desired.Set("note", &model.Column{Name: "note", TypeName: "text", NotNull: true, Backfill: &fill})

		stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"ALTER TABLE public.users ADD COLUMN note text DEFAULT '' NOT NULL;",
			"ALTER TABLE public.users ALTER COLUMN note DROP DEFAULT;",
		}, stmts)
	})

	// The directive does nothing to a column that exists, so it can stay in
	// the file after the apply.
	t.Run("existing column", func(t *testing.T) {
		current := orderedmap.New[string, *model.Column]()
		current.Set("note", &model.Column{Name: "note", TypeName: "text", NotNull: true})
		desired := orderedmap.New[string, *model.Column]()
		desired.Set("note", &model.Column{Name: "note", TypeName: "text", NotNull: true, Backfill: &fill})

		stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, stmts)
	})
}

func TestDiffTables_backfill(t *testing.T) {
	fill := "0"
	current := orderedmap.New[string, *model.Table]()
	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct)
	desired := orderedmap.New[string, *model.Table]()
	dt := newTable("public", "users")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Columns.Set("n", &model.Column{Name: "n", TypeName: "integer", NotNull: true, Backfill: &fill})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"ALTER TABLE public.users ALTER COLUMN n DROP DEFAULT;": true}, result.StandaloneStmts)
	assert.False(t, result.HasNotNullViaCheck)
}

func TestTableRetyped(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("code", &model.Column{Name: "code", TypeName: "integer"})

	desired := newTable("public", "users")
	desired.Columns.Set("code", &model.Column{Name: "code", TypeName: "integer"})
	assert.False(t, tableRetyped("public.users", current, desired))

	old := "code"
	desired = newTable("public", "users")
	desired.Columns.Set("new_code", &model.Column{Name: "new_code", TypeName: "bigint", RenameFrom: &old})
	assert.True(t, tableRetyped("public.users", current, desired))

	desired = newTable("public", "users")
	desired.Columns.Set("other", &model.Column{Name: "other", TypeName: "bigint"})
	assert.False(t, tableRetyped("public.users", current, desired))
}

func TestWithInheritedColumns(t *testing.T) {
	comment := "kept"
	current := newTable("public", "events_2024")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", Comment: &comment})
	current.Columns.Set("created_at", &model.Column{Name: "created_at", TypeName: "date"})

	desired := newTable("public", "events_2024")
	desired.Columns.Set("ghost", &model.Column{Name: "ghost"})

	got := withInheritedColumns(current, desired)

	// The child's own column set comes from the current side, with no comment
	// attached, so a comment that was dropped from the desired side is diffed.
	require.Equal(t, 3, got.Columns.Len())
	id, ok := got.Columns.GetOk("id")
	require.True(t, ok)
	assert.Nil(t, id.Comment)
	ok = got.Columns.Has("created_at")
	assert.True(t, ok)
	// A comment naming a column the table does not have survives.
	ok = got.Columns.Has("ghost")
	assert.True(t, ok)
	// The originals are untouched.
	assert.Equal(t, 1, desired.Columns.Len())
	cur, ok := current.Columns.GetOk("id")
	require.True(t, ok)
	assert.Equal(t, &comment, cur.Comment)
}

func TestWithInheritedColumns_keepsDesiredComment(t *testing.T) {
	want := "new"
	current := newTable("public", "events_2024")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := newTable("public", "events_2024")
	desired.Columns.Set("id", &model.Column{Name: "id", Comment: &want})

	got := withInheritedColumns(current, desired)

	require.Equal(t, 1, got.Columns.Len())
	col, ok := got.Columns.GetOk("id")
	require.True(t, ok)
	assert.Equal(t, &want, col.Comment)
}

func TestDiffTable_partitionChild_comments(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"
	oldTable, oldCol := "old table", "old column"

	current := newTable("public", "events_2024")
	current.PartitionOf = &parent
	current.PartitionBound = &bound
	current.Comment = &oldTable
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", Comment: &oldCol})

	desired := newTable("public", "events_2024")
	desired.PartitionOf = &parent
	desired.PartitionBound = &bound

	tableResult, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.NoError(t, err)
	require.Len(t, tableResult.Stmts, 2)
	assert.Equal(t, "COMMENT ON TABLE public.events_2024 IS NULL;", tableResult.Stmts[0])
	assert.Equal(t, "COMMENT ON COLUMN public.events_2024.id IS NULL;", tableResult.Stmts[1])
}

func TestDiffTable_partitionChild_indexRenameError(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"

	current := newTable("public", "events_2024")
	current.PartitionOf = &parent
	current.PartitionBound = &bound

	desired := newTable("public", "events_2024")
	desired.PartitionOf = &parent
	desired.PartitionBound = &bound
	oldName := "nonexistent"
	desired.Indexes.Set("idx_new", &model.Index{Schema: "public", Name: "idx_new", RenameFrom: &oldName, Definition: "CREATE INDEX idx_new ON public.events_2024 (id)"})

	_, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source index")
}

func TestDiffTable_partitionChild_fkRenameError(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"

	current := newTable("public", "events_2024")
	current.PartitionOf = &parent
	current.PartitionBound = &bound

	desired := newTable("public", "events_2024")
	desired.PartitionOf = &parent
	desired.PartitionBound = &bound
	oldName := "nonexistent"
	desired.ForeignKeys.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", RenameFrom: &oldName, Definition: "FOREIGN KEY (id) REFERENCES public.events(id)",
		Schema: "public",
		Table:  "events_2024",
	})

	_, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source foreign key")
}

func TestDiffTable_constraintRenameError(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	oldName := "nonexistent"
	desired.Constraints.Set("new_con", &model.Constraint{Name: "new_con", RenameFrom: &oldName, Definition: "UNIQUE (id)"})

	_, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source constraint")
}

func TestDiffTable_indexRenameError(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	oldName := "nonexistent"
	desired.Indexes.Set("idx_new", &model.Index{Schema: "public", Name: "idx_new", RenameFrom: &oldName, Definition: "CREATE INDEX idx_new ON public.users (id)"})

	_, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source index")
}

func TestDiffTable_fkRenameError(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	oldName := "nonexistent"
	desired.ForeignKeys.Set("fk_new", &model.ForeignKey{
		Name: "fk_new", RenameFrom: &oldName, Definition: "FOREIGN KEY (id) REFERENCES public.other(id)",
		Schema: "public",
		Table:  "users",
	})

	_, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source foreign key")
}

func TestDiffTable_columnRenameRewritesDependents(t *testing.T) {
	current := newTable("public", "users")
	current.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	current.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", NotNull: true, Comment: new("legacy")})
	current.Indexes.Set("idx_users_name", &model.Index{
		Schema:     "public",
		Name:       "idx_users_name",
		Table:      "users",
		Definition: "CREATE INDEX idx_users_name ON public.users USING btree (name)",
	})

	desired := newTable("public", "users")
	desired.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	oldName := "name"
	desired.Columns.Set("display_name", &model.Column{
		Name:       "display_name",
		TypeName:   "text",
		NotNull:    true,
		RenameFrom: &oldName,
		Comment:    new("legacy"),
	})
	desired.Indexes.Set("idx_users_name", &model.Index{
		Schema:     "public",
		Name:       "idx_users_name",
		Table:      "users",
		Definition: "CREATE INDEX idx_users_name ON public.users USING btree (display_name)",
	})

	tableResult, err := diffTable(current, desired, current.Name, nil, allowAllDrops{})
	require.NoError(t, err)

	// Only the RENAME COLUMN should be emitted; no redundant DROP/CREATE
	// INDEX, and no comment statement (the comment is preserved through
	// RENAME).
	require.Len(t, tableResult.Stmts, 1)
	assert.Equal(t, "ALTER TABLE public.users RENAME COLUMN name TO display_name;", tableResult.Stmts[0])
}

func TestEqualConstraintDef_same(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"PRIMARY KEY (id)",
		"PRIMARY KEY (id)",
	))
}

func TestEqualConstraintDef_formattingDiff(t *testing.T) {
	// pg_get_constraintdef may return extra parentheses compared to pg_query deparse
	assert.True(t, equalConstraintDef(
		"CHECK ((kind = ANY (ARRAY['a'::text, 'b'::text])))",
		"CHECK (kind = ANY(ARRAY['a'::text, 'b'::text]))",
	))
}

func TestEqualConstraintDef_castFormattingDiff(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (((color)::text = ANY ((ARRAY['red'::character varying, 'blue'::character varying])::text[])))",
		"CHECK (color::text = ANY(ARRAY['red'::varchar, 'blue'::varchar]::text[]))",
	))
}

func TestEqualConstraintDef_varcharLengthCastKept(t *testing.T) {
	// The catalog never adds a cast to varchar(n), so the one in the current
	// definition was written. Removing it changes what the constraint checks.
	assert.False(t, equalConstraintDef(
		"CHECK ((((code)::character varying(3))::text = 'abc'::text))",
		"CHECK (code = 'abc')",
	))
}

func TestEqualConstraintDef_notDistinctFrom(t *testing.T) {
	// pg_get_constraintdef returns the operator as the negation of
	// IS DISTINCT FROM, whichever way the definition was written.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS DISTINCT FROM b)))",
		"CHECK (a IS NOT DISTINCT FROM b)",
	))
}

func TestEqualConstraintDef_notDistinctFromDoubleNegation(t *testing.T) {
	// The negation PostgreSQL leaves in place stays on both sides, so only
	// the inner one folds.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (NOT (a IS DISTINCT FROM b))))",
		"CHECK (NOT (a IS NOT DISTINCT FROM b))",
	))
}

func TestEqualConstraintDef_distinctFromNotFolded(t *testing.T) {
	// The fold is one-way: IS DISTINCT FROM is stored as written and must
	// not compare equal to its negation.
	assert.False(t, equalConstraintDef(
		"CHECK ((a IS DISTINCT FROM b))",
		"CHECK (a IS NOT DISTINCT FROM b)",
	))
}

func TestEqualConstraintDef_notOverOtherOperatorKept(t *testing.T) {
	// Only IS DISTINCT FROM folds; NOT over anything else is left alone.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a = b)))",
		"CHECK (NOT (a = b))",
	))
	assert.False(t, equalConstraintDef(
		"CHECK ((NOT (a = b)))",
		"CHECK (a = b)",
	))
}

func TestEqualConstraintDef_distinctFromNull(t *testing.T) {
	// Parse analysis rewrites the operator against a bare NULL literal into
	// an IS NULL test, so pg_get_constraintdef hands back the test whichever
	// way the definition was written. The literal is rewritten on either
	// side of the operator.
	assert.True(t, equalConstraintDef(
		"CHECK ((a IS NULL))",
		"CHECK (a IS NOT DISTINCT FROM NULL)",
	))
	assert.True(t, equalConstraintDef(
		"CHECK ((a IS NOT NULL))",
		"CHECK (a IS DISTINCT FROM NULL)",
	))
	assert.True(t, equalConstraintDef(
		"CHECK ((a IS NULL))",
		"CHECK (NULL IS NOT DISTINCT FROM a)",
	))
}

func TestEqualConstraintDef_distinctFromNullOppositeTestKept(t *testing.T) {
	// The rewrite must not swallow the opposite test.
	assert.False(t, equalConstraintDef(
		"CHECK ((a IS NOT NULL))",
		"CHECK (a IS NOT DISTINCT FROM NULL)",
	))
}

func TestEqualConstraintDef_distinctFromTypedNullKept(t *testing.T) {
	// PostgreSQL rewrites a bare NULL literal only, so a cast one stays an
	// operator on both sides and folds the way any other operand does.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS DISTINCT FROM NULL::integer)))",
		"CHECK (a IS NOT DISTINCT FROM NULL::integer)",
	))
	assert.False(t, equalConstraintDef(
		"CHECK ((a IS NULL))",
		"CHECK (a IS NOT DISTINCT FROM NULL::integer)",
	))
	// A text-like cast is stripped on both sides first, so the stored
	// negation reaches the rewrite as the operator.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS DISTINCT FROM NULL::text)))",
		"CHECK (a IS NULL)",
	))
}

func TestEqualConstraintDef_notOverNullTest(t *testing.T) {
	// PostgreSQL rewrites the comparison inside a negation the definition
	// wrote and keeps the negation, so the two sides can differ by a NOT.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS NOT NULL)))",
		"CHECK (NOT (a IS DISTINCT FROM NULL))",
	))
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS NULL)))",
		"CHECK (NOT (a IS NOT DISTINCT FROM NULL))",
	))
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a IS NOT NULL)))",
		"CHECK (a IS NULL)",
	))
	// A row value is left alone, since neither test is the other's negation
	// there.
	assert.False(t, equalConstraintDef(
		"CHECK ((NOT (ROW(a, b) IS NOT NULL)))",
		"CHECK (ROW(a, b) IS NULL)",
	))
}

func TestEqualConstraintDef_distinctFromNullBothSidesKept(t *testing.T) {
	// Nothing is left to test when both operands are the literal, so it is
	// left as written. PostgreSQL stores that one as a test on a cast
	// literal, which the operator does not compare equal to.
	assert.False(t, equalConstraintDef(
		"CHECK ((NULL::unknown IS NULL))",
		"CHECK (NULL IS NOT DISTINCT FROM NULL)",
	))
}

func TestEqualConstraintDef_distinctFromNullRowKept(t *testing.T) {
	// The catalog keeps the two spellings apart on a row-typed argument, so
	// they must not compare equal.
	assert.False(t, equalConstraintDef(
		"CHECK ((ROW(a, b) IS NOT DISTINCT FROM NULL))",
		"CHECK (ROW(a, b) IS NULL)",
	))
	assert.False(t, equalConstraintDef(
		"CHECK ((t.* IS NOT DISTINCT FROM NULL))",
		"CHECK (t.* IS NULL)",
	))
}

func TestEqualConstraintDef_notOverBoolOperatorKept(t *testing.T) {
	// NOT binds tighter than AND, so a fold that dropped the negation's
	// parentheses would turn this into the different `NOT a AND b`.
	assert.True(t, equalConstraintDef(
		"CHECK ((NOT (a AND b)))",
		"CHECK (NOT (a AND b))",
	))
	assert.False(t, equalConstraintDef(
		"CHECK ((NOT (a AND b)))",
		"CHECK ((NOT a) AND b)",
	))
}

func TestEqualConstraintDef_different(t *testing.T) {
	assert.False(t, equalConstraintDef(
		"CHECK (age > 0)",
		"CHECK (age >= 18)",
	))
}

func TestEqualConstraintDef_currentIntegerCastStripped(t *testing.T) {
	// pg_get_constraintdef adds ::integer to bare numeric literals on int
	// columns. When desired has no cast, treat them as equal.
	assert.True(t, equalConstraintDef(
		"CHECK (val > '0'::integer)",
		"CHECK (val > '0')",
	))
}

func TestEqualConstraintDef_currentTimeCastStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (t >= '00:00:00'::time without time zone)",
		"CHECK (t >= '00:00:00')",
	))
}

func TestEqualConstraintDef_currentDateCastStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (d >= '2020-01-01'::date)",
		"CHECK (d >= '2020-01-01')",
	))
}

func TestEqualConstraintDef_currentTimestampCastStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (ts >= '2020-01-01 00:00:00'::timestamp without time zone)",
		"CHECK (ts >= '2020-01-01 00:00:00')",
	))
}

func TestEqualConstraintDef_bothExplicitCastsMatch(t *testing.T) {
	// When desired explicitly has the same cast as current, normal pairwise
	// comparison succeeds.
	assert.True(t, equalConstraintDef(
		"CHECK (val > '0'::integer)",
		"CHECK (val > '0'::integer)",
	))
}

func TestEqualConstraintDef_castsDifferTypes(t *testing.T) {
	// Both sides have a cast but the target types differ -> not equal.
	assert.False(t, equalConstraintDef(
		"CHECK (val > '0'::bigint)",
		"CHECK (val > '0'::integer)",
	))
}

func TestEqualConstraintDef_desiredCastCurrentBare(t *testing.T) {
	// Asymmetric rule fires only when current has the extra cast.
	// If desired has a cast and current doesn't, they remain unequal.
	assert.False(t, equalConstraintDef(
		"CHECK (val > '0')",
		"CHECK (val > '0'::integer)",
	))
}

func TestEqualConstraintDef_currentCastInsideBoolExpr(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((a > 0) AND (b >= '00:00:00'::time without time zone))",
		"CHECK (a > 0 AND b >= '00:00:00')",
	))
}

func TestEqualConstraintDef_currentCastOnColumnRefStripped(t *testing.T) {
	// Cast on a column expression is also stripped when desired has none.
	assert.True(t, equalConstraintDef(
		"CHECK ((col)::integer > 0)",
		"CHECK (col > 0)",
	))
}

func TestEqualConstraintDef_currentCastInArrayElementStripped(t *testing.T) {
	// pg_get_constraintdef converts IN to = ANY(ARRAY[...]) and may add
	// per-element casts on non-text types.
	assert.True(t, equalConstraintDef(
		"CHECK ((val = ANY (ARRAY['0'::integer, '1'::integer])))",
		"CHECK (val IN ('0', '1'))",
	))
}

func TestEqualConstraintDef_currentCastInCaseResultStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((CASE WHEN (val > 0) THEN '1'::integer ELSE '0'::integer END) = '1')",
		"CHECK ((CASE WHEN val > 0 THEN '1' ELSE '0' END) = '1')",
	))
}

func TestEqualConstraintDef_currentCastInArrayLiteralStripped(t *testing.T) {
	// ARRAY[...] outside of = ANY stays as AArrayExpr after normalization;
	// per-element casts on an array-column comparison get stripped too.
	assert.True(t, equalConstraintDef(
		"CHECK ((tags = ARRAY['1'::integer, '2'::integer]))",
		"CHECK (tags = ARRAY['1', '2'])",
	))
}

func TestEqualConstraintDef_currentNegativeIntCastStripped(t *testing.T) {
	// pg_get_constraintdef emits negative integer literals as `'-40'::integer`
	// to dodge the unary-minus precedence trap; user writes bare `-40`.
	// The cast strip plus Sval->Ival coercion makes them compare equal.
	assert.True(t, equalConstraintDef(
		"CHECK (vacationhours >= '-40'::integer AND vacationhours <= 240)",
		"CHECK (vacationhours >= -40 AND vacationhours <= 240)",
	))
}

func TestEqualConstraintDef_currentPositiveIntStringCastStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (val >= '40'::integer)",
		"CHECK (val >= 40)",
	))
}

func TestEqualConstraintDef_currentBigintCastStripped(t *testing.T) {
	// Value that fits in int64 but exceeds int32 should fall back to Fval form.
	assert.True(t, equalConstraintDef(
		"CHECK (val >= '9000000000'::bigint)",
		"CHECK (val >= 9000000000)",
	))
}

func TestEqualConstraintDef_currentNumericFloatCastStripped(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (price >= '12.34'::numeric)",
		"CHECK (price >= 12.34)",
	))
}

func TestEqualConstraintDef_currentNegativeFloatCastStripped(t *testing.T) {
	// pg_get_constraintdef emits negative float/numeric literals as
	// `'-12.34'::numeric` for the same precedence-trap reason as integers.
	assert.True(t, equalConstraintDef(
		"CHECK (price >= '-12.34'::numeric)",
		"CHECK (price >= -12.34)",
	))
}

func TestEqualConstraintDef_currentLargeNumericCastStripped(t *testing.T) {
	// Numeric literals beyond float64 range (PG `numeric` carries arbitrary
	// precision). The Sval->Fval coercion must accept these so the strip is
	// not silently undone for very large values.
	assert.True(t, equalConstraintDef(
		"CHECK (price <= '1e400'::numeric)",
		"CHECK (price <= 1e400)",
	))
}

func TestEqualConstraintDef_customNumericNamedTypeNotCoerced(t *testing.T) {
	// A user-defined type that happens to share a built-in numeric name
	// (e.g. `myapp.int4`) should NOT trigger the Sval->numeric coercion.
	// alignCurrentCasts still strips the `::myapp.int4` wrapper (the strip
	// itself is unconditional, per the asymmetric rule from #201), but the
	// surviving A_Const{Sval "0"} is left as-is; so it deparses to `'0'`
	// and compares unequal to the desired bare integer `0` (A_Const{Ival}).
	// This is what keeps custom-type casts from silently matching unrelated
	// built-in numeric desired forms.
	assert.False(t, equalConstraintDef(
		"CHECK (val > '0'::myapp.int4)",
		"CHECK (val > 0)",
	))
}

func TestEqualConstraintDef_currentSmallintCastStripped(t *testing.T) {
	// pg_query canonicalises `smallint` to `int2` in the catalog form, so
	// isNumericTypeName must recognise both. This exercises the int2 path.
	assert.True(t, equalConstraintDef(
		"CHECK (val >= '0'::smallint)",
		"CHECK (val >= 0)",
	))
}

func TestEqualConstraintDef_currentDoublePrecisionCastStripped(t *testing.T) {
	// `double precision` canonicalises to `float8`; verify the float8 path.
	assert.True(t, equalConstraintDef(
		"CHECK (val >= '0.5'::double precision)",
		"CHECK (val >= 0.5)",
	))
}

func TestEqualConstraintDef_castsDifferNumericTypesStillDifferent(t *testing.T) {
	// When both sides carry casts but the target types differ, the asymmetric
	// rule does not fire and the difference still surfaces; even for numeric
	// types where the Sval->numeric coercion would otherwise erase the type.
	assert.False(t, equalConstraintDef(
		"CHECK (val > '0'::bigint)",
		"CHECK (val > '0'::integer)",
	))
}

func TestEqualConstraintDef_textCastOnRegex(t *testing.T) {
	// pg_get_constraintdef adds ::text to string literals
	assert.True(t, equalConstraintDef(
		"CHECK ((code ~ '^[0-9a-f]{64}$'::text))",
		"CHECK (code ~ '^[0-9a-f]{64}$')",
	))
}

func TestEqualConstraintDef_textCastOnNotEmpty(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((name <> ''::text))",
		"CHECK (name <> '')",
	))
}

func TestEqualConstraintDef_inVsAnyArray(t *testing.T) {
	// pg_get_constraintdef returns = ANY(ARRAY[...]) for IN (...)
	assert.True(t, equalConstraintDef(
		"CHECK ((status = ANY (ARRAY['active'::text, 'pending'::text])))",
		"CHECK (status IN ('active', 'pending'))",
	))
}

func TestEqualConstraintDef_varcharCastInAnyArray(t *testing.T) {
	// pg_get_constraintdef may use ::character varying and ::text[] casts
	assert.True(t, equalConstraintDef(
		"CHECK ((status::text = ANY (ARRAY['active'::character varying, 'pending'::character varying]::text[])))",
		"CHECK (status IN ('active', 'pending'))",
	))
}

func TestEqualConstraintDef_varcharCastWithoutArrayCast(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((status = ANY (ARRAY['active'::character varying, 'pending'::character varying])))",
		"CHECK (status IN ('active', 'pending'))",
	))
}

func TestEqualConstraintDef_inVsAnyArray_different(t *testing.T) {
	assert.False(t, equalConstraintDef(
		"CHECK ((status = ANY (ARRAY['active'::text, 'pending'::text])))",
		"CHECK (status IN ('active', 'closed'))",
	))
}

func TestEqualConstraintDef_textCastInBoolExpr(t *testing.T) {
	// AND/OR combining multiple conditions with ::text casts
	assert.True(t, equalConstraintDef(
		"CHECK (((name <> ''::text) AND (code ~ '^[0-9]+$'::text)))",
		"CHECK (name <> '' AND code ~ '^[0-9]+$')",
	))
}

func TestEqualConstraintDef_textCastInFuncCall(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((length((name)::text) > 0))",
		"CHECK (length(name::text) > 0)",
	))
}

func TestEqualConstraintDef_textCastInCoalesce(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK ((COALESCE(name, ''::text) <> ''::text))",
		"CHECK (COALESCE(name, '') <> '')",
	))
}

func TestEqualConstraintDef_textCastInNullTest(t *testing.T) {
	// NullTest recurse - ensure it doesn't break
	assert.True(t, equalConstraintDef(
		"CHECK ((name IS NOT NULL))",
		"CHECK (name IS NOT NULL)",
	))
}

func TestEqualConstraintDef_textCastInCase(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"CHECK (((CASE WHEN (kind = 'a'::text) THEN 1 ELSE 0 END) > 0))",
		"CHECK ((CASE WHEN kind = 'a' THEN 1 ELSE 0 END) > 0)",
	))
}

func TestEqualConstraintDef_parseError(t *testing.T) {
	assert.True(t, equalConstraintDef(")))invalid", ")))invalid"))
	assert.False(t, equalConstraintDef(")))invalid", ")))other"))
}

func TestDiffConstraints_noChangeWithTextCast(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_name", &model.Constraint{
		Name:       "chk_name",
		Definition: "CHECK ((name <> ''::text))",
	})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_name", &model.Constraint{
		Name:       "chk_name",
		Definition: "CHECK (name <> '')",
	})

	stmts, _, _, _, err := diffConstraintStmts("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_noChangeWithInVsAny(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_status", &model.Constraint{
		Name:       "chk_status",
		Definition: "CHECK ((status = ANY (ARRAY['active'::text, 'pending'::text])))",
	})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_status", &model.Constraint{
		Name:       "chk_status",
		Definition: "CHECK (status IN ('active', 'pending'))",
	})

	stmts, _, _, _, err := diffConstraintStmts("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_noChangeWithFormattingDiff(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("chk_kind", &model.Constraint{
		Name:       "chk_kind",
		Definition: "CHECK ((kind = ANY (ARRAY['x'::text, 'y'::text])))",
	})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("chk_kind", &model.Constraint{
		Name:       "chk_kind",
		Definition: "CHECK (kind = ANY(ARRAY['x'::text, 'y'::text]))",
	})

	stmts, _, _, _, err := diffConstraintStmts("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestEqualIndexDef_sameSchema(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id)",
		"CREATE INDEX idx ON public.users USING btree (id)",
		nil,
	))
}

func TestEqualIndexDef_schemaVsNoSchema(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id)",
		"CREATE INDEX idx ON users USING btree (id)",
		nil,
	))
}

func TestEqualIndexDef_only(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON ONLY public.logs USING btree (at)",
		"CREATE INDEX idx ON logs USING btree (at)",
		nil,
	))
}

func TestEqualIndexDef_customSchemaVsNoSchema(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON myschema.users USING btree (id)",
		"CREATE INDEX idx ON users USING btree (id)",
		nil,
	))
}

func TestEqualIndexDef_differentSchemas(t *testing.T) {
	// Different schemas should still be equal; schema is ignored in comparison
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON myschema.users USING btree (id)",
		"CREATE INDEX idx ON public.users USING btree (id)",
		nil,
	))
}

func TestEqualIndexDef_whereClauseSchemaVsNoSchema(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE UNIQUE INDEX idx ON myschema.products USING btree (sku) WHERE removed_at IS NULL AND sku IS NOT NULL",
		"CREATE UNIQUE INDEX idx ON products USING btree (sku) WHERE removed_at IS NULL AND sku IS NOT NULL",
		nil,
	))
}

func TestEqualIndexDef_whereClauseFormattingDiff(t *testing.T) {
	// pg_get_indexdef may return extra parentheses in WHERE clause
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON myschema.products USING btree (group_id) WHERE ((group_id IS NOT NULL))",
		"CREATE INDEX idx ON products USING btree (group_id) WHERE group_id IS NOT NULL",
		nil,
	))
}

func TestEqualIndexDef_whereClauseWithCast(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON myschema.events USING btree (created_at) WHERE ((kind)::text = 'done'::text)",
		"CREATE INDEX idx ON events USING btree (created_at) WHERE kind::text = 'done'::text",
		nil,
	))
}

func TestEqualIndexDef_whereClauseBooleanCondition(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON myschema.tasks USING btree (priority) WHERE ((visible = true))",
		"CREATE INDEX idx ON tasks USING btree (priority) WHERE visible = true",
		nil,
	))
}

func TestEqualIndexDef_whereClauseMultipleConditions(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE UNIQUE INDEX idx ON myschema.tasks USING btree (kind, seq) WHERE ((visible = true) AND (seq > 0))",
		"CREATE UNIQUE INDEX idx ON tasks USING btree (kind, seq) WHERE visible = true AND seq > 0",
		nil,
	))
}

func TestEqualIndexDef_whereCurrentDateCastStripped(t *testing.T) {
	// pg_get_indexdef emits `'2020-01-01'::date` on a partial-index WHERE
	// clause comparing a date column; users write the bare literal.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON events USING btree (id) WHERE (created_at >= '2020-01-01'::date)",
		"CREATE INDEX idx ON events USING btree (id) WHERE created_at >= '2020-01-01'",
		nil,
	))
}

func TestEqualIndexDef_whereCurrentTimeCastStripped(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON shifts USING btree (id) WHERE (starts_at >= '00:00:00'::time without time zone)",
		"CREATE INDEX idx ON shifts USING btree (id) WHERE starts_at >= '00:00:00'",
		nil,
	))
}

func TestEqualIndexDef_whereCurrentNegativeIntCastStripped(t *testing.T) {
	// Negative integer literal: pg_get_indexdef emits `'-40'::integer`,
	// user writes `-40`. Requires the Sval->Ival coercion alongside the
	// asymmetric strip.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON balances USING btree (id) WHERE (amount >= '-40'::integer)",
		"CREATE INDEX idx ON balances USING btree (id) WHERE amount >= -40",
		nil,
	))
}

func TestEqualIndexDef_whereCurrentCastInsideBoolExpr(t *testing.T) {
	// Cast nested inside an AND combinator.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (id) WHERE ((visible = true) AND (starts_at >= '00:00:00'::time without time zone))",
		"CREATE INDEX idx ON t USING btree (id) WHERE visible = true AND starts_at >= '00:00:00'",
		nil,
	))
}

func TestEqualIndexDef_whereCustomNumericNamedTypeNotCoerced(t *testing.T) {
	// Guard: a user-defined type matching a built-in numeric name does NOT
	// gate the Sval->numeric coercion. The cast is still stripped (asymmetric
	// rule from #201), but the surviving Sval is not rewritten; so the
	// desired bare integer stays unequal.
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (id) WHERE (val > '0'::myapp.int4)",
		"CREATE INDEX idx ON t USING btree (id) WHERE val > 0",
		nil,
	))
}

func TestEqualIndexDef_expressionCurrentCastStripped(t *testing.T) {
	// Expression index: pg_get_indexdef adds `::text` on a function-call
	// argument when the column is varchar; user writes the bare column.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON people USING btree (lower((name)::text))",
		"CREATE INDEX idx ON people USING btree (lower(name))",
		nil,
	))
}

func TestEqualIndexDef_whereBothExplicitCastsMatch(t *testing.T) {
	// When desired explicitly carries the same cast as current, normal
	// comparison succeeds; the asymmetric strip does not over-fire.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON events USING btree (id) WHERE (occurred_at >= '2020-01-01'::date)",
		"CREATE INDEX idx ON events USING btree (id) WHERE occurred_at >= '2020-01-01'::date",
		nil,
	))
}

func TestEqualIndexDef_whereCastsDifferTypes(t *testing.T) {
	// Both sides cast but on different numeric types; they remain unequal.
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (id) WHERE (val > '0'::bigint)",
		"CREATE INDEX idx ON t USING btree (id) WHERE val > '0'::integer",
		nil,
	))
}

func TestEqualIndexDef_whereDesiredCastCurrentBare(t *testing.T) {
	// Reverse direction: desired carries a cast that current doesn't. The
	// asymmetric strip fires only on the current side, so the difference
	// surfaces (desired's cast is preserved).
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (id) WHERE val > 0",
		"CREATE INDEX idx ON t USING btree (id) WHERE val > '0'::integer",
		nil,
	))
}

func TestDiffTables_indexWhereClauseSchemaInsensitive(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "products")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	ct.Indexes.Set("idx", &model.Index{
		Schema:     "public",
		Name:       "idx",
		Table:      "products",
		Definition: "CREATE UNIQUE INDEX idx ON public.products USING btree (sku) WHERE ((removed_at IS NULL) AND (sku IS NOT NULL))",
	})
	current.Set("public.products", ct)

	dt := newTable("public", "products")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Indexes.Set("idx", &model.Index{
		Schema:     "",
		Name:       "idx",
		Table:      "products",
		Definition: "CREATE UNIQUE INDEX idx ON products USING btree (sku) WHERE removed_at IS NULL AND sku IS NOT NULL",
	})
	desired.Set("public.products", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

func TestEqualIndexDef_explicitAscVsDefault(t *testing.T) {
	// ASC is the default sort order; pg_get_indexdef omits it
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1 DESC, col2)",
		"CREATE INDEX idx ON t USING btree (col1 DESC, col2 ASC)",
		nil,
	))
}

func TestEqualIndexDef_allDefault(t *testing.T) {
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1)",
		"CREATE INDEX idx ON t USING btree (col1 ASC)",
		nil,
	))
}

func TestEqualIndexDef_descNullsFirst(t *testing.T) {
	// NULLS FIRST is the default for DESC; pg_get_indexdef omits it
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1 DESC)",
		"CREATE INDEX idx ON t USING btree (col1 DESC NULLS FIRST)",
		nil,
	))
}

func TestEqualIndexDef_ascNullsLast(t *testing.T) {
	// NULLS LAST is the default for ASC; pg_get_indexdef omits it
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1)",
		"CREATE INDEX idx ON t USING btree (col1 ASC NULLS LAST)",
		nil,
	))
}

func TestEqualIndexDef_descNullsLast_notEqual(t *testing.T) {
	// NULLS LAST for DESC is non-default, must not be treated as equal
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1 DESC)",
		"CREATE INDEX idx ON t USING btree (col1 DESC NULLS LAST)",
		nil,
	))
}

func TestEqualIndexDef_ascNullsFirst_notEqual(t *testing.T) {
	// NULLS FIRST for ASC is non-default, must not be treated as equal
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1)",
		"CREATE INDEX idx ON t USING btree (col1 ASC NULLS FIRST)",
		nil,
	))
}

func TestEqualIndexDef_opclassQualified(t *testing.T) {
	// get_opclass_name writes an opclass on the search_path bare, while a file
	// may qualify it.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1 text_pattern_ops)",
		"CREATE INDEX idx ON t USING btree (col1 public.text_pattern_ops)",
		nil,
	))
}

func TestEqualIndexDef_opclassDiffers_notEqual(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1 text_pattern_ops)",
		"CREATE INDEX idx ON t USING btree (col1 varchar_pattern_ops)",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionQuoting(t *testing.T) {
	// get_reloptions quotes a value that does not read as an identifier, so
	// pg_get_indexdef writes siglen='32' where a file writes siglen=32.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops (siglen='32'))",
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops (siglen=32))",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionOrder(t *testing.T) {
	// The order of the options is not part of the setting.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING gist (col1 some_ops (numranges='4', siglen='32'))",
		"CREATE INDEX idx ON t USING gist (col1 some_ops (siglen=32, numranges=4))",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionDiffers_notEqual(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops (siglen='32'))",
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops (siglen='64'))",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionFractional(t *testing.T) {
	// A BRIN bloom class takes a fractional value, which arrives as a Float
	// where the catalog's quoted spelling arrives as a String.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING brin (col1 int8_bloom_ops (false_positive_rate='0.05'))",
		"CREATE INDEX idx ON t USING brin (col1 int8_bloom_ops (false_positive_rate=0.05))",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionFractionalDiffers_notEqual(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING brin (col1 int8_bloom_ops (false_positive_rate='0.05'))",
		"CREATE INDEX idx ON t USING brin (col1 int8_bloom_ops (false_positive_rate=0.02))",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionBareWord(t *testing.T) {
	// A value that reads as an identifier comes back bare, so the quoted
	// spelling is the one a file may carry.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING gist (col1 some_ops (mode=fast))",
		"CREATE INDEX idx ON t USING gist (col1 some_ops (mode='fast'))",
		nil,
	))
}

func TestEqualIndexDef_opclassOnlyOnOneSide_notEqual(t *testing.T) {
	// The catalog omits a class that is the default for the column's type.
	// Which class that is takes a lookup the diff does not have, so the two
	// stay different. LIMITATIONS.md covers it.
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1)",
		"CREATE INDEX idx ON t USING btree (col1 text_ops)",
		nil,
	))
}

func TestEqualIndexDef_opclassOptionOnlyOnOneSide_notEqual(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops)",
		"CREATE INDEX idx ON t USING gist (col1 tsvector_ops (siglen=32))",
		nil,
	))
}

func TestEqualIndexDef_opclassOnExpression(t *testing.T) {
	// An expression element takes both folds.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (lower(col1) text_pattern_ops)",
		"CREATE INDEX idx ON t USING btree (pg_catalog.lower(col1) public.text_pattern_ops)",
		nil,
	))
}

func TestEqualIndexDef_opclassOnSecondColumn(t *testing.T) {
	// Every element is canonicalised, not just the first.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1, col2 text_pattern_ops)",
		"CREATE INDEX idx ON t USING btree (col1, col2 public.text_pattern_ops)",
		nil,
	))
}

func TestEqualIndexDef_collationQualified(t *testing.T) {
	// generate_collation_name writes a collation on the search_path bare.
	assert.True(t, equalIndexDef(
		`CREATE INDEX idx ON t USING btree (col1 COLLATE "C")`,
		`CREATE INDEX idx ON t USING btree (col1 COLLATE pg_catalog."C")`,
		nil,
	))
}

func TestEqualIndexDef_collationDiffers_notEqual(t *testing.T) {
	assert.False(t, equalIndexDef(
		`CREATE INDEX idx ON t USING btree (col1 COLLATE "C")`,
		`CREATE INDEX idx ON t USING btree (col1 COLLATE "POSIX")`,
		nil,
	))
}

func TestEqualIndexDef_collationOnlyOnOneSide_notEqual(t *testing.T) {
	// The catalog omits the collation the column already carries. Reading
	// that one is the lookup the diff does not have.
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON t USING btree (col1)",
		`CREATE INDEX idx ON t USING btree (col1 COLLATE "C")`,
		nil,
	))
}

func TestEqualIndexDef_different(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id)",
		"CREATE INDEX idx ON public.users USING btree (name)",
		nil,
	))
}

func TestEqualIndexDef_parseError(t *testing.T) {
	assert.False(t, equalIndexDef("NOT VALID SQL", "CREATE INDEX idx ON users (id)", nil))
	assert.True(t, equalIndexDef("NOT VALID SQL", "NOT VALID SQL", nil))
}

func TestEqualIndexDef_notIndexStmt(t *testing.T) {
	// Valid SQL but not an INDEX statement; falls back to string comparison
	assert.False(t, equalIndexDef("SELECT 1", "CREATE INDEX idx ON users (id)", nil))
	assert.True(t, equalIndexDef("SELECT 1", "SELECT 1", nil))
}

func TestDiffTables_indexSchemaInsensitive(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	ct.Indexes.Set("idx", &model.Index{Schema: "public", Name: "idx", Table: "users", Definition: "CREATE INDEX idx ON public.users USING btree (id)"})
	current.Set("public.users", ct)

	dt := newTable("public", "users")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Indexes.Set("idx", &model.Index{Schema: "", Name: "idx", Table: "users", Definition: "CREATE INDEX idx ON users USING btree (id)"})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

func TestDiffTables_renameTable(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct)

	oldName := "public.users"
	dt := newTable("public", "accounts")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("public.accounts", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users RENAME TO accounts;"}, result.Stmts)
}

func TestDiffTables_renameTable_selfRename_skipped(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct)

	oldName := "public.users"
	dt := newTable("public", "users")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

func TestDiffColumns_renameColumn_selfRename_skipped(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	oldName := "name"
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("name", &model.Column{Name: "name", RenameFrom: &oldName, TypeName: "text"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_rename_selfRename_skipped(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("con", &model.Constraint{Name: "con", Definition: "UNIQUE (code)"})

	oldName := "con"
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("con", &model.Constraint{Name: "con", RenameFrom: &oldName, Definition: "UNIQUE (code)"})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffIndexes_rename_selfRename_skipped(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("idx", &model.Index{Schema: "public", Name: "idx", Table: "users", Definition: "CREATE INDEX idx ON public.users USING btree (name)"})

	oldName := "idx"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("idx", &model.Index{Schema: "public", Name: "idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX idx ON public.users USING btree (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.Stmts)
}

func TestDiffForeignKeys_rename_selfRename_skipped(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("fk", &model.ForeignKey{
		Name: "fk", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	oldName := "fk"
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("fk", &model.ForeignKey{
		Name: "fk", RenameFrom: &oldName, Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Empty(t, addStmts)
}

func TestDiffTables_renameTable_alreadyApplied(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "accounts")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.accounts", ct)

	oldName := "public.users"
	dt := newTable("public", "accounts")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("public.accounts", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, result.Stmts)
}

func TestDiffTables_renameTable_withIndex(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	ct.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})
	ct.Indexes.Set("idx_users_name", &model.Index{Schema: "public", Name: "idx_users_name", Table: "users", Definition: "CREATE INDEX idx_users_name ON public.users USING btree (name)"})
	current.Set("public.users", ct)

	oldName := "public.users"
	dt := newTable("public", "accounts")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Columns.Set("name", &model.Column{Name: "name", TypeName: "text"})
	dt.Indexes.Set("idx_users_name", &model.Index{Schema: "public", Name: "idx_users_name", Table: "accounts", Definition: "CREATE INDEX idx_users_name ON public.accounts USING btree (name)"})
	desired.Set("public.accounts", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	// Should only rename the table, no DROP/CREATE index
	assert.Equal(t, []string{"ALTER TABLE public.users RENAME TO accounts;"}, result.Stmts)
}

func TestDiffTables_renameTable_withFK(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "orders")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	ct.Columns.Set("user_id", &model.Column{Name: "user_id", TypeName: "integer"})
	ct.ForeignKeys.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})
	current.Set("public.orders", ct)

	oldName := "public.orders"
	dt := newTable("public", "purchases")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Columns.Set("user_id", &model.Column{Name: "user_id", TypeName: "integer"})
	dt.ForeignKeys.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "purchases",
	})
	desired.Set("public.purchases", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.orders RENAME TO purchases;"}, result.Stmts)
}

func TestDiffTables_renameTable_destinationExists_error(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct1 := newTable("public", "users")
	ct1.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct1)

	ct2 := newTable("public", "accounts")
	ct2.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.accounts", ct2)

	oldName := "public.users"
	dt := newTable("public", "accounts")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("public.accounts", dt)

	_, err := DiffTables(current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "destination already exists")
}

func TestDiffColumns_renameColumn_destinationExists_error(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})
	current.Set("display_name", &model.Column{Name: "display_name", TypeName: "text"})

	oldName := "name"
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("display_name", &model.Column{Name: "display_name", RenameFrom: &oldName, TypeName: "text"})

	_, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "destination already exists")
}

func TestDiffTables_renameTable_crossSchema_error(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct)

	oldName := "public.users"
	dt := newTable("other", "users")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("other.users", dt)

	_, err := DiffTables(current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cross-schema rename")
}

func TestDiffColumns_renameColumn(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("name", &model.Column{Name: "name", TypeName: "text"})

	oldName := "name"
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("display_name", &model.Column{Name: "display_name", RenameFrom: &oldName, TypeName: "text"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users RENAME COLUMN name TO display_name;"}, stmts)
}

func TestDiffColumns_renameColumn_alreadyApplied(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("display_name", &model.Column{Name: "display_name", TypeName: "text"})

	oldName := "name"
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("display_name", &model.Column{Name: "display_name", RenameFrom: &oldName, TypeName: "text"})

	stmts, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_rename(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("old_con", &model.Constraint{Name: "old_con", Definition: "UNIQUE (code)"})

	oldName := "old_con"
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("new_con", &model.Constraint{Name: "new_con", RenameFrom: &oldName, Definition: "UNIQUE (code)"})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.users RENAME CONSTRAINT old_con TO new_con;"}, stmts)
}

func TestDiffIndexes_rename(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: "CREATE INDEX old_idx ON public.users USING btree (name)"})

	oldName := "old_idx"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER INDEX public.old_idx RENAME TO new_idx;"}, idxResult.Stmts)
}

func TestDiffConstraints_rename_alreadyApplied(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("new_con", &model.Constraint{Name: "new_con", Definition: "UNIQUE (code)"})

	oldName := "old_con"
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("new_con", &model.Constraint{Name: "new_con", RenameFrom: &oldName, Definition: "UNIQUE (code)"})

	stmts, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestDiffConstraints_rename_sourceNotFound(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()

	oldName := "nonexistent"
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("new_con", &model.Constraint{Name: "new_con", RenameFrom: &oldName, Definition: "UNIQUE (code)"})

	_, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source constraint")
}

func TestDiffIndexes_rename_alreadyApplied(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)"})

	oldName := "old_idx"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)"})

	idxResult, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, idxResult.Stmts)
}

func TestDiffIndexes_rename_sourceNotFound(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()

	oldName := "nonexistent"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)"})

	_, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source index")
}

func TestDiffForeignKeys_rename(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("old_fk", &model.ForeignKey{
		Name: "old_fk", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	oldName := "old_fk"
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", RenameFrom: &oldName, Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	dropStmts, addStmts, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, dropStmts)
	assert.Equal(t, []string{"ALTER TABLE public.orders RENAME CONSTRAINT old_fk TO new_fk;"}, addStmts)
}

func TestDiffForeignKeys_rename_alreadyApplied(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	oldName := "old_fk"
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", RenameFrom: &oldName, Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	_, _, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
}

func TestDiffForeignKeys_rename_sourceNotFound(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()

	oldName := "nonexistent"
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", RenameFrom: &oldName, Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	_, _, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source foreign key")
}

func TestDiffConstraints_rename_destinationExists_error(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("old_con", &model.Constraint{Name: "old_con", Definition: "UNIQUE (code)"})
	current.Set("new_con", &model.Constraint{Name: "new_con", Definition: "UNIQUE (name)"})

	oldName := "old_con"
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("new_con", &model.Constraint{Name: "new_con", RenameFrom: &oldName, Definition: "UNIQUE (code)"})

	_, _, _, _, err := diffConstraintStmts("public.users", current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "destination already exists")
}

func TestDiffIndexes_rename_destinationExists_error(t *testing.T) {
	current := orderedmap.New[string, *model.Index]()
	current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: "CREATE INDEX old_idx ON public.users USING btree (name)"})
	current.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (id)"})

	oldName := "old_idx"
	desired := orderedmap.New[string, *model.Index]()
	desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", RenameFrom: &oldName, Table: "users", Definition: "CREATE INDEX new_idx ON public.users USING btree (name)"})

	_, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "destination already exists")
}

func TestDiffForeignKeys_rename_destinationExists_error(t *testing.T) {
	current := orderedmap.New[string, *model.ForeignKey]()
	current.Set("old_fk", &model.ForeignKey{
		Name: "old_fk", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})
	current.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", Definition: "FOREIGN KEY (item_id) REFERENCES public.items(id)",
		Schema: "public",
		Table:  "orders",
	})

	oldName := "old_fk"
	desired := orderedmap.New[string, *model.ForeignKey]()
	desired.Set("new_fk", &model.ForeignKey{
		Name: "new_fk", RenameFrom: &oldName, Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)",
		Schema: "public",
		Table:  "orders",
	})

	_, _, _, err := diffForeignKeys("public.orders", "public", false, current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "destination already exists")
}

func TestDiffTables_renameTable_sourceNotFound(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	oldName := "public.nonexistent"
	dt := newTable("public", "accounts")
	dt.RenameFrom = &oldName
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	desired.Set("public.accounts", dt)

	_, err := DiffTables(current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source")
}

func TestDiffTables_renameColumn_error_propagates(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	current.Set("public.users", ct)

	oldName := "nonexistent"
	dt := newTable("public", "users")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	dt.Columns.Set("new_col", &model.Column{Name: "new_col", RenameFrom: &oldName, TypeName: "text"})
	desired.Set("public.users", dt)

	_, err := DiffTables(current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source column")
}

func TestDiffColumns_renameColumn_sourceNotFound(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()

	oldName := "nonexistent"
	desired := orderedmap.New[string, *model.Column]()
	desired.Set("display_name", &model.Column{Name: "display_name", RenameFrom: &oldName, TypeName: "text"})

	_, _, _, _, err := diffColumns("public.users", current, desired, allowAllDrops{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "rename source column")
}

func TestUpdateIndexName_parseError(t *testing.T) {
	_, err := updateIndexName("NOT VALID SQL", "new_idx")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse index definition")
}

func TestUpdateIndexName_notIndexStmt(t *testing.T) {
	_, err := updateIndexName("SELECT 1", "new_idx")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected IndexStmt")
}

func TestUpdateIndexName_success(t *testing.T) {
	got, err := updateIndexName("CREATE INDEX old_idx ON t (id)", "new_idx")
	require.NoError(t, err)
	assert.Contains(t, got, "new_idx")
	assert.NotContains(t, got, "old_idx")
}

func TestUpdateIndexTableName_parseError(t *testing.T) {
	_, err := updateIndexTableName("NOT VALID SQL", "new_table")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse index definition")
}

func TestUpdateIndexTableName_notIndexStmt(t *testing.T) {
	_, err := updateIndexTableName("SELECT 1", "new_table")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "expected IndexStmt with relation")
}

func TestUpdateIndexTableName_success(t *testing.T) {
	got, err := updateIndexTableName("CREATE INDEX idx ON old_table (id)", "new_table")
	require.NoError(t, err)
	assert.Contains(t, got, "new_table")
	assert.NotContains(t, got, "old_table")
}

func TestParseFKDef_parseError(t *testing.T) {
	_, err := parseFKDef("NOT VALID SQL")
	require.Error(t, err)
}

func TestParseFKDef_success(t *testing.T) {
	con, err := parseFKDef("FOREIGN KEY (user_id) REFERENCES users(id)")
	require.NoError(t, err)
	require.NotNil(t, con)
}

func TestStripDefaultTopLevelCast_stripsWhenPeerHasNoCast(t *testing.T) {
	// Top-level TypeCast is removed regardless of peer's shape, as long as
	// the cast is at the root. equalDefault relies on this to collapse
	// `'hello'::text` == `'hello'`.
	_, target, err := pgast.ParseExpr("'hello'::text")
	require.NoError(t, err)
	result := stripDefaultTopLevelCast(target.Val, nil)
	require.NotNil(t, result)
	assert.Nil(t, result.GetTypeCast())
}

func TestPeerIsNumericAtTopLevel_nil(t *testing.T) {
	assert.False(t, peerIsNumericAtTopLevel(nil))
}

func TestPeerIsNumericAtTopLevel_typeCastOnNonNumericType(t *testing.T) {
	// `'hello'::text` is a TypeCast but the type isn't numeric, so the
	// gate must reject it.
	_, target, err := pgast.ParseExpr("'hello'::text")
	require.NoError(t, err)
	assert.False(t, peerIsNumericAtTopLevel(target.Val))
}

func TestPeerIsNumericAtTopLevel_typeCastOnColumnRef(t *testing.T) {
	// `(col)::integer`; TypeCast on a non-AConst arg should not count as
	// "would be numeric after strip"; the strip leaves a ColumnRef.
	_, target, err := pgast.ParseExpr("(col)::integer")
	require.NoError(t, err)
	assert.False(t, peerIsNumericAtTopLevel(target.Val))
}

func TestPeerIsNumericAtTopLevel_typeCastOnNonNumericSval(t *testing.T) {
	// `'abc'::integer`; TypeCast on a Sval that doesn't parse as a
	// number. Not coercible, so the gate must reject it.
	_, target, err := pgast.ParseExpr("'abc'::integer")
	require.NoError(t, err)
	assert.False(t, peerIsNumericAtTopLevel(target.Val))
}

func TestIsTextLikeTypeName_nil(t *testing.T) {
	assert.False(t, isTextLikeTypeName(nil))
}

func TestParseIndexDef_parseError(t *testing.T) {
	_, _, err := parseIndexDef("NOT VALID SQL")
	require.Error(t, err)
}

func TestParseIndexDef_notIndexStmt(t *testing.T) {
	_, _, err := parseIndexDef("SELECT 1")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected parse result")
}

func TestNormalizeIndexStmt_nil(t *testing.T) {
	// Must not panic on nil input.
	normalizeIndexStmt(nil)
}

func TestAlignIndexCasts_nilInputs(t *testing.T) {
	// Defensive: must not panic when either side is nil.
	alignIndexCasts(nil, nil)
	alignIndexCasts(&pg_query.IndexStmt{}, nil)
	alignIndexCasts(nil, &pg_query.IndexStmt{})
}

func TestAlignIndexCasts_paramCountMismatch(t *testing.T) {
	// When the two IndexStmts have different IndexParams counts (e.g. the
	// user removed a column), the per-column alignment can't pair items
	// meaningfully; alignIndexCasts returns early instead of indexing
	// out-of-range. The deparse-string comparison upstream still surfaces
	// the difference.
	desired := &pg_query.IndexStmt{IndexParams: []*pg_query.Node{}}
	current := &pg_query.IndexStmt{IndexParams: []*pg_query.Node{{}}}
	alignIndexCasts(desired, current)
}

func TestDiffColumns_addIdentity_fromNotNull(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;",
	}, stmts)
}

func TestDiffColumns_addIdentity_fromNullable(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('d')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id SET NOT NULL;",
		"ALTER TABLE public.items ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY;",
	}, stmts)
}

func TestDiffColumns_addIdentity_fromSerial(t *testing.T) {
	// catalog renders serial columns with TypeName="serial" and Default=nil,
	// even though the column has a hidden nextval() default. The diff must
	// emit DROP DEFAULT in that case so ADD GENERATED ... AS IDENTITY succeeds.
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "serial", NotNull: true})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id DROP DEFAULT;",
		"ALTER TABLE public.items ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;",
	}, stmts)
}

func TestDiffColumns_addIdentity_fromColumnWithDefault(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Default: new("1")})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id DROP DEFAULT;",
		"ALTER TABLE public.items ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY;",
	}, stmts)
}

func TestDiffColumns_dropIdentity_keepNotNull(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id DROP IDENTITY IF EXISTS;",
	}, stmts)
}

func TestDiffColumns_dropIdentity_toNullable(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	stmts, notNullDrops, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id DROP IDENTITY IF EXISTS;",
	}, stmts)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id DROP NOT NULL;",
	}, notNullDrops)
}

func TestDiffColumns_changeIdentityKind_alwaysToByDefault(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('d')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id SET GENERATED BY DEFAULT;",
	}, stmts)
}

func TestDiffColumns_changeIdentityKind_byDefaultToAlways(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('d')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.items ALTER COLUMN id SET GENERATED ALWAYS;",
	}, stmts)
}

func TestDiffColumns_identitySequenceOptionsFollowTheType(t *testing.T) {
	identity := func(typeName string, seq model.IdentitySequence) *model.Column {
		return &model.Column{
			Name:        "id",
			TypeName:    typeName,
			NotNull:     true,
			Identity:    model.ColumnIdentity('a'),
			IdentitySeq: &seq,
		}
	}

	t.Run("a bound at the type default needs no clause of its own", func(t *testing.T) {
		current := orderedmap.New[string, *model.Column]()
		current.Set("id", identity("integer", model.DefaultIdentitySequence("integer", 1)))

		desired := orderedmap.New[string, *model.Column]()
		desired.Set("id", identity("bigint", model.DefaultIdentitySequence("bigint", 1)))

		stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN id SET DATA TYPE bigint;",
		}, stmts)
	})

	t.Run("an explicit bound the retype keeps does", func(t *testing.T) {
		current := orderedmap.New[string, *model.Column]()
		current.Set("id", identity("integer", model.IdentitySequence{
			Start: 1, Min: 1, Max: 1000, Increment: 1, Cache: 1,
		}))

		desired := orderedmap.New[string, *model.Column]()
		desired.Set("id", identity("bigint", model.DefaultIdentitySequence("bigint", 1)))

		stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN id SET DATA TYPE bigint;",
			"ALTER TABLE public.items ALTER COLUMN id SET MAXVALUE 9223372036854775807;",
		}, stmts)
	})
}

func TestDiffColumns_identityUnchanged(t *testing.T) {
	current := orderedmap.New[string, *model.Column]()
	current.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	desired := orderedmap.New[string, *model.Column]()
	desired.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})

	stmts, _, _, _, err := diffColumns("public.items", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Empty(t, stmts)
}

func TestColumnStorageSQL(t *testing.T) {
	cur := func() *model.Column {
		return &model.Column{Name: "body", TypeName: "text", StorageType: "external", TypeStorage: "extended", Compression: "pglz"}
	}

	// Nothing to do when both sides agree.
	assert.Empty(t, columnStorageSQL("public.docs", cur(), &model.Column{
		Name: "body", TypeName: "text", StorageType: "external", Compression: "pglz",
	}, false))

	// A definition that names neither asks for the defaults: the type's own
	// strategy, and default_toast_compression.
	assert.Equal(t, []string{
		"ALTER TABLE public.docs ALTER COLUMN body SET STORAGE EXTENDED;",
		"ALTER TABLE public.docs ALTER COLUMN body SET COMPRESSION default;",
	}, columnStorageSQL("public.docs", cur(), &model.Column{Name: "body", TypeName: "text"}, false))

	// A column being added carries only what it names.
	assert.Equal(t, []string{
		"ALTER TABLE public.docs ALTER COLUMN body SET STORAGE MAIN;",
	}, columnStorageSQL("public.docs", nil, &model.Column{Name: "body", TypeName: "text", StorageType: "main"}, false))
	assert.Empty(t, columnStorageSQL("public.docs", nil, &model.Column{Name: "body", TypeName: "text"}, false))

	// SET DATA TYPE resets both, so what the definition names is written out
	// again even though the current column already holds it, and what it
	// leaves out is already where it belongs.
	assert.Equal(t, []string{
		"ALTER TABLE public.docs ALTER COLUMN body SET STORAGE EXTERNAL;",
		"ALTER TABLE public.docs ALTER COLUMN body SET COMPRESSION pglz;",
	}, columnStorageSQL("public.docs", cur(), &model.Column{
		Name: "body", TypeName: "text", StorageType: "external", Compression: "pglz",
	}, true))
	assert.Empty(t, columnStorageSQL("public.docs", cur(), &model.Column{Name: "body", TypeName: "text"}, true))
}

// Suppressing the rename of a constraint that is being recreated must not take
// another rename with it. Matching the rendered statement by substring did:
// the needle for a -> b is a substring of the statement for xa -> by, so the
// second rename was dropped and its constraint kept the old name.
func TestDiffConstraints_RenameSuppressionKeepsOtherRenames(t *testing.T) {
	current := orderedmap.New[string, *model.Constraint]()
	desired := orderedmap.New[string, *model.Constraint]()

	// a -> b, definition also changes, so the rename gives way to DROP + ADD.
	current.Set("a", &model.Constraint{Name: "a", Definition: "CHECK ((x > 0))", Validated: true})
	desired.Set("b", &model.Constraint{Name: "b", RenameFrom: new("a"), Definition: "CHECK ((x > 1))", Validated: true})

	// xa -> by, definition unchanged, so this one is a plain rename.
	current.Set("xa", &model.Constraint{Name: "xa", Definition: "CHECK ((y > 0))", Validated: true})
	desired.Set("by", &model.Constraint{Name: "by", RenameFrom: new("xa"), Definition: "CHECK ((y > 0))", Validated: true})

	stmts, _, _, _, err := diffConstraintStmts("public.t", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.t DROP CONSTRAINT a;",
		"ALTER TABLE public.t RENAME CONSTRAINT xa TO by;",
		"ALTER TABLE public.t ADD CONSTRAINT b CHECK ((x > 1));",
	}, stmts)
}

func TestDiffForeignKeys_RenameSuppressionKeepsOtherRenames(t *testing.T) {
	fk := func(name, refTable, renameFrom string) *model.ForeignKey {
		f := &model.ForeignKey{
			Name: name, Definition: "FOREIGN KEY (pid) REFERENCES " + refTable + "(id)", Validated: true,
			Schema: "public",
			Table:  "t",
		}
		if renameFrom != "" {
			f.RenameFrom = new(renameFrom)
		}
		return f
	}

	current := orderedmap.New[string, *model.ForeignKey]()
	desired := orderedmap.New[string, *model.ForeignKey]()

	// a -> b, target also changes, so the rename gives way to DROP + ADD.
	current.Set("a", fk("a", "p", ""))
	desired.Set("b", fk("b", "q", "a"))

	// xa -> by, definition unchanged, so this one is a plain rename.
	current.Set("xa", fk("xa", "p", ""))
	desired.Set("by", fk("by", "p", "xa"))

	dropStmts, addStmts, _, err := diffForeignKeys("public.t", "public", false, current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"ALTER TABLE public.t DROP CONSTRAINT a;"}, dropStmts)
	assert.Equal(t, []string{
		"ALTER TABLE public.t RENAME CONSTRAINT xa TO by;",
		"ALTER TABLE ONLY public.t ADD CONSTRAINT b FOREIGN KEY (pid) REFERENCES q(id);",
	}, addStmts)
}

// A call written schema-qualified compares equal to the unqualified form the
// catalog prints once the function's schema is on the search_path. One case
// per comparison entry point, since each parses its own way in.
func TestStripFuncSchema(t *testing.T) {
	t.Run("constraint", func(t *testing.T) {
		assert.True(t, equalConstraintDef(
			"CHECK ((lower_v(v) <> 'x'::text))",
			"CHECK (public.lower_v(v) <> 'x')"))
	})

	t.Run("index expression", func(t *testing.T) {
		assert.True(t, equalIndexDef(
			"CREATE INDEX i ON public.t USING btree (lower_v(v))",
			"CREATE INDEX i ON public.t USING btree (public.lower_v(v))", nil))
	})

	t.Run("index predicate", func(t *testing.T) {
		assert.True(t, equalIndexDef(
			"CREATE INDEX i ON public.t USING btree (v) WHERE (lower_v(v) <> 'y'::text)",
			"CREATE INDEX i ON public.t USING btree (v) WHERE public.lower_v(v) <> 'y'", nil))
	})

	t.Run("select expression", func(t *testing.T) {
		assert.True(t, equalSelectExpr("lower_v(v)", "public.lower_v(v)"))
	})

	t.Run("default", func(t *testing.T) {
		assert.True(t, equalDefault(new("lower_v('A'::text)"), new("public.lower_v('A')")))
	})

	t.Run("view body", func(t *testing.T) {
		assert.True(t, equalViewDef(
			"SELECT lower_v(t.v) AS lv FROM t",
			"SELECT public.lower_v(t.v) AS lv FROM public.t"))
	})

	// PostgreSQL accepts catalog.schema.f when the catalog names the current
	// database, so the strip cannot key on a two-part name alone.
	t.Run("three-part name", func(t *testing.T) {
		assert.True(t, equalSelectExpr("lower_v(v)", "postgres.public.lower_v(v)"))
	})

	// A bare name has nothing to strip and must survive untouched.
	t.Run("unqualified is left alone", func(t *testing.T) {
		assert.True(t, equalSelectExpr("lower_v(v)", "lower_v(v)"))
		assert.False(t, equalSelectExpr("lower_v(v)", "upper_v(v)"))
	})
}

func TestSpreadVariadicArray(t *testing.T) {
	t.Run("index expression", func(t *testing.T) {
		assert.True(t, equalIndexDef(
			"CREATE INDEX i ON public.t USING btree (jsonb_extract_path_text(d, VARIADIC ARRAY['a'::text, 'b'::text]))",
			"CREATE INDEX i ON public.t (jsonb_extract_path_text(d, 'a', 'b'))", nil))
	})

	t.Run("view body", func(t *testing.T) {
		assert.True(t, equalViewDef(
			"SELECT jsonb_extract_path_text(d, VARIADIC ARRAY['a'::text, 'b'::text]) AS ab FROM t",
			"SELECT jsonb_extract_path_text(d, 'a', 'b') AS ab FROM public.t"))
	})

	t.Run("element change is seen", func(t *testing.T) {
		assert.False(t, equalSelectExpr(
			"jsonb_extract_path_text(d, VARIADIC ARRAY['a'::text, 'b'::text])",
			"jsonb_extract_path_text(d, 'a', 'c')"))
	})

	// VARIADIC over an expression or an empty array has no spread form.
	t.Run("not an array literal", func(t *testing.T) {
		assert.True(t, equalSelectExpr("f(VARIADIC k)", "f(VARIADIC k)"))
		assert.False(t, equalSelectExpr("f(VARIADIC k)", "f(k)"))
		assert.True(t, equalSelectExpr("f(VARIADIC ARRAY[]::text[])", "f(VARIADIC ARRAY[]::text[])"))
	})
}

func TestDropCaseElseNull(t *testing.T) {
	t.Run("cast to text", func(t *testing.T) {
		assert.True(t, equalSelectExpr(
			"CASE WHEN (a > 0) THEN 'p'::text ELSE NULL::text END",
			"CASE WHEN a > 0 THEN 'p' END"))
	})

	t.Run("cast to integer", func(t *testing.T) {
		assert.True(t, equalSelectExpr(
			"CASE a WHEN 1 THEN 10 ELSE NULL::integer END",
			"CASE a WHEN 1 THEN 10 END"))
	})

	t.Run("bare NULL", func(t *testing.T) {
		assert.True(t, equalSelectExpr(
			"CASE WHEN (a > 0) THEN 'p'::text ELSE NULL::text END",
			"CASE WHEN a > 0 THEN 'p' ELSE NULL END"))
	})

	t.Run("ELSE with a value is kept", func(t *testing.T) {
		assert.False(t, equalSelectExpr(
			"CASE WHEN (a > 0) THEN 'p'::text ELSE NULL::text END",
			"CASE WHEN a > 0 THEN 'p' ELSE 'n' END"))
		assert.False(t, equalSelectExpr(
			"CASE WHEN (a > 0) THEN 1 ELSE 0 END",
			"CASE WHEN a > 0 THEN 1 END"))
	})
}

func TestEqualIndexDef_storageParamQuoting(t *testing.T) {
	// pg_get_indexdef quotes the value, a file writes it bare.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor='80')",
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor=80)",
		nil,
	))
}

func TestEqualIndexDef_storageParamOrder(t *testing.T) {
	// The catalog keeps the order the parameters were created in.
	assert.True(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor='80', deduplicate_items=off)",
		"CREATE INDEX idx ON public.users USING btree (id) WITH (deduplicate_items=off, fillfactor=80)",
		nil,
	))
}

func TestEqualIndexDef_storageParamValueChange(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor='80')",
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor=90)",
		nil,
	))
}

func TestEqualIndexDef_columnCollation(t *testing.T) {
	columns := orderedmap.New[string, *model.Column]()
	columns.Set("t", &model.Column{Name: "t", TypeName: "text"})
	columns.Set("v", &model.Column{Name: "v", TypeName: "character varying(10)[]"})
	columns.Set("c", &model.Column{Name: "c", TypeName: "text", Collation: new(`"C"`)})
	columns.Set("n", &model.Column{Name: "n", TypeName: "name"})
	columns.Set("q", &model.Column{Name: "q", TypeName: "text", Collation: new(`pg_catalog."C"`)})
	columns.Set("u", &model.Column{Name: "u", TypeName: "text", Collation: new(`"C.utf8"`)})
	columns.Set("b", &model.Column{Name: "b", TypeName: "text", Collation: new("ucs_basic")})

	tests := []struct {
		name    string
		current string
		desired string
		cols    *orderedmap.Map[string, *model.Column]
		same    bool
	}{
		{"text column", "(t)", `(t COLLATE "default" ASC)`, columns, true},
		{"varchar array column", "(v)", `(v COLLATE "default" ASC)`, columns, true},
		{"qualified with pg_catalog", "(t)", `(t COLLATE pg_catalog."default" ASC)`, columns, true},
		{"another schema's default", "(t)", `(t COLLATE public."default" ASC)`, columns, false},
		{"another collation", "(t)", `(t COLLATE "C" ASC)`, columns, false},
		{"column with a collation", "(c)", `(c COLLATE "default" ASC)`, columns, false},
		{"column's own collation", "(c)", `(c COLLATE "C" ASC)`, columns, true},
		{"column's own collation qualified", "(c)", `(c COLLATE pg_catalog."C" ASC)`, columns, true},
		{"column's own collation, column qualified", "(q)", `(q COLLATE "C" ASC)`, columns, true},
		{"column's own collation with a dot", "(u)", `(u COLLATE "C.utf8" ASC)`, columns, true},
		{"column's own collation unquoted", "(b)", `(b COLLATE ucs_basic ASC)`, columns, true},
		{"collation other than the column's", "(c)", `(c COLLATE "POSIX" ASC)`, columns, false},
		{"collation differing only in case", "(c)", `(c COLLATE c ASC)`, columns, false},
		{"column's own collation on the current side", `(c COLLATE "POSIX")`, `(c COLLATE "C" ASC)`, columns, false},
		{"expression element on a collated column", "(lower(c))", `(lower(c) COLLATE "C" ASC)`, columns, false},
		{"name column", `(n COLLATE "default")`, `(n COLLATE "default" ASC)`, columns, true},
		{"name column without the clause", "(n)", `(n COLLATE "default" ASC)`, columns, false},
		{"expression element", "(lower(t))", `(lower(t) COLLATE "default" ASC)`, columns, false},
		{"unknown column", "(x)", `(x COLLATE "default" ASC)`, columns, false},
		{"no columns", "(t)", `(t COLLATE "default" ASC)`, nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.same, equalIndexDef(
				"CREATE INDEX idx ON public.users USING btree "+tt.current,
				"CREATE INDEX idx ON public.users USING btree "+tt.desired,
				tt.cols,
			))
		})
	}
}

func TestEqualIndexDef_storageParamAdded(t *testing.T) {
	assert.False(t, equalIndexDef(
		"CREATE INDEX idx ON public.users USING btree (id)",
		"CREATE INDEX idx ON public.users USING btree (id) WITH (fillfactor=80)",
		nil,
	))
}

func TestDiffTables_newTable_withStorageRLSAndTrigger(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	tbl := newTable("public", "docs")
	tbl.Columns.Set("body", &model.Column{Name: "body", TypeName: "text", NotNull: true, StorageType: "external", TypeStorage: "extended", Compression: "pglz"})
	tbl.RowSecurity = true
	using := "true"
	tbl.Policies.Set("p", &model.Policy{
		Name: "p", Schema: "public", Table: "docs",
		Permissive: true, Command: 'r', Using: &using,
	})
	tbl.Triggers.Set("stamp", &model.Trigger{
		Schema:     "public",
		Table:      "docs",
		Name:       "stamp",
		Definition: "CREATE TRIGGER stamp BEFORE INSERT ON public.docs FOR EACH ROW EXECUTE FUNCTION stamp()",
	})
	desired.Set("public.docs", tbl)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	require.Len(t, result.Stmts, 5)
	assert.Contains(t, result.Stmts[0], "CREATE TABLE public.docs")
	assert.Equal(t, "ALTER TABLE public.docs ALTER COLUMN body SET STORAGE EXTERNAL;", result.Stmts[1])
	assert.Equal(t, "ALTER TABLE public.docs ALTER COLUMN body SET COMPRESSION pglz;", result.Stmts[2])
	assert.Equal(t, "ALTER TABLE public.docs ENABLE ROW LEVEL SECURITY;", result.Stmts[3])
	assert.Equal(t, "CREATE TRIGGER stamp BEFORE INSERT ON public.docs FOR EACH ROW EXECUTE FUNCTION stamp();", result.Stmts[4])
	assert.Equal(t, []string{"CREATE POLICY p ON public.docs FOR SELECT USING (true);"}, result.PolicyStmts)
	assert.False(t, result.HasConcurrently)
}

func TestEqualConstraintDef_exclusionSchemaQualifiedFunc(t *testing.T) {
	// The catalog drops the schema from a function on the search_path.
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING btree (lower(v) WITH =)",
		"EXCLUDE USING btree (pg_catalog.lower(v) WITH =)",
	))
}

func TestEqualConstraintDef_exclusionOpclassQualified(t *testing.T) {
	// An exclusion element is an index element, so it takes the same
	// canonicalization.
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING btree (v text_pattern_ops WITH =)",
		"EXCLUDE USING btree (v public.text_pattern_ops WITH =)",
	))
}

func TestEqualConstraintDef_exclusionOpclassOption(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING gist (tsv tsvector_ops (siglen='32') WITH &&)",
		"EXCLUDE USING gist (tsv tsvector_ops (siglen=32) WITH &&)",
	))
}

func TestEqualConstraintDef_exclusionOpclassDiffers_notEqual(t *testing.T) {
	assert.False(t, equalConstraintDef(
		"EXCLUDE USING btree (v text_pattern_ops WITH =)",
		"EXCLUDE USING btree (v varchar_pattern_ops WITH =)",
	))
}

func TestEqualConstraintDef_exclusionCollationQualified(t *testing.T) {
	assert.True(t, equalConstraintDef(
		`EXCLUDE USING btree (v COLLATE "C" WITH =)`,
		`EXCLUDE USING btree (v COLLATE pg_catalog."C" WITH =)`,
	))
}

func TestEqualConstraintDef_exclusionTextCast(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING btree ((v || 'x'::text) WITH =)",
		"EXCLUDE USING btree (((v || 'x')) WITH =)",
	))
}

func TestEqualConstraintDef_exclusionAsc(t *testing.T) {
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING btree (v WITH =)",
		"EXCLUDE USING btree (v ASC WITH =)",
	))
}

func TestEqualConstraintDef_exclusionWhereBetween(t *testing.T) {
	// The catalog stores a BETWEEN in the predicate expanded.
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING gist (r WITH &&) WHERE (a >= 1 AND a <= 10)",
		"EXCLUDE USING gist (r WITH &&) WHERE (a BETWEEN 1 AND 10)",
	))
}

func TestEqualConstraintDef_exclusionWhereNumericCast(t *testing.T) {
	// The cast the catalog adds is stripped from the current side only.
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING gist (r WITH &&) WHERE (price > 0::numeric)",
		"EXCLUDE USING gist (r WITH &&) WHERE (price > 0)",
	))
	assert.False(t, equalConstraintDef(
		"EXCLUDE USING gist (r WITH &&) WHERE (price > 0)",
		"EXCLUDE USING gist (r WITH &&) WHERE (price > 0::numeric)",
	))
}

func TestEqualConstraintDef_exclusionOperatorDiff(t *testing.T) {
	assert.False(t, equalConstraintDef(
		"EXCLUDE USING btree (v WITH =)",
		"EXCLUDE USING btree (v WITH <>)",
	))
}

func TestEqualConstraintDef_exclusionElementCountDiff(t *testing.T) {
	assert.False(t, equalConstraintDef(
		"EXCLUDE USING gist (r WITH &&)",
		"EXCLUDE USING gist (r WITH &&, v WITH =)",
	))
}

func TestEqualConstraintDef_exclusionQualifiedOperator(t *testing.T) {
	// The catalog prints a visible operator bare.
	assert.True(t, equalConstraintDef(
		"EXCLUDE USING btree (v WITH =)",
		"EXCLUDE USING btree (v WITH OPERATOR(pg_catalog.=))",
	))
}

func TestEqualConstraintDef_storageParams(t *testing.T) {
	// The catalog quotes the value; the file writes it bare.
	assert.True(t, equalConstraintDef(
		"UNIQUE (v) WITH (fillfactor='70')",
		"UNIQUE (v) WITH (fillfactor = 70)",
	))
	// The order the parameters were created in is not part of the setting.
	assert.True(t, equalConstraintDef(
		"UNIQUE (v) WITH (fillfactor='70', deduplicate_items='off')",
		"UNIQUE (v) WITH (deduplicate_items = off, fillfactor = 70)",
	))
	assert.False(t, equalConstraintDef(
		"UNIQUE (v) WITH (fillfactor='70')",
		"UNIQUE (v) WITH (fillfactor = 80)",
	))
	assert.False(t, equalConstraintDef(
		"UNIQUE (v) WITH (fillfactor='70')",
		"UNIQUE (v)",
	))
}

func TestAlterTypeName(t *testing.T) {
	// A serial pseudo-type resolves to the type SET DATA TYPE can name.
	assert.Equal(t, "integer", alterTypeName("serial"))
	assert.Equal(t, "bigint", alterTypeName("bigserial"))
	assert.Equal(t, "smallint", alterTypeName("smallserial"))
	// Everything else goes out as written.
	assert.Equal(t, "text", alterTypeName("text"))
	assert.Equal(t, "numeric(10,2)", alterTypeName("numeric(10,2)"))
}

func TestAlterSerialSequenceSQL(t *testing.T) {
	seq := "public.t_id_seq"

	t.Run("serial column widening", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "serial", SerialSequence: &seq}
		desired := &model.Column{Name: "id", TypeName: "bigserial"}
		assert.Equal(t, "ALTER SEQUENCE public.t_id_seq AS bigint;", alterSerialSequenceSQL("public.t", current, desired))
	})

	t.Run("base type named directly", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "serial", SerialSequence: &seq}
		desired := &model.Column{Name: "id", TypeName: "bigint"}
		assert.Equal(t, "ALTER SEQUENCE public.t_id_seq AS bigint;", alterSerialSequenceSQL("public.t", current, desired))
	})

	t.Run("type unchanged", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "serial", SerialSequence: &seq}
		desired := &model.Column{Name: "id", TypeName: "serial"}
		assert.Empty(t, alterSerialSequenceSQL("public.t", current, desired))
	})

	t.Run("column owns no sequence", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "integer"}
		desired := &model.Column{Name: "id", TypeName: "bigint"}
		assert.Empty(t, alterSerialSequenceSQL("public.t", current, desired))
	})

	t.Run("type a sequence cannot hold", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "serial", SerialSequence: &seq}
		desired := &model.Column{Name: "id", TypeName: "text"}
		assert.Empty(t, alterSerialSequenceSQL("public.t", current, desired))
	})

	t.Run("neither side a serial", func(t *testing.T) {
		current := &model.Column{Name: "id", TypeName: "integer", SerialSequence: &seq}
		desired := &model.Column{Name: "id", TypeName: "bigint"}
		assert.Empty(t, alterSerialSequenceSQL("public.t", current, desired))
	})
}

// The sequence statement is not part of what alterColumnSQL returns; it is
// collected separately so a --bulk-alter run of ALTER TABLE stays unbroken.
func TestAlterColumnSQL_SerialWidening(t *testing.T) {
	seq := "public.users_id_seq"
	current := &model.Column{Name: "id", TypeName: "serial", NotNull: true, SerialSequence: &seq}
	desired := &model.Column{Name: "id", TypeName: "bigserial", NotNull: true}
	assert.Equal(t, []string{
		"ALTER TABLE public.users ALTER COLUMN id SET DATA TYPE bigint;",
	}, alterColumnSQL("public.users", current, desired))
}

func TestAlterColumnSQL_RetypeUsing(t *testing.T) {
	using := "status::public.item_status"
	def := "'active'::text"

	t.Run("default set again", func(t *testing.T) {
		current := &model.Column{Name: "status", TypeName: "text", Default: &def}
		d := "'active'"
		desired := &model.Column{Name: "status", TypeName: "public.item_status", Default: &d, RetypeUsing: &using}
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN status DROP DEFAULT;",
			"ALTER TABLE public.items ALTER COLUMN status SET DATA TYPE public.item_status USING status::public.item_status;",
			"ALTER TABLE public.items ALTER COLUMN status SET DEFAULT 'active';",
		}, alterColumnSQL("public.items", current, desired))
	})

	t.Run("default removed", func(t *testing.T) {
		current := &model.Column{Name: "status", TypeName: "text", Default: &def}
		desired := &model.Column{Name: "status", TypeName: "public.item_status", RetypeUsing: &using}
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN status DROP DEFAULT;",
			"ALTER TABLE public.items ALTER COLUMN status SET DATA TYPE public.item_status USING status::public.item_status;",
		}, alterColumnSQL("public.items", current, desired))
	})

	t.Run("collation comes before USING", func(t *testing.T) {
		coll := `"C"`
		u := "code::varchar(10)"
		current := &model.Column{Name: "code", TypeName: "text"}
		desired := &model.Column{Name: "code", TypeName: "character varying(10)", Collation: &coll, RetypeUsing: &u}
		assert.Equal(t, []string{
			`ALTER TABLE public.items ALTER COLUMN code SET DATA TYPE character varying(10) COLLATE "C" USING code::varchar(10);`,
		}, alterColumnSQL("public.items", current, desired))
	})

	// A serial column's nextval() converts to any integer type.
	t.Run("serial default kept", func(t *testing.T) {
		seq := "public.items_id_seq"
		nextval := "nextval('items_id_seq'::regclass)"
		u := "id::bigint"
		current := &model.Column{Name: "id", TypeName: "serial", SerialSequence: &seq, Default: &nextval}
		desired := &model.Column{Name: "id", TypeName: "bigserial", RetypeUsing: &u}
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN id SET DATA TYPE bigint USING id::bigint;",
		}, alterColumnSQL("public.items", current, desired))
	})

	// A generated column's expression is not a default to drop.
	t.Run("generated column", func(t *testing.T) {
		expr := "(a * 2)"
		u := "g::bigint"
		current := &model.Column{Name: "g", TypeName: "integer", Default: &expr, Generated: 's'}
		desired := &model.Column{Name: "g", TypeName: "bigint", Default: &expr, Generated: 's', RetypeUsing: &u}
		assert.Equal(t, []string{
			"ALTER TABLE public.items ALTER COLUMN g SET DATA TYPE bigint USING g::bigint;",
		}, alterColumnSQL("public.items", current, desired))
	})

	t.Run("type unchanged", func(t *testing.T) {
		current := &model.Column{Name: "status", TypeName: "text", Default: &def}
		d := "'active'"
		desired := &model.Column{Name: "status", TypeName: "text", Default: &d, RetypeUsing: &using}
		assert.Empty(t, alterColumnSQL("public.items", current, desired))
	})
}

// A serial column's default is left alone when the desired side writes none,
// and compared with the one the desired side writes.
func TestAlterColumnSQL_SerialDefault(t *testing.T) {
	seq := "public.users_id_seq"
	def := "nextval('users_id_seq'::regclass)"
	current := &model.Column{Name: "id", TypeName: "bigserial", NotNull: true, SerialSequence: &seq, Default: &def}

	t.Run("serial", func(t *testing.T) {
		desired := &model.Column{Name: "id", TypeName: "bigserial", NotNull: true}
		assert.Empty(t, alterColumnSQL("public.users", current, desired))
	})

	t.Run("no default", func(t *testing.T) {
		desired := &model.Column{Name: "id", TypeName: "bigint", NotNull: true}
		assert.Empty(t, alterColumnSQL("public.users", current, desired))
	})

	t.Run("same default", func(t *testing.T) {
		d := "nextval('users_id_seq')"
		desired := &model.Column{Name: "id", TypeName: "bigint", NotNull: true, Default: &d}
		assert.Empty(t, alterColumnSQL("public.users", current, desired))
	})

	t.Run("other default", func(t *testing.T) {
		d := "0"
		desired := &model.Column{Name: "id", TypeName: "bigint", NotNull: true, Default: &d}
		assert.Equal(t, []string{
			"ALTER TABLE public.users ALTER COLUMN id SET DEFAULT 0;",
		}, alterColumnSQL("public.users", current, desired))
	})
}

// A partition holds a copy of its parent's foreign key that PostgreSQL refuses
// to drop on its own, and the copy goes with the partition, so dropping the
// partition takes one statement. A key the table owns still takes its own.
func TestDiffTables_dropTableWithInheritedForeignKey(t *testing.T) {
	build := func() *orderedmap.Map[string, *model.Table] {
		m := orderedmap.New[string, *model.Table]()
		tbl := newTable("public", "logs_2024")
		tbl.ForeignKeys.Set("logs_user_id_fkey", &model.ForeignKey{
			Schema: "public", Table: "logs_2024", Name: "logs_user_id_fkey", Inherited: true,
		})
		tbl.ForeignKeys.Set("logs_own_fkey", &model.ForeignKey{
			Schema: "public", Table: "logs_2024", Name: "logs_own_fkey",
		})
		m.Set("public.logs_2024", tbl)
		return m
	}

	t.Run("drop allowed", func(t *testing.T) {
		result, err := DiffTables(build(), orderedmap.New[string, *model.Table](), allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{"ALTER TABLE public.logs_2024 DROP CONSTRAINT logs_own_fkey;"}, result.FKDropStmts)
		assert.Equal(t, []string{"DROP TABLE public.logs_2024;"}, result.DropStmts)
	})

	t.Run("drop disallowed", func(t *testing.T) {
		result, err := DiffTables(build(), orderedmap.New[string, *model.Table](), denyAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"-- skipped: ALTER TABLE public.logs_2024 DROP CONSTRAINT logs_own_fkey;",
			"-- skipped: DROP TABLE public.logs_2024;",
		}, result.DisallowedDropStmts)
		assert.Empty(t, result.DropStmts)
	})
}

// An index added with the concurrently flag on an existing partition child
// marks the result, the same as on a plain table.
func TestDiffTables_partitionChild_addIndex_perDirective(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	parent, bound := "public.events", "FOR VALUES FROM (0) TO (10)"
	ct := newTable("public", "events_0")
	ct.PartitionOf, ct.PartitionBound = &parent, &bound
	current.Set("public.events_0", ct)

	dt := newTable("public", "events_0")
	dt.PartitionOf, dt.PartitionBound = &parent, &bound
	dt.Indexes.Set("events_0_id", &model.Index{Schema: "public", Name: "events_0_id", Table: "events_0", Definition: "CREATE INDEX events_0_id ON public.events_0 USING btree (id)", Concurrently: true})
	desired.Set("public.events_0", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"CREATE INDEX CONCURRENTLY events_0_id ON public.events_0 USING btree (id);"}, result.Stmts)
	assert.True(t, result.HasConcurrently)
}

// A constraint that stays keeps its comment, so only a changed one is set. One
// that is dropped and added back has none, so its comment is set again.
func TestDiffConstraints_comment(t *testing.T) {
	pk, check, recreated := "pk", "positive", "recreated"
	current := orderedmap.New[string, *model.Constraint]()
	current.Set("t_pkey", &model.Constraint{Name: "t_pkey", Type: 'p', Definition: "PRIMARY KEY (id)", Validated: true})
	current.Set("t_check", &model.Constraint{Name: "t_check", Type: 'c', Definition: "CHECK (id > 0)", Validated: true, Comment: &check})
	current.Set("t_n_check", &model.Constraint{Name: "t_n_check", Type: 'c', Definition: "CHECK (n > 0)", Validated: true, Comment: &recreated})
	desired := orderedmap.New[string, *model.Constraint]()
	desired.Set("t_pkey", &model.Constraint{Name: "t_pkey", Type: 'p', Definition: "PRIMARY KEY (id)", Validated: true, Comment: &pk})
	desired.Set("t_check", &model.Constraint{Name: "t_check", Type: 'c', Definition: "CHECK (id > 0)", Validated: true, Comment: &check})
	desired.Set("t_n_check", &model.Constraint{Name: "t_n_check", Type: 'c', Definition: "CHECK (n > 1)", Validated: true, Comment: &recreated})

	stmts, comments, _, _, err := diffConstraintStmts("public.t", current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE public.t DROP CONSTRAINT t_n_check;",
		"ALTER TABLE public.t ADD CONSTRAINT t_n_check CHECK (n > 1);",
	}, stmts)
	assert.Equal(t, []string{
		"COMMENT ON CONSTRAINT t_pkey ON public.t IS 'pk';",
		"COMMENT ON CONSTRAINT t_n_check ON public.t IS 'recreated';",
	}, comments)
}

func TestDiffForeignKeys_comment(t *testing.T) {
	author := "author"
	newFK := func(def string, comment *string) *orderedmap.Map[string, *model.ForeignKey] {
		fk := &model.ForeignKey{Schema: "public", Table: "orders"}
		fk.Name = "fk_user"
		fk.Definition = def
		fk.Validated = true
		fk.Comment = comment
		m := orderedmap.New[string, *model.ForeignKey]()
		m.Set(fk.Name, fk)
		return m
	}
	const def = "FOREIGN KEY (user_id) REFERENCES users(id)"

	_, addStmts, _, err := diffForeignKeys("public.orders", "public", false, newFK(def, nil), newFK(def, &author), allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"COMMENT ON CONSTRAINT fk_user ON public.orders IS 'author';"}, addStmts)

	_, addStmts, _, err = diffForeignKeys("public.orders", "public", false, newFK(def, &author), newFK(def, nil), allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{"COMMENT ON CONSTRAINT fk_user ON public.orders IS NULL;"}, addStmts)

	_, addStmts, _, err = diffForeignKeys("public.orders", "public", false, newFK(def, &author), newFK(def+" ON DELETE CASCADE", &author), allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE;",
		"COMMENT ON CONSTRAINT fk_user ON public.orders IS 'author';",
	}, addStmts)
}

// diffConstraintStmts runs diffConstraints and puts its drops ahead of its
// other statements, the order diffTable gives them on a table with a type
// change.
func diffConstraintStmts(fqtn string, current, desired *orderedmap.Map[string, *model.Constraint], dc DropChecker) ([]string, []string, []string, []string, error) {
	drops, checkDrops, stmts, comments, disallowed, usingIndex, err := diffConstraints(fqtn, current, desired, dc)
	return append(append(drops, checkDrops...), stmts...), comments, disallowed, usingIndex, err
}

func TestDiffIndexes_replaces(t *testing.T) {
	newIdx := func(name, def string, replaces *string) *model.Index {
		return &model.Index{Schema: "public", Name: name, Table: "users", Definition: def, Replaces: replaces}
	}
	oldName := "old_idx"
	oldDef := "CREATE INDEX old_idx ON public.users USING btree (name)"
	newDef := "CREATE INDEX new_idx ON public.users USING btree (name, id)"

	t.Run("creates first and drops despite the policy", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", newIdx("old_idx", oldDef, nil))
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		result, err := diffIndexes(current, desired, nil, nil, false, denyAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{newDef + ";", "DROP INDEX public.old_idx;"}, result.Stmts)
		assert.Equal(t, []string{"DROP INDEX public.old_idx;"}, result.LateDrops)
		assert.Empty(t, result.DisallowedDropStmts)
	})

	t.Run("concurrently follows the replacement", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", newIdx("old_idx", oldDef, nil))
		desired := orderedmap.New[string, *model.Index]()
		d := newIdx("new_idx", newDef, &oldName)
		d.Concurrently = true
		desired.Set("new_idx", d)

		result, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{
			"CREATE INDEX CONCURRENTLY new_idx ON public.users USING btree (name, id);",
			"DROP INDEX CONCURRENTLY public.old_idx;",
		}, result.Stmts)
		assert.True(t, result.HasConcurrently)
	})

	t.Run("partitioned", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", newIdx("old_idx", oldDef, nil))
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		result, err := diffIndexes(current, desired, nil, nil, true, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, result.Stmts)
		assert.Empty(t, result.LateDrops)
		assert.Equal(t, []string{newDef + ";", "DROP INDEX public.old_idx;"}, result.PartitionedStmts)
	})

	t.Run("already replaced", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("new_idx", newIdx("new_idx", newDef, nil))
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		result, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Empty(t, result.Stmts)
	})

	t.Run("invalid replacement", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", newIdx("old_idx", oldDef, nil))
		invalid := newIdx("new_idx", newDef, nil)
		invalid.Invalid = true
		current.Set("new_idx", invalid)
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		_, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		assert.EqualError(t, err, "cannot drop index old_idx: its replacement new_idx is invalid; drop new_idx and run again")
	})

	t.Run("source not found", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		_, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		assert.EqualError(t, err, "replaced index old_idx not found")
	})

	t.Run("source still declared", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", newIdx("old_idx", oldDef, nil))
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("old_idx", newIdx("old_idx", oldDef, nil))
		desired.Set("new_idx", newIdx("new_idx", newDef, &oldName))

		_, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		assert.EqualError(t, err, "index new_idx replaces old_idx, which the desired schema still declares")
	})
}

func TestDiffIndexes_dropAfterCreate(t *testing.T) {
	oldDef := "CREATE INDEX old_idx ON public.users USING btree (name)"
	newDef := "CREATE INDEX new_idx ON public.users USING btree (name, id)"

	t.Run("pure drop follows the creations", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: oldDef, DropAfterCreate: true})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", Table: "users", Definition: newDef})

		result, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{newDef + ";", "DROP INDEX public.old_idx;"}, result.Stmts)
	})

	t.Run("the drop policy still holds", func(t *testing.T) {
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: oldDef, DropAfterCreate: true})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", Table: "users", Definition: newDef})

		result, err := diffIndexes(current, desired, nil, nil, false, denyAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{newDef + ";"}, result.Stmts)
		assert.Equal(t, []string{"-- skipped: DROP INDEX public.old_idx;"}, result.DisallowedDropStmts)
	})

	t.Run("a changed index is dropped first", func(t *testing.T) {
		changed := "CREATE INDEX old_idx ON public.users USING btree (name, id)"
		current := orderedmap.New[string, *model.Index]()
		current.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: oldDef, DropAfterCreate: true})
		desired := orderedmap.New[string, *model.Index]()
		desired.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: changed})

		result, err := diffIndexes(current, desired, nil, nil, false, allowAllDrops{})
		require.NoError(t, err)
		assert.Equal(t, []string{"DROP INDEX public.old_idx;", changed + ";"}, result.Stmts)
		assert.Empty(t, result.LateDrops)
	})
}

func TestDiffTables_replacedIndexDropIsLate(t *testing.T) {
	current := orderedmap.New[string, *model.Table]()
	desired := orderedmap.New[string, *model.Table]()

	ct := newTable("public", "users")
	ct.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	ct.Indexes.Set("old_idx", &model.Index{Schema: "public", Name: "old_idx", Table: "users", Definition: "CREATE INDEX old_idx ON public.users USING btree (id)"})
	current.Set("public.users", ct)

	old := "old_idx"
	dt := newTable("public", "users")
	dt.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	dt.Indexes.Set("new_idx", &model.Index{Schema: "public", Name: "new_idx", Table: "users", Replaces: &old, Definition: "CREATE INDEX new_idx ON public.users USING btree (id DESC)"})
	desired.Set("public.users", dt)

	result, err := DiffTables(current, desired, allowAllDrops{})
	require.NoError(t, err)
	assert.Equal(t, []string{
		"CREATE INDEX new_idx ON public.users USING btree (id DESC);",
		"DROP INDEX public.old_idx;",
	}, result.Stmts)
	assert.Equal(t, map[string]string{"DROP INDEX public.old_idx;": "public.users"}, result.LateIndexDrops)
}
