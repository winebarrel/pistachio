package model_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/winebarrel/orderedmap/v2"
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
	}
}

func TestTable_RLSSQL_Empty(t *testing.T) {
	tbl := newTable("public", "users")
	assert.Empty(t, tbl.RLSSQL())
}

func TestTable_RLSSQL_EnableOnly(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.RowSecurity = true
	assert.Equal(t, []string{"ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;"}, tbl.RLSSQL())
}

func TestTable_RLSSQL_EnableAndForce(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.RowSecurity = true
	tbl.ForceRowSecurity = true
	assert.Equal(t, []string{
		"ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;",
		"ALTER TABLE public.users FORCE ROW LEVEL SECURITY;",
	}, tbl.RLSSQL())
}

func TestTable_RLSSQL_WithPolicies(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.RowSecurity = true
	using := "owner = current_user"
	tbl.Policies.Set("p", &model.Policy{
		Name: "p", Schema: "public", Table: "users",
		Permissive: true, Command: 'r', Using: &using,
	})
	assert.Equal(t, []string{"ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;"}, tbl.RLSSQL())
	assert.Equal(t, []string{"CREATE POLICY p ON public.users FOR SELECT USING (owner = current_user);"}, tbl.PolicySQL())
	assert.Contains(t, model.TableToSQL(tbl), "ENABLE ROW LEVEL SECURITY;\nCREATE POLICY p")
}

// nil-Policies guard: an older Table built without orderedmap-init must not
// panic on RLSSQL even though the parser/catalog now always initialize it.
func TestTable_RLSSQL_NilPolicies(t *testing.T) {
	tbl := &model.Table{Schema: "public", Name: "users"}
	assert.Empty(t, tbl.RLSSQL())
}

func TestTableToSQL_Size(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Indexes.Set("users_id_idx", &model.Index{
		Schema: "public", Name: "users_id_idx", Table: "users",
		Definition: "CREATE INDEX users_id_idx ON public.users USING btree (id)",
		Size:       "16 kB",
	})
	tbl.Size = "~3 rows, 8192 bytes"
	assert.Equal(t, `-- public.users (~3 rows, 8192 bytes)
CREATE TABLE public.users (
    id integer NOT NULL
);
-- 16 kB
CREATE INDEX users_id_idx ON public.users USING btree (id);`, model.TableToSQL(tbl))
}

func TestTableToSQL_IncludesRLS(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.RowSecurity = true
	out := model.TableToSQL(tbl)
	assert.Contains(t, out, "CREATE TABLE public.users")
	assert.Contains(t, out, "ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;")
}

func TestTable_FQTN(t *testing.T) {
	tbl := newTable("public", "users")
	assert.Equal(t, "public.users", tbl.FQTN())
}

func TestTable_SQL_simple(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("users_pkey", &model.Constraint{Name: "users_pkey", Definition: "PRIMARY KEY (id)"})

	expected := `CREATE TABLE public.users (
    id integer NOT NULL,
    CONSTRAINT users_pkey PRIMARY KEY (id)
);`
	assert.Equal(t, expected, tbl.SQL())
}

func TestTable_SQL_namedNotNull(t *testing.T) {
	name := "users_email_nn"
	tbl := newTable("public", "users")
	tbl.Columns.Set("email", &model.Column{Name: "email", TypeName: "text", NotNull: true, NotNullName: &name})

	assert.Contains(t, tbl.SQL(), "email text CONSTRAINT users_email_nn NOT NULL")
}

func TestTable_SQL_namedNotNull_identityColumnSuppresses(t *testing.T) {
	// Identity columns are implicitly NOT NULL; the SQL renderer must not emit
	// either the "NOT NULL" tail or the CONSTRAINT name on identity columns.
	name := "users_id_nn"
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, NotNullName: &name, Identity: model.ColumnIdentity('a')})

	out := tbl.SQL()
	assert.Contains(t, out, "GENERATED ALWAYS AS IDENTITY")
	assert.NotContains(t, out, "CONSTRAINT users_id_nn")
	assert.NotContains(t, out, "NOT NULL")
}

func TestTable_SQL_unlogged(t *testing.T) {
	tbl := newTable("public", "temp_data")
	tbl.Unlogged = true
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	assert.Contains(t, tbl.SQL(), "CREATE UNLOGGED TABLE")
}

func TestTable_SQL_withDefault(t *testing.T) {
	tbl := newTable("public", "users")
	def := "0"
	tbl.Columns.Set("age", &model.Column{Name: "age", TypeName: "integer", Default: &def})

	assert.Contains(t, tbl.SQL(), "DEFAULT 0")
}

// PostgreSQL refuses a default next to a serial type, so the one the catalog
// reads for a serial column is not written.
func TestTable_SQL_serialOmitsDefault(t *testing.T) {
	tbl := newTable("public", "users")
	seq := "public.users_id_seq"
	def := "nextval('users_id_seq'::regclass)"
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "bigserial", NotNull: true, SerialSequence: &seq, Default: &def})

	assert.Contains(t, tbl.SQL(), "    id bigserial NOT NULL\n")
	assert.NotContains(t, tbl.SQL(), "DEFAULT")
}

func TestTable_SQL_withCollation(t *testing.T) {
	tbl := newTable("public", "users")
	coll := `"en_US"`
	tbl.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", Collation: &coll})

	assert.Contains(t, tbl.SQL(), `COLLATE "en_US"`)
}

func TestTable_SQL_identityAlways(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", Identity: model.ColumnIdentity('a')})

	assert.Contains(t, tbl.SQL(), "GENERATED ALWAYS AS IDENTITY")
}

func TestTable_SQL_identityByDefault(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", Identity: model.ColumnIdentity('d')})

	assert.Contains(t, tbl.SQL(), "GENERATED BY DEFAULT AS IDENTITY")
}

func TestTable_SQL_generatedStored(t *testing.T) {
	tbl := newTable("public", "users")
	def := "first_name || ' ' || last_name"
	tbl.Columns.Set("full_name", &model.Column{
		Name:      "full_name",
		TypeName:  "text",
		Generated: model.ColumnGenerated('s'),
		Default:   &def,
	})

	sql := tbl.SQL()
	assert.Contains(t, sql, "GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED")
}

func TestTable_SQL_generatedVirtual(t *testing.T) {
	tbl := newTable("public", "users")
	def := "first_name || ' ' || last_name"
	tbl.Columns.Set("full_name", &model.Column{
		Name:      "full_name",
		TypeName:  "text",
		Generated: model.ColumnGenerated('v'),
		Default:   &def,
	})

	sql := tbl.SQL()
	assert.Contains(t, sql, "GENERATED ALWAYS AS (first_name || ' ' || last_name) VIRTUAL")
	assert.NotContains(t, sql, "DEFAULT")
}

func TestTable_SQL_identityNotNull(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, Identity: model.ColumnIdentity('a')})
	// Identity columns should NOT emit NOT NULL
	assert.NotContains(t, tbl.SQL(), "NOT NULL")
}

func TestTable_SQL_partitioned(t *testing.T) {
	tbl := newTable("public", "events")
	tbl.Partitioned = true
	partDef := "RANGE (created_at)"
	tbl.PartitionDef = &partDef
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	sql := tbl.SQL()
	assert.Contains(t, sql, "PARTITION BY RANGE (created_at)")
}

func TestTable_IsPartitionChild(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"

	tbl := newTable("public", "events_2024")
	assert.False(t, tbl.IsPartitionChild())

	tbl.PartitionOf = &parent
	// An INHERITS child carries a parent but no bound.
	assert.False(t, tbl.IsPartitionChild())

	tbl.PartitionBound = &bound
	assert.True(t, tbl.IsPartitionChild())
}

func TestTable_SQL_partitionOf_withBound(t *testing.T) {
	tbl := newTable("public", "events_2024")
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound

	sql := tbl.SQL()
	assert.Contains(t, sql, "PARTITION OF public.events")
	assert.Contains(t, sql, "FOR VALUES FROM")
}

func TestTable_SQL_partitionOf_withBound_tablespace(t *testing.T) {
	tbl := newTable("public", "events_2024")
	parent := "public.events"
	bound := "FOR VALUES FROM ('2024-01-01') TO ('2025-01-01')"
	ts := "fast_ssd"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.TableSpace = &ts

	sql := tbl.SQL()
	assert.Contains(t, sql, "TABLESPACE fast_ssd")
}

func TestTable_SQL_partitionOf_subpartitioned(t *testing.T) {
	tbl := newTable("public", "events_east")
	parent := "public.events"
	bound := "FOR VALUES FROM ('a') TO ('m')"
	partDef := "LIST (kind)"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.Partitioned = true
	tbl.PartitionDef = &partDef

	assert.Equal(t,
		"CREATE TABLE public.events_east PARTITION OF public.events FOR VALUES FROM ('a') TO ('m')\nPARTITION BY LIST (kind);",
		tbl.SQL())
}

func TestTable_SQL_partitionOf_subpartitioned_tablespace(t *testing.T) {
	tbl := newTable("public", "events_east")
	parent := "public.events"
	bound := "FOR VALUES FROM ('a') TO ('m')"
	partDef := "LIST (kind)"
	ts := "fast_ssd"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.Partitioned = true
	tbl.PartitionDef = &partDef
	tbl.TableSpace = &ts

	// PARTITION BY comes before TABLESPACE, as the CREATE TABLE grammar has it.
	assert.Equal(t,
		"CREATE TABLE public.events_east PARTITION OF public.events FOR VALUES FROM ('a') TO ('m')\nPARTITION BY LIST (kind)\nTABLESPACE fast_ssd;",
		tbl.SQL())
}

func TestTable_SQL_partitionOf_inherits(t *testing.T) {
	tbl := newTable("public", "child")
	parent := "public.parent"
	tbl.PartitionOf = &parent
	tbl.Constraints.Set("child_pkey", &model.Constraint{Name: "child_pkey", Definition: "PRIMARY KEY (id)"})

	sql := tbl.SQL()
	assert.Contains(t, sql, "INHERITS (public.parent)")
	assert.Contains(t, sql, "CONSTRAINT child_pkey PRIMARY KEY (id)")
}

func TestTable_SQL_tablespace(t *testing.T) {
	tbl := newTable("public", "users")
	ts := "my_ts"
	tbl.TableSpace = &ts
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})

	assert.Contains(t, tbl.SQL(), "TABLESPACE my_ts")
}

func TestTable_IdxSQL(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Indexes.Set("idx_name", &model.Index{Definition: "CREATE INDEX idx_name ON public.users USING btree (name)"})
	assert.Equal(t, "CREATE INDEX idx_name ON public.users USING btree (name);", tbl.IdxSQL())
}

func TestTable_IdxSQL_empty(t *testing.T) {
	tbl := newTable("public", "users")
	assert.Empty(t, tbl.IdxSQL())
}

func TestTable_FkSQL(t *testing.T) {
	tbl := newTable("public", "orders")
	tbl.ForeignKeys.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	assert.Contains(t, tbl.FkSQL(), "ALTER TABLE ONLY public.orders ADD CONSTRAINT fk_user")
}

// A partitioned table takes no ONLY, and the copy a partition holds is left
// out: the parent's statement creates it.
func TestTable_FkSQL_partition(t *testing.T) {
	parent := newTable("public", "orders")
	parent.Partitioned = true
	parentFk := &model.ForeignKey{Schema: "public", Table: "orders"}
	parentFk.Name = "fk_user"
	parentFk.Definition = "FOREIGN KEY (user_id) REFERENCES users(id)"
	parentFk.Validated = true
	parent.ForeignKeys.Set("fk_user", parentFk)
	assert.Equal(t,
		"ALTER TABLE public.orders ADD CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(id);",
		parent.FkSQL())

	child := newTable("public", "orders_2025")
	childFk := &model.ForeignKey{Schema: "public", Table: "orders_2025"}
	childFk.Name = "fk_user"
	childFk.Definition = "FOREIGN KEY (user_id) REFERENCES users(id)"
	childFk.Validated = true
	childFk.Inherited = true
	child.ForeignKeys.Set("fk_user", childFk)
	assert.Empty(t, child.FkSQL())
}

func TestTable_CommentSQL(t *testing.T) {
	tbl := newTable("public", "users")
	comment := "Main users table"
	tbl.Comment = &comment
	colComment := "User name"
	tbl.Columns.Set("name", &model.Column{Name: "name", TypeName: "text", Comment: &colComment})

	idxComment := "Lookup by name"
	tbl.Indexes.Set("idx_users_name", &model.Index{
		Schema: "public", Name: "idx_users_name", Table: "users",
		Definition: "CREATE INDEX idx_users_name ON public.users USING btree (name)",
		Comment:    &idxComment,
	})
	tbl.Indexes.Set("idx_users_id", &model.Index{
		Schema: "public", Name: "idx_users_id", Table: "users",
		Definition: "CREATE INDEX idx_users_id ON public.users USING btree (id)",
	})

	conComment := "it's the key"
	tbl.Constraints.Set("Users PK", &model.Constraint{Name: "Users PK", Type: 'p', Definition: "PRIMARY KEY (id)", Comment: &conComment})
	tbl.Constraints.Set("users_check", &model.Constraint{Name: "users_check", Type: 'c', Definition: "CHECK (id > 0)"})
	fkComment := "Owner"
	fk := &model.ForeignKey{Schema: "public", Table: "users"}
	fk.Name = "users_org_fkey"
	fk.Comment = &fkComment
	tbl.ForeignKeys.Set(fk.Name, fk)
	polComment := "Own rows"
	tbl.Policies.Set("own", &model.Policy{Schema: "public", Table: "users", Name: "own", Comment: &polComment})
	trgComment := "Stamps"
	tbl.Triggers = orderedmap.New[string, *model.Trigger]()
	tbl.Triggers.Set("stamp", &model.Trigger{Schema: "public", Table: "users", Name: "stamp", Comment: &trgComment})

	assert.Equal(t, []string{
		"COMMENT ON TABLE public.users IS 'Main users table';",
		"COMMENT ON COLUMN public.users.name IS 'User name';",
		`COMMENT ON CONSTRAINT "Users PK" ON public.users IS 'it''s the key';`,
		"COMMENT ON CONSTRAINT users_org_fkey ON public.users IS 'Owner';",
		"COMMENT ON POLICY own ON public.users IS 'Own rows';",
		"COMMENT ON TRIGGER stamp ON public.users IS 'Stamps';",
	}, tbl.CommentSQL())
}

// A partition child writes no constraint of its own, so it writes no comment on
// one either, and a copy of the parent's key is written with the parent.
func TestTable_CommentSQL_partitionChild(t *testing.T) {
	parent := "public.events"
	bound := "FOR VALUES FROM (0) TO (10)"
	child := newTable("public", "events_0")
	child.PartitionOf = &parent
	child.PartitionBound = &bound
	comment := "own check"
	child.Constraints.Set("events_0_check", &model.Constraint{Name: "events_0_check", Type: 'c', Definition: "CHECK (id < 10)", Comment: &comment})
	fk := &model.ForeignKey{Schema: "public", Table: "events_0"}
	fk.Name = "events_org_fkey"
	fk.Inherited = true
	fk.Comment = &comment
	child.ForeignKeys.Set(fk.Name, fk)
	assert.Empty(t, child.CommentSQL())
}

// A constraint an INHERITS child only inherits is written with the parent.
func TestTable_CommentSQL_inheritedConstraint(t *testing.T) {
	tbl := newTable("public", "users")
	comment := "inherited"
	tbl.Constraints.Set("users_check", &model.Constraint{Name: "users_check", Type: 'c', Definition: "CHECK (id > 0)", Inherited: true, Comment: &comment})
	assert.Empty(t, tbl.CommentSQL())
}

func TestTable_CommentSQL_noComments(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	assert.Empty(t, tbl.CommentSQL())
}

func TestTablesToSQL(t *testing.T) {
	tables := orderedmap.New[string, *model.Table]()
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("users_pkey", &model.Constraint{Name: "users_pkey", Definition: "PRIMARY KEY (id)"})
	tables.Set("public.users", tbl)

	got := model.TablesToSQL(tables)
	assert.Contains(t, got, "-- public.users")
	assert.Contains(t, got, "CREATE TABLE public.users")
}

func TestTablesToSQL_withIndexAndFK(t *testing.T) {
	tables := orderedmap.New[string, *model.Table]()
	tbl := newTable("public", "orders")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.Indexes.Set("idx_user", &model.Index{Definition: "CREATE INDEX idx_user ON public.orders USING btree (user_id)"})
	tbl.ForeignKeys.Set("fk_user", &model.ForeignKey{
		Name: "fk_user", Definition: "FOREIGN KEY (user_id) REFERENCES public.users(id)", Validated: true,
		Schema: "public",
		Table:  "orders",
	})
	comment := "Orders table"
	tbl.Comment = &comment
	tables.Set("public.orders", tbl)

	got := model.TablesToSQL(tables)
	assert.Contains(t, got, "-- public.orders")
	assert.Contains(t, got, "CREATE TABLE public.orders")
	assert.Contains(t, got, "CREATE INDEX idx_user")
	assert.Contains(t, got, "ADD CONSTRAINT fk_user")
	assert.Contains(t, got, "COMMENT ON TABLE public.orders")
}

func TestTablesToSQL_multipleTables(t *testing.T) {
	tables := orderedmap.New[string, *model.Table]()
	t1 := newTable("public", "a")
	t1.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	tables.Set("public.a", t1)
	t2 := newTable("public", "b")
	t2.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer"})
	tables.Set("public.b", t2)

	got := model.TablesToSQL(tables)
	assert.Contains(t, got, "-- public.a")
	assert.Contains(t, got, "-- public.b")
}

func TestTable_StorageSQL(t *testing.T) {
	tbl := newTable("public", "docs")
	// A column at its type's own strategy carries nothing.
	tbl.Columns.Set("title", &model.Column{Name: "title", TypeName: "text", StorageType: "extended", TypeStorage: "extended"})
	tbl.Columns.Set("body", &model.Column{Name: "body", TypeName: "text", StorageType: "external", TypeStorage: "extended"})
	tbl.Columns.Set("note", &model.Column{Name: "note", TypeName: "text", StorageType: "extended", TypeStorage: "extended", Compression: "pglz"})

	assert.Equal(t, []string{
		"ALTER TABLE public.docs ALTER COLUMN body SET STORAGE EXTERNAL;",
		"ALTER TABLE public.docs ALTER COLUMN note SET COMPRESSION pglz;",
	}, tbl.StorageSQL())
}

func TestTable_StorageSQL_Empty(t *testing.T) {
	tbl := newTable("public", "docs")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", StorageType: "plain", TypeStorage: "plain"})
	assert.Empty(t, tbl.StorageSQL())
}

// A partition child declares no columns of its own and takes the strategy from
// its parent, so the statements belong to the parent alone.
func TestTable_StorageSQL_PartitionChild(t *testing.T) {
	tbl := newTable("public", "docs_1")
	parent := "public.docs"
	bound := "FOR VALUES FROM (0) TO (10)"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.Columns.Set("body", &model.Column{Name: "body", TypeName: "text", StorageType: "external", TypeStorage: "extended"})
	assert.Empty(t, tbl.StorageSQL())
}

// An INHERITS child declares columns of its own, so their statements are its.
func TestTable_StorageSQL_InheritsChild(t *testing.T) {
	tbl := newTable("public", "child")
	parent := "public.parent"
	tbl.PartitionOf = &parent
	tbl.Columns.Set("body", &model.Column{Name: "body", TypeName: "text", StorageType: "external", TypeStorage: "extended"})
	assert.Equal(t, []string{
		"ALTER TABLE public.child ALTER COLUMN body SET STORAGE EXTERNAL;",
	}, tbl.StorageSQL())
}

func TestSetCompressionSQL_Default(t *testing.T) {
	// An empty method hands the column back to default_toast_compression.
	assert.Equal(t,
		"ALTER TABLE public.docs ALTER COLUMN body SET COMPRESSION default;",
		model.SetCompressionSQL("public.docs", "body", ""))
}

func TestTableToSQL_IncludesStorage(t *testing.T) {
	tbl := newTable("public", "docs")
	tbl.Columns.Set("body", &model.Column{Name: "body", TypeName: "text", StorageType: "main", TypeStorage: "extended"})
	out := model.TableToSQL(tbl)
	assert.Contains(t, out, "CREATE TABLE public.docs")
	assert.Contains(t, out, "ALTER TABLE public.docs ALTER COLUMN body SET STORAGE MAIN;")
}

func TestTable_StorageParamsSQL_empty(t *testing.T) {
	tbl := newTable("public", "users")
	assert.Empty(t, tbl.StorageParamsSQL())

	tbl.StorageParams = model.SortedStorageParams(nil)
	assert.Empty(t, tbl.StorageParamsSQL())
}

func TestTable_StorageParamsSQL_sortedAndQuoted(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.StorageParams = model.SortedStorageParams(map[string]string{
		"toast.autovacuum_enabled": "off",
		"fillfactor":               "70",
		"autovacuum_enabled":       "off",
	})

	assert.Equal(t,
		"WITH (autovacuum_enabled='off', fillfactor='70', toast.autovacuum_enabled='off')",
		tbl.StorageParamsSQL())
}

func TestTable_SQL_storageParams(t *testing.T) {
	tbl := newTable("public", "users")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true})
	tbl.StorageParams = model.SortedStorageParams(map[string]string{"fillfactor": "70"})

	assert.Equal(t,
		"CREATE TABLE public.users (\n    id integer NOT NULL\n)\nWITH (fillfactor='70');",
		tbl.SQL())
}

func TestTable_SQL_storageParams_partitionOf(t *testing.T) {
	tbl := newTable("public", "events_east")
	parent := "public.events"
	bound := "FOR VALUES FROM ('a') TO ('m')"
	partDef := "LIST (kind)"
	ts := "fast_ssd"
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.Partitioned = true
	tbl.PartitionDef = &partDef
	tbl.TableSpace = &ts
	tbl.StorageParams = model.SortedStorageParams(map[string]string{"fillfactor": "60"})

	// WITH sits between PARTITION BY and TABLESPACE, as the grammar has it.
	assert.Equal(t,
		"CREATE TABLE public.events_east PARTITION OF public.events FOR VALUES FROM ('a') TO ('m')\n"+
			"PARTITION BY LIST (kind)\nWITH (fillfactor='60')\nTABLESPACE fast_ssd;",
		tbl.SQL())
}

func TestTable_SQL_storageParams_inherits(t *testing.T) {
	tbl := newTable("public", "child")
	parent := "public.parent"
	tbl.PartitionOf = &parent
	tbl.Constraints.Set("child_pkey", &model.Constraint{Name: "child_pkey", Definition: "PRIMARY KEY (id)"})
	tbl.StorageParams = model.SortedStorageParams(map[string]string{"fillfactor": "65"})

	assert.Equal(t,
		"CREATE TABLE public.child (\n    CONSTRAINT child_pkey PRIMARY KEY (id)\n)\n"+
			"INHERITS (public.parent)\nWITH (fillfactor='65');",
		tbl.SQL())
}

func TestSetStorageParamsSQL(t *testing.T) {
	assert.Equal(t,
		"ALTER TABLE public.users SET (fillfactor='90', toast.autovacuum_enabled='off');",
		model.SetStorageParamsSQL("public.users", []string{"fillfactor='90'", "toast.autovacuum_enabled='off'"}))
}

func TestResetStorageParamsSQL(t *testing.T) {
	assert.Equal(t,
		"ALTER TABLE public.users RESET (autovacuum_enabled, fillfactor);",
		model.ResetStorageParamsSQL("public.users", []string{"autovacuum_enabled", "fillfactor"}))
}

func TestSortedStorageParams(t *testing.T) {
	params := model.SortedStorageParams(map[string]string{"b": "2", "a": "1", "c": "3"})
	assert.Equal(t, []string{"a", "b", "c"}, params.CollectKeys())
	assert.Equal(t, []string{"1", "2", "3"}, params.CollectValues())
}

func TestTable_SQL_notValidCheckLeftOut(t *testing.T) {
	tbl := newTable("public", "orders")
	tbl.Columns.Set("qty", &model.Column{Name: "qty", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("orders_pkey", &model.Constraint{
		Name: "orders_pkey", Type: model.ConstraintType('p'), Definition: "PRIMARY KEY (qty)",
	})
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)",
	})

	out := tbl.SQL()
	assert.Contains(t, out, "CONSTRAINT orders_pkey PRIMARY KEY (qty)")
	assert.NotContains(t, out, "orders_qty_check")
}

func TestTable_NotValidConSQL(t *testing.T) {
	tbl := newTable("public", "orders")
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)",
	})

	assert.Equal(t,
		[]string{"ALTER TABLE ONLY public.orders ADD CONSTRAINT orders_qty_check CHECK (qty > 0) NOT VALID;"},
		tbl.NotValidConSQL())
}

func TestTable_NotValidConSQL_validatedCheck(t *testing.T) {
	tbl := newTable("public", "orders")
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)", Validated: true,
	})

	assert.Empty(t, tbl.NotValidConSQL())
}

func TestTable_NotValidConSQL_partitioned(t *testing.T) {
	// ALTER TABLE ONLY on a partitioned table is rejected once a partition
	// exists, so ONLY is dropped there.
	def := "RANGE (id)"
	tbl := newTable("public", "orders")
	tbl.Partitioned = true
	tbl.PartitionDef = &def
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)",
	})

	assert.Equal(t,
		[]string{"ALTER TABLE public.orders ADD CONSTRAINT orders_qty_check CHECK (qty > 0) NOT VALID;"},
		tbl.NotValidConSQL())
}

func TestTable_NotValidConSQL_partitionChild(t *testing.T) {
	// A partition child's unvalidated entries are the clones the parent's
	// statement creates, so the child renders nothing.
	parent := "public.orders"
	bound := "FOR VALUES FROM (0) TO (10)"
	tbl := newTable("public", "orders_0")
	tbl.PartitionOf = &parent
	tbl.PartitionBound = &bound
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)",
	})

	assert.Empty(t, tbl.NotValidConSQL())
}

func TestTable_NotValidConSQL_notNull(t *testing.T) {
	// Without a name, PostgreSQL names the constraint. An identity column's
	// NOT NULL is part of the identity and is not rendered.
	tbl := newTable("public", "orders")
	tbl.Columns.Set("id", &model.Column{Name: "id", TypeName: "integer", NotNull: true, NotNullNotValid: true, Identity: model.ColumnIdentity('a')})
	tbl.Columns.Set("qty", &model.Column{Name: "qty", TypeName: "integer", NotNull: true, NotNullNotValid: true, NotNullName: new("orders_qty_nn")})
	tbl.Columns.Set("note", &model.Column{Name: "note", TypeName: "text", NotNull: true, NotNullNotValid: true})
	tbl.Columns.Set("memo", &model.Column{Name: "memo", TypeName: "text", NotNull: true})

	assert.Equal(t,
		[]string{
			"ALTER TABLE public.orders ADD CONSTRAINT orders_qty_nn NOT NULL qty NOT VALID;",
			"ALTER TABLE public.orders ADD NOT NULL note NOT VALID;",
		},
		tbl.NotValidConSQL())
}

func TestTableToSQL_notValidCheck(t *testing.T) {
	tbl := newTable("public", "orders")
	tbl.Columns.Set("qty", &model.Column{Name: "qty", TypeName: "integer", NotNull: true})
	tbl.Constraints.Set("orders_qty_check", &model.Constraint{
		Name: "orders_qty_check", Type: model.ConstraintType('c'), Definition: "CHECK (qty > 0)",
	})

	expected := `-- public.orders
CREATE TABLE public.orders (
    qty integer NOT NULL
);
ALTER TABLE ONLY public.orders ADD CONSTRAINT orders_qty_check CHECK (qty > 0) NOT VALID;`
	assert.Equal(t, expected, model.TableToSQL(tbl))
}

func newInheritsChild(schema, name, parent string) *model.Table {
	tbl := newTable(schema, name)
	tbl.PartitionOf = &parent
	return tbl
}

func TestTable_IsInheritsChild(t *testing.T) {
	parent := "public.parent"
	bound := "FOR VALUES FROM (1) TO (2)"

	child := newInheritsChild("public", "child", parent)
	assert.True(t, child.IsInheritsChild())
	assert.False(t, child.IsPartitionChild())

	part := newInheritsChild("public", "part", parent)
	part.PartitionBound = &bound
	assert.False(t, part.IsInheritsChild())
	assert.True(t, part.IsPartitionChild())

	plain := newTable("public", "plain")
	assert.False(t, plain.IsInheritsChild())
	assert.False(t, plain.IsPartitionChild())
}

// An INHERITS child declares the columns and constraints that are its own, the
// way pg_dump writes it. The catalog leaves out the ones it merely inherits.
func TestTable_SQL_inheritsChildOwnColumns(t *testing.T) {
	tbl := newInheritsChild("public", "child", "public.parent")
	tbl.Columns.Set("extra", &model.Column{Name: "extra", TypeName: "text", NotNull: true})
	tbl.Constraints.Set("child_extra_key", &model.Constraint{
		Name: "child_extra_key", Type: model.ConstraintType('u'), Definition: "UNIQUE (extra)",
	})

	assert.Equal(t,
		"CREATE TABLE public.child (\n"+
			"    extra text NOT NULL,\n"+
			"    CONSTRAINT child_extra_key UNIQUE (extra)\n"+
			")\nINHERITS (public.parent);",
		tbl.SQL())
}

// A child that declares nothing of its own still writes the parentheses.
func TestTable_SQL_inheritsChildNoOwnColumns(t *testing.T) {
	tbl := newInheritsChild("public", "child", "public.parent")

	assert.Equal(t, "CREATE TABLE public.child (\n)\nINHERITS (public.parent);", tbl.SQL())
}

// A NOT VALID check on the child is left out of CREATE TABLE and added by its
// own ALTER, so a reload does not validate it.
func TestTable_NotValidConSQL_inheritsChild(t *testing.T) {
	tbl := newInheritsChild("public", "child", "public.parent")
	tbl.Columns.Set("v", &model.Column{Name: "v", TypeName: "integer"})
	tbl.Constraints.Set("child_v_check", &model.Constraint{
		Name: "child_v_check", Type: model.ConstraintType('c'), Definition: "CHECK (v > 0)",
	})

	assert.Equal(t,
		"CREATE TABLE public.child (\n    v integer\n)\nINHERITS (public.parent);",
		tbl.SQL())
	assert.Equal(t,
		[]string{"ALTER TABLE ONLY public.child ADD CONSTRAINT child_v_check CHECK (v > 0) NOT VALID;"},
		tbl.NotValidConSQL())
}

func keyTable(cons ...*model.Constraint) *model.Table {
	tbl := newTable("public", "t")
	tbl.Columns.Set("c", &model.Column{Name: "c", TypeName: "integer"})
	for _, con := range cons {
		tbl.Constraints.Set(con.Name, con)
	}
	return tbl
}

// A repeated key moves to an ALTER TABLE. The primary key stays inline even
// when it comes later.
func TestTable_FoldedKeySQL(t *testing.T) {
	tbl := keyTable(
		&model.Constraint{Name: "t_c_key", Type: 'u', Definition: "UNIQUE (c)"},
		&model.Constraint{Name: "t_pkey", Type: 'p', Definition: "PRIMARY KEY (c)"},
		&model.Constraint{Name: "t_c_again", Type: 'u', Definition: "UNIQUE (c)"},
		&model.Constraint{Name: "t_c_excl", Type: 'x', Definition: "EXCLUDE USING btree (c WITH =)"},
		&model.Constraint{Name: "t_c_excl2", Type: 'x', Definition: "EXCLUDE USING btree (c WITH =)"},
	)
	assert.Equal(t, []string{
		"ALTER TABLE ONLY public.t ADD CONSTRAINT t_c_key UNIQUE (c);",
		"ALTER TABLE ONLY public.t ADD CONSTRAINT t_c_again UNIQUE (c);",
		"ALTER TABLE ONLY public.t ADD CONSTRAINT t_c_excl2 EXCLUDE USING btree (c WITH =);",
	}, tbl.FoldedKeySQL())
	assert.Equal(t, "CREATE TABLE public.t (\n    c integer,\n    CONSTRAINT t_pkey PRIMARY KEY (c),\n    CONSTRAINT t_c_excl EXCLUDE USING btree (c WITH =)\n);", tbl.SQL())
}

// Keys that differ in deferral or NULLS NOT DISTINCT are both kept.
func TestTable_FoldedKeySQL_DistinctKeys(t *testing.T) {
	tbl := keyTable(
		&model.Constraint{Name: "t_a", Type: 'u', Definition: "UNIQUE (c)"},
		&model.Constraint{Name: "t_b", Type: 'u', Definition: "UNIQUE (c) DEFERRABLE"},
		&model.Constraint{Name: "t_c", Type: 'u', Definition: "UNIQUE NULLS NOT DISTINCT (c)"},
		&model.Constraint{Name: "t_d", Type: 'c', Definition: "CHECK (c > 0)", Validated: true},
		&model.Constraint{Name: "t_e", Type: 'c', Definition: "CHECK (c > 0)", Validated: true},
	)
	assert.Empty(t, tbl.FoldedKeySQL())
}

func TestTable_FoldedKeySQL_Partitioned(t *testing.T) {
	tbl := keyTable(
		&model.Constraint{Name: "t_a", Type: 'u', Definition: "UNIQUE (c)"},
		&model.Constraint{Name: "t_b", Type: 'u', Definition: "UNIQUE (c)"},
	)
	tbl.Partitioned = true
	assert.Equal(t, []string{"ALTER TABLE public.t ADD CONSTRAINT t_b UNIQUE (c);"}, tbl.FoldedKeySQL())

	parent := "public.p"
	tbl.Partitioned = false
	tbl.PartitionOf = &parent
	bound := "FOR VALUES IN (1)"
	tbl.PartitionBound = &bound
	assert.Empty(t, tbl.FoldedKeySQL())
}

// Keys that differ only in storage parameters or tablespace still match.
func TestTable_FoldedKeySQL_IgnoresStorage(t *testing.T) {
	tbl := keyTable(
		&model.Constraint{Name: "t_a", Type: 'u', Definition: "UNIQUE (c)"},
		&model.Constraint{Name: "t_b", Type: 'u', Definition: "UNIQUE (c) WITH (fillfactor='70')"},
		&model.Constraint{Name: "t_c", Type: 'u', Definition: `UNIQUE (c) USING INDEX TABLESPACE "my space" DEFERRABLE`},
		&model.Constraint{Name: "t_d", Type: 'u', Definition: "UNIQUE (c) DEFERRABLE"},
	)
	assert.Equal(t, []string{
		"ALTER TABLE ONLY public.t ADD CONSTRAINT t_b UNIQUE (c) WITH (fillfactor='70');",
		"ALTER TABLE ONLY public.t ADD CONSTRAINT t_d UNIQUE (c) DEFERRABLE;",
	}, tbl.FoldedKeySQL())
}

// A key written USING INDEX cannot sit in CREATE TABLE, since its index does
// not exist yet. It is added after the table and its indexes.
func TestTable_UsingIndexConSQL(t *testing.T) {
	tbl := keyTable(
		&model.Constraint{Name: "t_pkey", Type: 'p', Definition: "PRIMARY KEY USING INDEX t_idx", IndexName: "t_idx"},
		&model.Constraint{Name: "t_c_key", Type: 'u', Definition: "UNIQUE (c)"},
	)
	idxComment := "idx"
	tbl.Indexes.Set("t_idx", &model.Index{Name: "t_idx", Schema: "public", Table: "t", Definition: "CREATE UNIQUE INDEX t_idx ON public.t USING btree (c)", Comment: &idxComment})

	assert.Equal(t, []string{"ALTER TABLE ONLY public.t ADD CONSTRAINT t_pkey PRIMARY KEY USING INDEX t_idx;"}, tbl.UsingIndexConSQL())
	assert.Equal(t, `-- public.t
CREATE TABLE public.t (
    c integer,
    CONSTRAINT t_c_key UNIQUE (c)
);
CREATE UNIQUE INDEX t_idx ON public.t USING btree (c);
COMMENT ON INDEX public.t_idx IS 'idx';
ALTER TABLE ONLY public.t ADD CONSTRAINT t_pkey PRIMARY KEY USING INDEX t_idx;`, model.TableToSQL(tbl))
}
