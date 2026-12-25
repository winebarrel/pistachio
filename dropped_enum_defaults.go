package pistachio

import (
	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/internal/pgast"
	"github.com/winebarrel/pistachio/model"
)

// droppedEnums finds references to the enums a plan drops.
type droppedEnums struct {
	refs *referenceRenames
}

// newDroppedEnums collects the current enums the desired schema has neither
// under their own name nor through one of the renames in refs.
func newDroppedEnums(current, desired *orderedmap.Map[string, *model.Enum], refs *referenceRenames) *droppedEnums {
	renamed := map[string]bool{}
	for _, r := range refs.types {
		renamed[model.Ident(r.schema, r.from)] = true
	}
	var dropped []objectRename
	for k, e := range current.All() {
		if !desired.Has(k) && !renamed[k] {
			dropped = append(dropped, objectRename{schema: e.Schema, from: e.Name, to: e.Name})
		}
	}
	return &droppedEnums{refs: &referenceRenames{types: dropped, searchPath: refs.searchPath}}
}

// markDefaults returns tables with ResetDefault set on the columns whose
// default names a dropped enum. A type change keeps the cast to the old type
// in the default, and PostgreSQL refuses DROP TYPE while it is there. The diff
// ignores a cast on a literal, so without the mark it plans nothing for the
// default. A table with nothing to mark is shared, not copied.
func (d *droppedEnums) markDefaults(tables *orderedmap.Map[string, *model.Table]) *orderedmap.Map[string, *model.Table] {
	if len(d.refs.types) == 0 {
		return tables
	}
	out := tables.Clone()
	for key, t := range tables.All() {
		var cols *orderedmap.Map[string, *model.Column]
		for name, col := range t.Columns.All() {
			if col.Default == nil || !d.isType(col.TypeName) && !d.inExpr(*col.Default) {
				continue
			}
			if cols == nil {
				cols = t.Columns.Clone()
			}
			c := *col
			c.ResetDefault = true
			cols.Set(name, &c)
		}
		if cols != nil {
			copied := *t
			copied.Columns = cols
			out.Set(key, &copied)
		}
	}
	return out
}

// isType reports whether typeName is a dropped enum or an array of one. pista
// diff needs it: a schema file writes the default without the cast.
func (d *droppedEnums) isType(typeName string) bool {
	_, ok := d.refs.renameType(typeName)
	return ok
}

// inExpr reports whether expr casts to a dropped enum.
func (d *droppedEnums) inExpr(expr string) bool {
	_, target, err := pgast.ParseExpr(expr)
	if err != nil {
		return false
	}
	found := false
	pgast.Walk(target.Val, pgast.WalkOptions{}, func(_ pgast.Ctx, node *pg_query.Node) *pg_query.Node {
		if tc := node.GetTypeCast(); tc != nil {
			var parts []string
			for _, n := range tc.GetTypeName().GetNames() {
				parts = append(parts, n.GetString_().GetSval())
			}
			found = found || d.isType(model.Ident(parts...))
		}
		return node
	})
	return found
}
