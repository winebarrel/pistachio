package diff

import (
	"github.com/winebarrel/orderedmap/v2"
	"github.com/winebarrel/pistachio/model"
)

// commentOnSQL returns COMMENT ON target setting comment, or clearing it when
// comment is nil.
func commentOnSQL(target string, comment *string) string {
	if comment == nil {
		return "COMMENT ON " + target + " IS NULL;"
	}
	return "COMMENT ON " + target + " IS " + model.QuoteLiteral(*comment) + ";"
}

// equalPtr reports whether a and b are both nil or point to equal values.
func equalPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// orEmpty returns m, or an empty map when the caller built its model without
// one. The catalog and the parser always set it, other callers may not.
func orEmpty[V any](m *orderedmap.Map[string, V]) *orderedmap.Map[string, V] {
	if m == nil {
		return orderedmap.New[string, V]()
	}
	return m
}
