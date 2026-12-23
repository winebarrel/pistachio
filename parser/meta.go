package parser

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// metaDirectivePattern matches -- pista:meta and captures what follows it, if
// anything.
var metaDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:meta(?:[ \t]+(.*?))?[ \t]*\r?$`)

// metaKeyPattern is what a key of -- pista:meta may hold. A key never
// contains a space, an equals sign or a quote, so the argument splits without
// rules for them.
var metaKeyPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// MetaKey is one key that --allow-meta-key allows. On is the kind of object
// the key may be written for, table, column or view, and empty for any of
// them. view covers materialized views.
type MetaKey struct {
	On  string
	Key string
}

// UnmarshalText reads <key> or <kind>:<key>. A key never contains a colon.
func (k *MetaKey) UnmarshalText(text []byte) error {
	on, key, found := strings.Cut(string(text), ":")
	if !found {
		on, key = "", on
	} else if on == "" {
		return fmt.Errorf("%s: the kind must be table, column or view, not empty", text)
	} else if on != "table" && on != "column" && on != "view" {
		return fmt.Errorf("%s: the kind must be table, column or view, not %s", text, on)
	}
	if !metaKeyPattern.MatchString(key) {
		return fmt.Errorf("invalid key %q (letters, digits, _, . and - only)", key)
	}
	*k = MetaKey{On: on, Key: key}
	return nil
}

// metaKinds names the kinds of object -- pista:meta applies to, as MetaKey
// does.
var metaKinds = map[targetKind]string{
	targetTable:   "table",
	targetColumn:  "column",
	targetView:    "view",
	targetMatView: "view",
}

// checkMetaKeys refuses a key of one -- pista:meta that allowed does not hold
// for the kind it is written for. comment is the directive in the prefix form,
// form is how it is written, and offset is where it starts in the parsed
// input. An empty list allows every key.
func checkMetaKeys(comment, form string, offset int, kind targetKind, allowed []MetaKey) error {
	if len(allowed) == 0 {
		return nil
	}
	on := metaKinds[kind]
	m := metaDirectivePattern.FindStringSubmatchIndex(comment)
	// validateMetaDirectives has checked the argument.
	entries, _ := parseMetaArg(comment[m[2]:m[3]])
	for _, e := range entries {
		if !slices.ContainsFunc(allowed, func(k MetaKey) bool { return k.Key == e.key && (k.On == "" || k.On == on) }) {
			return &locatedError{msg: fmt.Sprintf("%smeta: key %s is not allowed on a %s", form, e.key, on), offset: offset + m[2] + e.offset}
		}
	}
	return nil
}

// MetaObject names the table, view or column that -- pista:meta is written
// before. Name is the qualified name of the table or view. Column is the name
// of the column, and empty for the table or view. View tells a view from a
// table.
type MetaObject struct {
	View   bool
	Name   string
	Column string
}

// metaEntry is one key and value of -- pista:meta. offset is where the key
// starts in the argument.
type metaEntry struct {
	key    string
	value  string
	offset int
}

// parseMetaArg splits the argument of -- pista:meta into its keys and values.
// Spaces separate the items, and the first equals sign of an item separates
// the key from the value. A key without an equals sign, or with nothing after
// it, has the empty value. A value that starts with a single quote runs to the
// closing quote, as an SQL string literal does, with a doubled quote standing
// for one. An item that starts with -- starts a comment, which runs to the end
// of the line, as the reason of -- pista:lint-ignore does. The offset of an
// error is in the argument.
func parseMetaArg(s string) ([]metaEntry, *locatedError) {
	var entries []metaEntry
	isSpace := func(i int) bool { return s[i] == ' ' || s[i] == '\t' }

	i := 0
	for {
		for i < len(s) && isSpace(i) {
			i++
		}
		if i >= len(s) || strings.HasPrefix(s[i:], "--") {
			return entries, nil
		}

		start := i
		for i < len(s) && !isSpace(i) && s[i] != '=' {
			i++
		}
		key := s[start:i]
		if key == "" {
			return nil, &locatedError{msg: "-- pista:meta: missing key before =", offset: start}
		}
		if !metaKeyPattern.MatchString(key) {
			return nil, &locatedError{msg: fmt.Sprintf("-- pista:meta: invalid key %s (letters, digits, _, . and - only)", key), offset: start}
		}

		var value string
		if i < len(s) && s[i] == '=' {
			i++
			if i < len(s) && s[i] == '\'' {
				var err *locatedError
				if value, i, err = scanMetaQuoted(s, i); err != nil {
					return nil, err
				}
			} else {
				valueStart := i
				for i < len(s) && !isSpace(i) {
					i++
				}
				value = s[valueStart:i]
			}
		}

		entries = append(entries, metaEntry{key: key, value: value, offset: start})
	}
}

// scanMetaQuoted reads the quoted value that starts at pos and returns it with
// the offset just past the closing quote, which must end the argument or be
// followed by a space.
func scanMetaQuoted(s string, pos int) (string, int, *locatedError) {
	var b strings.Builder
	for i := pos + 1; i < len(s); i++ {
		if s[i] != '\'' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 < len(s) && s[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		if end := i + 1; end < len(s) && s[end] != ' ' && s[end] != '\t' {
			return "", 0, &locatedError{msg: "-- pista:meta: a space must follow the closing quote", offset: end}
		}
		return b.String(), i + 1, nil
	}
	return "", 0, &locatedError{msg: "-- pista:meta: unterminated quoted value", offset: pos}
}

// validateMetaDirectives checks the argument of every -- pista:meta in the
// file, one in a block comment included, as validateDirectives does for the
// other directives.
func validateMetaDirectives(rawSQL string) error {
	for _, m := range metaDirectivePattern.FindAllStringSubmatchIndex(rawSQL, -1) {
		if m[2] < 0 {
			return &locatedError{msg: "-- pista:meta requires an argument", offset: m[0]}
		}
		entries, err := parseMetaArg(rawSQL[m[2]:m[3]])
		if err != nil {
			return &locatedError{msg: err.msg, offset: m[2] + err.offset}
		}
		if len(entries) == 0 {
			return &locatedError{msg: "-- pista:meta requires an argument", offset: m[0]}
		}
	}
	return nil
}

// addMetaLines merges the -- pista:meta lines in text into dst, refusing a key
// written twice. base is the offset of text in the parsed input. The lines
// have been checked by validateMetaDirectives, so only a duplicate fails.
func addMetaLines(dst map[string]string, text string, base int) (map[string]string, error) {
	for _, m := range metaDirectivePattern.FindAllStringSubmatchIndex(text, -1) {
		entries, _ := parseMetaArg(text[m[2]:m[3]])
		for _, e := range entries {
			if _, ok := dst[e.key]; ok {
				return nil, &locatedError{msg: "-- pista:meta: duplicate key " + e.key, offset: base + m[2] + e.offset}
			}
			if dst == nil {
				dst = map[string]string{}
			}
			dst[e.key] = e.value
		}
	}
	return dst, nil
}

// extractMetaDirectives returns the keys and values of the -- pista:meta lines
// before each statement and the postfix ones on its first line, by
// StmtLocation. Every line counts.
func extractMetaDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) (map[int32]map[string]string, error) {
	directives := map[int32]map[string]string{}
	if !strings.Contains(rawSQL, "pista:meta") {
		return directives, nil
	}

	for _, stmt := range stmts {
		leading := leadingDirectiveText(stmtRegion(rawSQL, stmt))
		meta, err := addMetaLines(nil, leading, int(stmt.StmtLocation))
		if err != nil {
			return nil, err
		}
		for _, c := range postfix[int(stmtStart(rawSQL, stmt))] {
			if meta, err = addMetaLines(meta, c.text, c.offset); err != nil {
				return nil, err
			}
		}
		if meta != nil {
			directives[stmt.StmtLocation] = meta
		}
	}

	return directives, nil
}

// extractInlineMeta scans the element list of a CREATE TABLE statement for
// -- pista:meta lines. It maps the offset of the element that follows to its
// keys and values, as extractInlineLintIgnores does for its rule names. base
// is the offset of rawCreateTableSQL in the parsed input, and postfix holds the
// postfix directives by the offset of their element.
func extractInlineMeta(rawCreateTableSQL string, base int32, postfix map[int][]postfixComment) (map[int32]map[string]string, error) {
	result := map[int32]map[string]string{}
	// As in extractInlineDirectives, a postfix directive can be outside the
	// text.
	if len(postfix) == 0 && !strings.Contains(rawCreateTableSQL, "pista:meta") {
		return result, nil
	}

	parenIdx := strings.Index(rawCreateTableSQL, "(")
	if parenIdx < 0 {
		return result, nil
	}

	var pending map[string]string
	offset := parenIdx
	for _, line := range strings.SplitAfter(rawCreateTableSQL[parenIdx:], "\n") {
		lineStart := offset
		offset += len(line)

		if metaDirectivePattern.MatchString(line) {
			var err error
			if pending, err = addMetaLines(pending, line, int(base)+lineStart); err != nil {
				return nil, err
			}
			continue
		}
		// The opening parenthesis and a leading comma belong to no element.
		trimmed := strings.TrimLeft(line, " \t(,")
		trimmed = trimmed[findLeadingCommentEnd(trimmed):]
		if strings.TrimSpace(trimmed) == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		at := base + int32(lineStart+len(line)-len(trimmed))
		for _, c := range postfix[int(at)] {
			var err error
			if pending, err = addMetaLines(pending, c.text, c.offset); err != nil {
				return nil, err
			}
		}
		if pending != nil {
			result[at] = pending
			pending = nil
		}
	}

	return result, nil
}

// addInlineMeta gives the keys and values of the -- pista:meta lines in a
// CREATE TABLE to the column written after them. A line before a table
// constraint applies to nothing.
func addInlineMeta(meta map[MetaObject]map[string]string, cs *pg_query.CreateStmt, fqtn string, byOffset map[int32]map[string]string) {
	for _, elt := range cs.TableElts {
		if cd := elt.GetColumnDef(); cd != nil {
			if m := byOffset[cd.Location]; m != nil {
				meta[MetaObject{Name: fqtn, Column: cd.Colname}] = m
			}
		}
	}
}
