package parser

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"github.com/winebarrel/pistachio/internal/pgast"
	"github.com/winebarrel/pistachio/model"
)

// Each anchored pattern ends with \r? so a file written with CRLF line
// endings reads the same as one written with LF. The carriage return belongs
// to the line ending, not to the directive, and without this a directive on
// such a file was silently ignored: it still carries a known name, so
// validateDirectives raised nothing either.
var (
	renameDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:renamed-from[ \t]+(.+?)[ \t]*\r?$`)
	// Matches -- pista:renamed-from with no name (invalid usage). The pattern
	// above needs a name, so without this a bare directive matched nothing
	// and the object was dropped and created instead of renamed.
	renameWithoutArgPattern  = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:renamed-from[ \t]*\r?$`)
	replacesDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:replaces[ \t]+(.+?)[ \t]*\r?$`)
	// Matches -- pista:replaces with no name (invalid usage).
	replacesWithoutArgPattern   = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:replaces[ \t]*\r?$`)
	retypeUsingDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:retype-using[ \t]+(.+?)[ \t]*\r?$`)
	// Matches -- pista:retype-using with no expression (invalid usage).
	retypeUsingWithoutArgPattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:retype-using[ \t]*\r?$`)
	backfillDirectivePattern     = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:backfill[ \t]+(.+?)[ \t]*\r?$`)
	// Matches -- pista:backfill with no value (invalid usage).
	backfillWithoutArgPattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:backfill[ \t]*\r?$`)
	// execute-first shares a prefix with execute. The execute pattern accepts
	// only whitespace or end-of-line after the name, so an execute-first
	// comment never matches it.
	executeDirectivePattern      = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:execute(?:[ \t]+(.+?))?[ \t]*\r?$`)
	executeFirstDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:execute-first(?:[ \t]+(.+?))?[ \t]*\r?$`)
	concurrentlyDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:concurrently[ \t]*\r?$`)
	// Matches -- pista:concurrently with trailing content (invalid usage).
	concurrentlyWithArgsPattern     = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:concurrently[ \t]+\S`)
	notNullViaCheckDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:not-null-via-check[ \t]*\r?$`)
	// Matches -- pista:not-null-via-check with trailing content (invalid usage).
	notNullViaCheckWithArgsPattern     = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:not-null-via-check[ \t]+\S`)
	notNullViaNotValidDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:not-null-via-not-valid[ \t]*\r?$`)
	// Matches -- pista:not-null-via-not-valid with trailing content (invalid usage).
	notNullViaNotValidWithArgsPattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:not-null-via-not-valid[ \t]+\S`)
	bulkAlterDirectivePattern         = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:bulk-alter[ \t]*\r?$`)
	// Matches -- pista:bulk-alter with trailing content (invalid usage).
	bulkAlterWithArgsPattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:bulk-alter[ \t]+\S`)
	ignoreDirectivePattern   = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:ignore[ \t]*\r?$`)
	// Matches -- pista:lint-ignore and captures what follows it, if anything.
	lintIgnoreDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:lint-ignore(?:[ \t]+(.*?))?[ \t]*\r?$`)
	// Matches -- pista:refuse-hazard and captures what follows it, if anything.
	refuseHazardDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:refuse-hazard(?:[ \t]+(.*?))?[ \t]*\r?$`)
	// Matches -- pista:ignore with trailing content (invalid usage).
	ignoreWithArgsPattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:ignore[ \t]+\S`)
	// Matches any -- pista: directive, capturing the name (if any) after the colon.
	anyDirectivePattern = regexp.MustCompile(`(?m)^[ \t]*--[ \t]*pista:[ \t]*(\S*)`)
)

// knownDirectives lists all recognized directive names.
var knownDirectives = map[string]bool{
	"renamed-from":           true,
	"replaces":               true,
	"execute":                true,
	"execute-first":          true,
	"concurrently":           true,
	"bulk-alter":             true,
	"ignore":                 true,
	"retype-using":           true,
	"not-null-via-check":     true,
	"not-null-via-not-valid": true,
	"backfill":               true,
	"lint-ignore":            true,
	"refuse-hazard":          true,
	"meta":                   true,
}

// RefuseHazardKinds are the kinds -- pista:refuse-hazard takes, the ones
// --refuse-hazard takes.
var RefuseHazardKinds = []string{"rewrite", "scan", "blocks-reads", "blocks-writes"}

// validateDirectives checks for unknown -- pista: directives in the raw SQL
// and returns an error if any are found.
func validateDirectives(rawSQL string) error {
	// Every pattern below needs this text, and most files hold no directive,
	// so this skips the regexp scans of the whole file.
	if !strings.Contains(rawSQL, "pista:") {
		return nil
	}

	matches := anyDirectivePattern.FindAllStringSubmatchIndex(rawSQL, -1)
	for _, m := range matches {
		// m[0] is the match start, m[2]:m[3] the name group.
		raw := rawSQL[m[2]:m[3]]
		name := strings.TrimSpace(raw)
		if name == "" {
			return &locatedError{msg: "invalid directive: -- pista: (missing directive name)", offset: m[0]}
		}
		if !knownDirectives[name] {
			return &locatedError{msg: fmt.Sprintf("unknown directive: -- pista:%s", name), offset: m[2]}
		}
		// The patterns that apply a directive need the name right after the
		// colon, so without this "-- pista: ignore" was silently ignored.
		// The name group can start with a non-ASCII space such as U+00A0,
		// which \S does not exclude and TrimSpace removes.
		if c := rawSQL[m[2]-1]; c == ' ' || c == '\t' || !strings.HasPrefix(raw, name) {
			return &locatedError{msg: fmt.Sprintf("invalid directive: no space is allowed after -- pista: (write -- pista:%s)", name), offset: m[0]}
		}
	}

	if m := renameWithoutArgPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:renamed-from requires an argument", offset: m[0]}
	}

	if m := replacesWithoutArgPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:replaces requires an argument", offset: m[0]}
	}

	if m := retypeUsingWithoutArgPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:retype-using requires an argument", offset: m[0]}
	}

	if m := backfillWithoutArgPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:backfill requires an argument", offset: m[0]}
	}

	if m := concurrentlyWithArgsPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:concurrently does not accept arguments", offset: m[0]}
	}

	if m := notNullViaCheckWithArgsPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:not-null-via-check does not accept arguments", offset: m[0]}
	}

	if m := notNullViaNotValidWithArgsPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:not-null-via-not-valid does not accept arguments", offset: m[0]}
	}

	if m := bulkAlterWithArgsPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:bulk-alter does not accept arguments", offset: m[0]}
	}

	if m := ignoreWithArgsPattern.FindStringIndex(rawSQL); m != nil {
		return &locatedError{msg: "-- pista:ignore does not accept arguments", offset: m[0]}
	}

	if err := validateRefuseHazardDirectives(rawSQL); err != nil {
		return err
	}

	return validateMetaDirectives(rawSQL)
}

// validateRefuseHazardDirectives rejects a -- pista:refuse-hazard that names
// no kind, or one --refuse-hazard does not take.
func validateRefuseHazardDirectives(rawSQL string) error {
	for _, m := range refuseHazardDirectivePattern.FindAllStringSubmatchIndex(rawSQL, -1) {
		if m[2] < 0 || len(splitHazardKinds(rawSQL[m[2]:m[3]])) == 0 {
			return &locatedError{msg: "-- pista:refuse-hazard requires an argument", offset: m[0]}
		}
		arg := rawSQL[m[2]:m[3]]
		for _, k := range hazardKindPattern.FindAllStringIndex(arg, -1) {
			if kind := arg[k[0]:k[1]]; !slices.Contains(RefuseHazardKinds, kind) {
				return &locatedError{
					msg:    fmt.Sprintf("-- pista:refuse-hazard: unknown kind %s (rewrite, scan, blocks-reads or blocks-writes)", kind),
					offset: m[2] + k[0],
				}
			}
		}
	}
	return nil
}

// directiveCommentPattern matches a line comment that holds a directive.
var directiveCommentPattern = regexp.MustCompile(`^--[ \t]*pista:`)

// validateDirectivePlacement rejects a directive that would bind to a
// statement the user did not put it before. Every directive scan reads the
// text before a statement, which starts right after the previous semicolon,
// so a directive after code on the same line went to the next statement.
// The files are joined into one input, so a directive at the end of a file
// went to the first statement of the next file. spans says where each file
// starts; with none, sql is one file.
func validateDirectivePlacement(sql string, spans []fileSpan) error {
	if !strings.Contains(sql, "pista:") {
		return nil
	}

	// The caller has parsed sql already, so the lexer accepts it.
	scan, err := pg_query.Scan(sql)
	if err != nil {
		return fmt.Errorf("failed to scan SQL: %w", err)
	}

	// fileEnd returns the offset where the file holding pos ends.
	fileEnd := func(pos int) int {
		for _, s := range spans {
			if s.start > pos {
				return s.start
			}
		}
		return len(sql)
	}

	for i, tok := range scan.Tokens {
		if tok.Token != pg_query.Token_SQL_COMMENT {
			continue
		}
		start := int(tok.Start)
		if !directiveCommentPattern.MatchString(sql[start:tok.End]) {
			continue
		}
		if !atLineStart(sql, start) {
			return &locatedError{msg: "directive must be on its own line", offset: start}
		}

		// A bare semicolon is an empty statement, which parses to nothing,
		// so it does not count as the statement the directive binds to.
		followed := false
		for _, next := range scan.Tokens[i+1:] {
			if next.Token != pg_query.Token_SQL_COMMENT && next.Token != pg_query.Token_C_COMMENT {
				followed = next.Token != pg_query.Token_ASCII_59 && int(next.Start) < fileEnd(start)
				break
			}
		}
		if !followed {
			return &locatedError{msg: "directive must be followed by a statement in the same file", offset: start}
		}
	}

	return nil
}

// ExecuteStmt represents an arbitrary SQL statement marked with
// -- pista:execute or -- pista:execute-first.
type ExecuteStmt struct {
	SQL      string `json:"sql"`       // The SQL statement to execute
	CheckSQL string `json:"check_sql"` // Optional condition check SQL (empty = always execute)
	// First reports whether the statement came from -- pista:execute-first,
	// which runs before the managed DDL instead of after it. Its check SQL is
	// therefore evaluated against the pre-change schema.
	First bool `json:"first"`
}

// extractExecuteDirectives scans raw SQL for `-- pista:execute [<check SQL>]`
// and `-- pista:execute-first [<check SQL>]` comments and pairs them with the
// following SQL statement.
// Returns the execute statements and a set of statement locations to skip
// during normal parsing.
func extractExecuteDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) ([]*ExecuteStmt, map[int32]bool, error) {
	var executeStmts []*ExecuteStmt
	skipLocations := make(map[int32]bool)

	for _, stmt := range stmts {
		loc := stmt.StmtLocation
		leading := stmtDirectiveText(rawSQL, stmt, postfix)

		// The two directives put the statement on opposite sides of the
		// managed DDL, so carrying both is a contradiction rather than a
		// preference. Repeating one directive still takes the last match.
		matches := executeDirectivePattern.FindAllStringSubmatchIndex(leading, -1)
		firstMatches := executeFirstDirectivePattern.FindAllStringSubmatchIndex(leading, -1)
		if len(matches) > 0 && len(firstMatches) > 0 {
			return nil, nil, errors.New("-- pista:execute and -- pista:execute-first cannot both apply to one statement")
		}
		first := len(firstMatches) > 0
		if first {
			matches = firstMatches
		}
		if len(matches) == 0 {
			continue
		}

		// Deparse the statement to get canonical SQL
		deparsed, err := pg_query.Deparse(&pg_query.ParseResult{
			Version: pgast.ParseTreeVersion,
			Stmts:   []*pg_query.RawStmt{stmt},
		})
		if err != nil {
			return nil, nil, fmt.Errorf("failed to deparse execute statement: %w", err)
		}

		// Use the last match (closest to the actual SQL statement)
		lastMatch := matches[len(matches)-1]
		checkSQL := ""
		if lastMatch[2] >= 0 {
			checkSQL = strings.TrimSpace(leading[lastMatch[2]:lastMatch[3]])
			// Remove trailing semicolons; pgx extended protocol doesn't allow them
			checkSQL = strings.TrimRight(checkSQL, ";")
			checkSQL = strings.TrimSpace(checkSQL)
		}

		executeStmts = append(executeStmts, &ExecuteStmt{
			SQL:      deparsed,
			CheckSQL: checkSQL,
			First:    first,
		})
		skipLocations[loc] = true
	}

	return executeStmts, skipLocations, nil
}

// FormatExecuteStmt formats an ExecuteStmt as SQL with the directive comment.
func FormatExecuteStmt(es *ExecuteStmt) string {
	return FormatExecuteStmtWithNote(es, "")
}

// FormatExecuteStmtWithNote formats an ExecuteStmt with an extra comment line
// between the directive and the SQL. note is used by plan to record that the
// check SQL could not be evaluated, so the statement is shown without a
// verdict. Newlines in note are folded to keep the comment on one line.
func FormatExecuteStmtWithNote(es *ExecuteStmt, note string) string {
	directive := "-- pista:execute"
	if es.First {
		directive += "-first"
	}
	if es.CheckSQL != "" {
		directive += " " + es.CheckSQL
	}
	if note != "" {
		directive += "\n-- " + strings.Join(strings.Fields(note), " ")
	}
	sql := strings.TrimRight(es.SQL, " \t\r\n")
	if !strings.HasSuffix(sql, ";") {
		sql += ";"
	}
	return directive + "\n" + sql
}

// qualifyRenameFrom qualifies a renamed-from value with the default schema
// if it does not already contain a schema. Quoted identifiers containing
// dots (e.g. `"a.b"`) are treated as a single identifier.
func qualifyRenameFrom(value, defaultSchema string) string {
	parts := model.UnquoteQualifiedName(value)
	if len(parts) >= 2 {
		return model.Ident(parts...)
	}
	return model.Ident(defaultSchema, parts[0])
}

// normalizeUnqualifiedDirective normalizes a renamed-from directive value
// for unqualified names (columns, constraints, indexes, foreign keys)
// by unquoting the identifier. If a schema-qualified name is provided
// (e.g. "public.old_idx"), only the last part is used.
// The result matches the unquoted name used as orderedmap keys by the parser.
func normalizeUnqualifiedDirective(s string) string {
	parts := model.SplitQualifiedName(s)
	// Use the last part (the actual name, ignoring any schema prefix)
	last := parts[len(parts)-1]
	return model.UnquoteIdent(last)
}

// extractStmtDirectives scans raw SQL for `-- pista:renamed-from <name>` comments
// that appear in each statement's raw text region (including leading comments).
// pgast.Parse starts StmtLocation/StmtLen after the previous statement's
// semicolon, so the leading comments are part of each statement's text and
// we scan it for the directive.
// Returns a map from StmtLocation to the old name string.
func extractStmtDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]string {
	return extractArgDirectives(renameDirectivePattern, rawSQL, stmts, postfix)
}

// extractReplacesDirectives scans raw SQL for `-- pista:replaces <name>`
// comments in each statement's leading comment region.
// Returns a map from StmtLocation to the replaced name.
func extractReplacesDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]string {
	return extractArgDirectives(replacesDirectivePattern, rawSQL, stmts, postfix)
}

// extractArgDirectives returns, for each statement, the argument of the last
// directive the pattern matches in its leading comment region.
func extractArgDirectives(pattern *regexp.Regexp, rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]string {
	directives := make(map[int32]string)

	for _, stmt := range stmts {
		loc := stmt.StmtLocation
		leading := stmtDirectiveText(rawSQL, stmt, postfix)

		matches := pattern.FindAllStringSubmatch(leading, -1)
		if len(matches) > 0 {
			// Use the last match (closest to the actual SQL statement)
			renameFrom := strings.TrimSpace(matches[len(matches)-1][1])
			if renameFrom != "" {
				directives[loc] = renameFrom
			}
		}
	}

	return directives
}

// extractConcurrentlyDirectives scans raw SQL for `-- pista:concurrently` comments
// that appear in each statement's leading comment region.
// Returns a set of StmtLocations that have the directive.
func extractConcurrentlyDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]bool {
	return extractFlagDirectives(concurrentlyDirectivePattern, rawSQL, stmts, postfix)
}

// extractBulkAlterDirectives scans raw SQL for `-- pista:bulk-alter` comments
// that appear in each statement's leading comment region.
// Returns a set of StmtLocations that have the directive.
func extractBulkAlterDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]bool {
	return extractFlagDirectives(bulkAlterDirectivePattern, rawSQL, stmts, postfix)
}

// extractIgnoreDirectives scans raw SQL for `-- pista:ignore` comments that
// appear in each statement's leading comment region.
// Returns a set of StmtLocations that have the directive.
func extractIgnoreDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]bool {
	return extractFlagDirectives(ignoreDirectivePattern, rawSQL, stmts, postfix)
}

// extractLintIgnoreDirectives scans each statement's leading comment region
// for `-- pista:lint-ignore <rule>...` comments. Every such line counts.
// Returns a map from StmtLocation to the rule names.
func extractLintIgnoreDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32][]string {
	directives := make(map[int32][]string)

	for _, stmt := range stmts {
		leading := stmtDirectiveText(rawSQL, stmt, postfix)
		for _, m := range lintIgnoreDirectivePattern.FindAllStringSubmatch(leading, -1) {
			directives[stmt.StmtLocation] = append(directives[stmt.StmtLocation], lintIgnoreNames(m[1])...)
		}
	}

	return directives
}

// extractRefuseHazardDirectives scans each statement's leading comment
// region for `-- pista:refuse-hazard <kind>...` comments. Every such line
// counts, and a kind named twice is kept once.
// Returns a map from StmtLocation to the kinds.
func extractRefuseHazardDirectives(rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32][]string {
	directives := make(map[int32][]string)

	for _, stmt := range stmts {
		leading := stmtDirectiveText(rawSQL, stmt, postfix)
		for _, m := range refuseHazardDirectivePattern.FindAllStringSubmatch(leading, -1) {
			for _, kind := range splitHazardKinds(m[1]) {
				if !slices.Contains(directives[stmt.StmtLocation], kind) {
					directives[stmt.StmtLocation] = append(directives[stmt.StmtLocation], kind)
				}
			}
		}
	}

	return directives
}

// hazardKindPattern matches one kind in the argument of
// -- pista:refuse-hazard, where commas and spaces separate them.
var hazardKindPattern = regexp.MustCompile(`[^, \t]+`)

// splitHazardKinds splits the argument of -- pista:refuse-hazard into kinds.
func splitHazardKinds(s string) []string {
	return hazardKindPattern.FindAllString(s, -1)
}

// lintIgnoreReason matches the reason that may follow the rule names of
// -- pista:lint-ignore: a "--" after a space, and the rest of the line.
var lintIgnoreReason = regexp.MustCompile(`[ \t]--.*$`)

// lintIgnoreNames returns the rule names a -- pista:lint-ignore argument
// turns off. With no name, it turns off every rule, which LintIgnoreAll
// stands for.
func lintIgnoreNames(arg string) []string {
	if names := splitRuleNames(arg); len(names) > 0 {
		return names
	}
	return []string{LintIgnoreAll}
}

// splitRuleNames splits the argument of -- pista:lint-ignore into rule names,
// leaving out the reason after " --". Commas and spaces separate the names.
func splitRuleNames(s string) []string {
	s = lintIgnoreReason.ReplaceAllString(" "+s, "")
	return strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t'
	})
}

// extractFlagDirectives scans raw SQL for argument-less directive comments
// matching pattern in each statement's leading comment region.
// Returns a set of StmtLocations that have the directive.
func extractFlagDirectives(pattern *regexp.Regexp, rawSQL string, stmts []*pg_query.RawStmt, postfix map[int][]postfixComment) map[int32]bool {
	directives := make(map[int32]bool)

	for _, stmt := range stmts {
		loc := stmt.StmtLocation
		leading := stmtDirectiveText(rawSQL, stmt, postfix)

		if pattern.MatchString(leading) {
			directives[loc] = true
		}
	}

	return directives
}

// findLeadingCommentEnd returns the byte offset where the whitespace and
// comments before a statement end and the statement begins. Both comment forms
// count, so a directive written after a `/* ... */` block is still part of the
// leading text. A string of nothing but comments returns its length, so the
// offset always stays within the string.
func findLeadingCommentEnd(s string) int {
	offset := 0
	for offset < len(s) {
		switch {
		case isSQLSpace(s[offset]):
			offset++
		case strings.HasPrefix(s[offset:], "--"):
			i := strings.IndexByte(s[offset:], '\n')
			if i < 0 {
				return len(s)
			}
			offset += i + 1
		case strings.HasPrefix(s[offset:], "/*"):
			end := blockCommentEnd(s, offset)
			if end < 0 {
				return len(s)
			}
			offset = end
		default:
			return offset
		}
	}
	return offset
}

func isSQLSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

// leadingDirectiveText returns the whitespace and comments before a statement,
// with the body of every block comment blanked out. A directive inside a block
// comment is commented out like anything else, so a scan must not see it, while
// blanking rather than removing keeps the offsets extractExecuteDirectives
// slices a check SQL out of.
func leadingDirectiveText(region string) string {
	return blankBlockComments(region[:findLeadingCommentEnd(region)])
}

// blankBlockComments replaces every byte of a block comment, its delimiters
// included, with a space, leaving newlines in place so line-anchored patterns
// still see the same lines.
func blankBlockComments(s string) string {
	if !strings.Contains(s, "/*") {
		return s
	}

	out := []byte(s)
	for i := 0; i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], "--"):
			// A line comment runs to the end of the line, so a `/*` in it
			// opens nothing.
			j := strings.IndexByte(s[i:], '\n')
			if j < 0 {
				i = len(s)
			} else {
				i += j + 1
			}
		case strings.HasPrefix(s[i:], "/*"):
			end := blockCommentEnd(s, i)
			if end < 0 {
				end = len(s)
			}
			for k := i; k < end; k++ {
				if out[k] != '\n' {
					out[k] = ' '
				}
			}
			i = end
		default:
			i++
		}
	}
	return string(out)
}

// blockCommentEnd returns the offset just past the block comment that starts at
// pos, or -1 when it is never closed. PostgreSQL nests block comments, so an
// inner `/*` takes a `*/` of its own to close.
func blockCommentEnd(s string, pos int) int {
	depth := 0
	for i := pos; i+1 < len(s); {
		switch {
		case s[i] == '/' && s[i+1] == '*':
			depth++
			i += 2
		case s[i] == '*' && s[i+1] == '/':
			depth--
			i += 2
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return -1
}

// inlineDirectives holds the directives for columns and constraints within a CREATE TABLE.
type inlineDirectives struct {
	Columns            map[string]string // new column name -> old column name
	Constraints        map[string]string // new constraint name -> old constraint name
	RetypeUsing        map[string]string // column name -> USING expression
	NotNullViaCheck    map[string]bool   // column name -> -- pista:not-null-via-check
	NotNullViaNotValid map[string]bool   // column name -> -- pista:not-null-via-not-valid
	Backfill           map[string]string // column name -> -- pista:backfill value
}

// extractInlineDirectives scans the raw text of a CREATE TABLE statement for
// `-- pista:renamed-from <old_name>`, `-- pista:retype-using <expression>`,
// `-- pista:not-null-via-check`, `-- pista:not-null-via-not-valid` and
// `-- pista:backfill <value>` directives that appear on lines immediately before
// column or constraint definitions, or after them on the same line with --<.
// retype-using, not-null-via-check, not-null-via-not-valid and backfill apply
// to a column only. base is the offset of rawCreateTableSQL in the parsed
// input, and postfix holds the postfix directives by the offset of their
// element.
func extractInlineDirectives(rawCreateTableSQL string, base int32, postfix map[int][]postfixComment) *inlineDirectives {
	result := &inlineDirectives{
		Columns:            make(map[string]string),
		Constraints:        make(map[string]string),
		RetypeUsing:        make(map[string]string),
		NotNullViaCheck:    make(map[string]bool),
		NotNullViaNotValid: make(map[string]bool),
		Backfill:           make(map[string]string),
	}

	// Every directive needs this text, and most statements hold none. A
	// postfix directive after the closing parenthesis and the semicolon is
	// outside the text, so the shortcut holds only when there is none.
	if len(postfix) == 0 && !strings.Contains(rawCreateTableSQL, "pista:") {
		return result
	}

	// Only scan lines inside the column/constraint list (after the opening parenthesis)
	parenIdx := strings.Index(rawCreateTableSQL, "(")
	if parenIdx < 0 {
		return result
	}

	var pendingRename, pendingRetype, pendingBackfill string
	var pendingNotNull, pendingNotValid bool
	// read takes a directive line into the pending directives and reports
	// whether it held one.
	read := func(line string) bool {
		if m := renameDirectivePattern.FindStringSubmatch(line); m != nil {
			pendingRename = normalizeUnqualifiedDirective(m[1])
			return true
		}
		if m := retypeUsingDirectivePattern.FindStringSubmatch(line); m != nil {
			pendingRetype = m[1]
			return true
		}
		if notNullViaCheckDirectivePattern.MatchString(line) {
			pendingNotNull = true
			return true
		}
		if notNullViaNotValidDirectivePattern.MatchString(line) {
			pendingNotValid = true
			return true
		}
		if m := backfillDirectivePattern.FindStringSubmatch(line); m != nil {
			pendingBackfill = m[1]
			return true
		}
		// Read by extractInlineLintIgnores.
		return lintIgnoreDirectivePattern.MatchString(line)
	}

	offset := parenIdx
	for _, line := range strings.SplitAfter(rawCreateTableSQL[parenIdx:], "\n") {
		lineStart := offset
		offset += len(line)

		if read(line) {
			continue
		}

		// A leading comma belongs to the previous element, so the name that
		// follows it is the one the directive renames.
		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), ","))
		// A block comment before the element is not the element.
		trimmed = strings.TrimSpace(trimmed[findLeadingCommentEnd(trimmed):])

		// Blank lines and other comments keep the pending directives.
		if trimmed == "" || strings.HasPrefix(trimmed, "--") {
			continue
		}
		if at := elementOffset(line, int(base)+lineStart); at >= 0 {
			for _, c := range postfix[at] {
				read(c.text)
			}
		}
		if pendingRename != "" || pendingRetype != "" || pendingNotNull || pendingNotValid || pendingBackfill != "" {
			upper := strings.ToUpper(trimmed)
			if strings.HasPrefix(upper, "CONSTRAINT ") {
				conName := extractConstraintName(trimmed)
				if conName != "" && pendingRename != "" {
					result.Constraints[conName] = pendingRename
				}
			} else {
				if colName := extractColumnName(trimmed); colName != "" {
					if pendingRename != "" {
						result.Columns[colName] = pendingRename
					}
					if pendingRetype != "" {
						result.RetypeUsing[colName] = pendingRetype
					}
					if pendingNotNull {
						result.NotNullViaCheck[colName] = true
					}
					if pendingNotValid {
						result.NotNullViaNotValid[colName] = true
					}
					if pendingBackfill != "" {
						result.Backfill[colName] = pendingBackfill
					}
				}
			}
		}
		pendingRename = ""
		pendingRetype = ""
		pendingNotNull = false
		pendingNotValid = false
		pendingBackfill = ""
	}

	return result
}

// extractInlineLintIgnores scans the element list of a CREATE TABLE statement
// for -- pista:lint-ignore lines. It maps the offset of the element that
// follows to the rule names, so the parser can match the directive to a
// column or a constraint by where it is written, whatever its name. base is
// the offset of rawCreateTableSQL in the parsed input, and postfix holds the
// postfix directives by the offset of their element.
func extractInlineLintIgnores(rawCreateTableSQL string, base int32, postfix map[int][]postfixComment) map[int32][]string {
	result := make(map[int32][]string)
	// As in extractInlineDirectives, a postfix directive can be outside the
	// text.
	if len(postfix) == 0 && !strings.Contains(rawCreateTableSQL, "pista:") {
		return result
	}

	parenIdx := strings.Index(rawCreateTableSQL, "(")
	if parenIdx < 0 {
		return result
	}

	var pending []string
	offset := parenIdx
	for _, line := range strings.SplitAfter(rawCreateTableSQL[parenIdx:], "\n") {
		lineStart := offset
		offset += len(line)

		if m := lintIgnoreDirectivePattern.FindStringSubmatch(line); m != nil {
			pending = append(pending, lintIgnoreNames(m[1])...)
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
			if m := lintIgnoreDirectivePattern.FindStringSubmatch(c.text); m != nil {
				pending = append(pending, lintIgnoreNames(m[1])...)
			}
		}
		if len(pending) > 0 {
			result[at] = pending
			pending = nil
		}
	}

	return result
}

// extractEnumValueDirectives scans a CREATE TYPE ... AS ENUM statement for
// `-- pista:renamed-from <old_value>` directives on the line before a value
// literal. The statement is tokenized with the pg_query lexer, so any literal
// form (escapes, dollar quoting, multi-line) is recognized. The old value may
// be written as a quoted literal or bare. Returns a map from value index to
// old value. A postfix directive after a value on its line counts too. base is
// the offset of rawCreateEnumSQL in the parsed input, and postfix holds the
// postfix directives by the offset of their element.
func extractEnumValueDirectives(rawCreateEnumSQL string, base int32, postfix map[int][]postfixComment) (map[int]string, error) {
	result := make(map[int]string)

	scan, err := pg_query.Scan(rawCreateEnumSQL)
	if err != nil {
		return nil, fmt.Errorf("failed to scan CREATE TYPE statement: %w", err)
	}

	inValueList := false
	pending := ""
	hasPending := false
	valueIdx := 0

	for _, tok := range scan.Tokens {
		switch tok.Token {
		case pg_query.Token_ASCII_40: // "("
			// Directives before the value list rename the type, not a value.
			inValueList = true
		case pg_query.Token_SQL_COMMENT:
			if !inValueList || !atLineStart(rawCreateEnumSQL, int(tok.Start)) {
				continue
			}
			text := rawCreateEnumSQL[tok.Start:tok.End]
			if m := renameDirectivePattern.FindStringSubmatch(text); m != nil {
				pending = unquoteEnumLiteral(strings.TrimSpace(m[1]))
				hasPending = true
			}
		case pg_query.Token_SCONST, pg_query.Token_USCONST:
			for _, c := range postfix[int(base+tok.Start)] {
				if m := renameDirectivePattern.FindStringSubmatch(c.text); m != nil {
					pending = unquoteEnumLiteral(strings.TrimSpace(m[1]))
					hasPending = true
				}
			}
			if hasPending {
				result[valueIdx] = pending
				hasPending = false
			}
			valueIdx++
		}
	}

	return result, nil
}

// atLineStart reports whether only whitespace precedes pos on its line.
func atLineStart(s string, pos int) bool {
	for i := pos - 1; i >= 0; i-- {
		switch s[i] {
		case '\n':
			return true
		case ' ', '\t', '\r':
			continue
		default:
			return false
		}
	}
	return true
}

// unquoteEnumLiteral strips surrounding single quotes from an enum value and
// unescapes doubled quotes (two quotes become one). Bare values are returned
// as-is; enum values are literals, so no case folding is applied.
func unquoteEnumLiteral(s string) string {
	if val, ok := scanQuoted(s, '\''); ok {
		return val
	}
	return s
}

// scanQuotedIdent scans a quoted identifier from the start of s, handling ""
// escape sequences. Returns the unquoted name and true if successful, and an
// empty name and false otherwise.
func scanQuotedIdent(s string) (string, bool) {
	return scanQuoted(s, '"')
}

// scanQuoted scans a string quoted with q from the start of s, handling
// doubled-quote escape sequences. Returns the unquoted value and true if
// successful, and an empty value and false otherwise.
func scanQuoted(s string, q byte) (string, bool) {
	if len(s) == 0 || s[0] != q {
		return "", false
	}
	var val strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] == q {
			if i+1 < len(s) && s[i+1] == q {
				// Escaped quote
				val.WriteByte(q)
				i++
			} else {
				// End of quoted string
				return val.String(), true
			}
		} else {
			val.WriteByte(s[i])
		}
	}
	return "", false
}

// extractConstraintName extracts the constraint name from a CONSTRAINT line.
// e.g. "CONSTRAINT users_pkey PRIMARY KEY (id)" -> "users_pkey"
func extractConstraintName(line string) string {
	line = strings.TrimSpace(line)
	upper := strings.ToUpper(line)
	if !strings.HasPrefix(upper, "CONSTRAINT ") {
		return ""
	}
	rest := strings.TrimSpace(line[len("CONSTRAINT "):])
	if strings.HasPrefix(rest, `"`) {
		name, _ := scanQuotedIdent(rest)
		return name
	}
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return ""
	}
	return strings.ToLower(fields[0])
}

// extractColumnName extracts the column name from a column definition line.
// Handles both unquoted identifiers and quoted identifiers ("My Column").
func extractColumnName(line string) string {
	line = strings.TrimSpace(line)

	// Skip CONSTRAINT lines
	upper := strings.ToUpper(line)
	if strings.HasPrefix(upper, "CONSTRAINT ") {
		return ""
	}

	if strings.HasPrefix(line, `"`) {
		name, _ := scanQuotedIdent(line)
		return name
	}

	// Unquoted identifier: first word, folded to lowercase per PostgreSQL behavior
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return ""
	}

	name := fields[0]
	// Remove trailing comma if present
	name = strings.TrimSuffix(name, ",")
	return strings.ToLower(name)
}
