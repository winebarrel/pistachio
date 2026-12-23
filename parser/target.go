package parser

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v18"
)

// postfixCommentPattern matches a postfix directive: a line comment that
// starts with --< and holds a directive. It follows code on the same line
// and applies to the element that starts on that line.
var postfixCommentPattern = regexp.MustCompile(`^--<[ \t]*pista:`)

// directiveNamePattern captures the name of a directive in a comment that
// directiveCommentPattern or postfixCommentPattern matched.
var directiveNamePattern = regexp.MustCompile(`pista:([^ \t\r]*)`)

// postfixComment is a postfix directive, rewritten in the prefix form so the
// patterns of the prefix directives read it. The rewrite keeps its length, so
// an offset in text is an offset from offset, where the comment starts in the
// parsed input.
type postfixComment struct {
	offset int
	text   string
}

// postfixAsPrefix rewrites a postfix directive comment in the prefix form.
func postfixAsPrefix(comment string) string {
	return "-- " + comment[len("--<"):]
}

// targetKind is the kind of element a directive applies to: a statement, or
// a part of one.
type targetKind int

const (
	targetOtherStmt targetKind = iota
	targetTable
	targetView
	targetMatView
	targetEnum
	targetDomain
	targetComposite
	targetSequence
	targetIndex
	targetAlterTable
	targetAlterTableConstraint
	targetAlterTableForeignKey
	targetPolicy
	targetTrigger
	targetRoutine
	targetColumn
	targetConstraint
	targetForeignKey
	targetUnnamedConstraint
	targetUnnamedForeignKey
	targetAttribute
	targetEnumValue
)

// targetNames names each kind in an error.
var targetNames = map[targetKind]string{
	targetOtherStmt:            "this statement",
	targetTable:                "CREATE TABLE",
	targetView:                 "CREATE VIEW",
	targetMatView:              "CREATE MATERIALIZED VIEW",
	targetEnum:                 "CREATE TYPE ... AS ENUM",
	targetDomain:               "CREATE DOMAIN",
	targetComposite:            "CREATE TYPE ... AS (...)",
	targetSequence:             "CREATE SEQUENCE",
	targetIndex:                "CREATE INDEX",
	targetAlterTable:           "an ALTER TABLE that adds no constraint",
	targetAlterTableConstraint: "an ALTER TABLE that adds no foreign key",
	targetAlterTableForeignKey: "ALTER TABLE",
	targetPolicy:               "CREATE POLICY",
	targetTrigger:              "CREATE TRIGGER",
	targetRoutine:              "CREATE FUNCTION or CREATE PROCEDURE",
	targetColumn:               "a column",
	targetConstraint:           "a table constraint",
	targetForeignKey:           "a foreign key",
	targetUnnamedConstraint:    "a table constraint without a name",
	targetUnnamedForeignKey:    "a foreign key without a name",
	targetAttribute:            "a composite type attribute",
	targetEnumValue:            "an enum value",
}

// directiveTargets lists the kinds each directive applies to. execute and
// execute-first apply to any statement and are not listed.
var directiveTargets = map[string][]targetKind{
	"renamed-from": {
		targetTable, targetView, targetMatView, targetEnum, targetEnumValue, targetDomain,
		targetComposite, targetAttribute, targetSequence, targetColumn, targetConstraint,
		targetForeignKey, targetIndex, targetAlterTableConstraint, targetAlterTableForeignKey,
		targetPolicy, targetTrigger,
	},
	"replaces":               {targetIndex},
	"concurrently":           {targetIndex},
	"retype-using":           {targetColumn},
	"not-null-via-check":     {targetColumn},
	"not-null-via-not-valid": {targetColumn},
	"backfill":               {targetColumn},
	"bulk-alter":             {targetTable},
	"refuse-hazard":          {targetTable},
	"ignore": {
		targetTable, targetView, targetMatView, targetEnum, targetDomain, targetComposite,
		targetSequence, targetRoutine,
	},
	"lint-ignore": {
		targetTable, targetView, targetMatView, targetColumn, targetForeignKey,
		targetUnnamedForeignKey, targetIndex, targetAlterTableForeignKey,
	},
	"meta": {targetTable, targetView, targetMatView, targetColumn},
}

// isExecuteDirective reports whether name marks a statement as one
// pistachio runs instead of managing.
func isExecuteDirective(name string) bool {
	return name == "execute" || name == "execute-first"
}

// stmtTargetKind returns the kind of a statement.
func stmtTargetKind(node *pg_query.Node) targetKind {
	switch {
	case node.GetCreateStmt() != nil:
		return targetTable
	case node.GetViewStmt() != nil:
		return targetView
	case node.GetCreateTableAsStmt() != nil:
		if node.GetCreateTableAsStmt().Objtype == pg_query.ObjectType_OBJECT_MATVIEW {
			return targetMatView
		}
	case node.GetCreateEnumStmt() != nil:
		return targetEnum
	case node.GetCreateDomainStmt() != nil:
		return targetDomain
	case node.GetCompositeTypeStmt() != nil:
		return targetComposite
	case node.GetCreateSeqStmt() != nil:
		return targetSequence
	case node.GetIndexStmt() != nil:
		return targetIndex
	case node.GetAlterTableStmt() != nil:
		return alterTableTargetKind(node.GetAlterTableStmt())
	case node.GetCreatePolicyStmt() != nil:
		return targetPolicy
	case node.GetCreateTrigStmt() != nil:
		return targetTrigger
	case node.GetCreateFunctionStmt() != nil:
		return targetRoutine
	}
	return targetOtherStmt
}

// alterTableTargetKind tells an ALTER TABLE that adds a foreign key from one
// that adds only other constraints, and from one that adds none.
func alterTableTargetKind(as *pg_query.AlterTableStmt) targetKind {
	kind := targetAlterTable
	for _, cmd := range as.Cmds {
		c := cmd.GetAlterTableCmd()
		if c == nil || c.Subtype != pg_query.AlterTableType_AT_AddConstraint {
			continue
		}
		if con := c.Def.GetConstraint(); con != nil && con.Contype == pg_query.ConstrType_CONSTR_FOREIGN {
			return targetAlterTableForeignKey
		}
		kind = targetAlterTableConstraint
	}
	return kind
}

// tableElementKind returns the kind of a constraint written as an element of
// CREATE TABLE.
func tableElementKind(con *pg_query.Constraint) targetKind {
	fk := con.Contype == pg_query.ConstrType_CONSTR_FOREIGN
	switch {
	case con.Conname != "" && fk:
		return targetForeignKey
	case con.Conname != "":
		return targetConstraint
	case fk:
		return targetUnnamedForeignKey
	default:
		return targetUnnamedConstraint
	}
}

// collectTargets returns every element a directive can be written for, by the
// offset of its first token: each statement, the columns and constraints of
// CREATE TABLE, the attributes of a composite type and the values of an enum.
// stmtStarts holds the offsets that are statements.
func collectTargets(sql string, stmts []*pg_query.RawStmt, tokens []*pg_query.ScanToken) (map[int]targetKind, map[int]bool) {
	targets := map[int]targetKind{}
	stmtStarts := map[int]bool{}
	add := func(offset int32, kind targetKind) {
		if offset >= 0 {
			targets[int(offset)] = kind
		}
	}

	for _, raw := range stmts {
		start := stmtStart(sql, raw)
		add(start, stmtTargetKind(raw.Stmt))
		stmtStarts[int(start)] = true

		switch {
		case raw.Stmt.GetCreateStmt() != nil:
			for _, elt := range raw.Stmt.GetCreateStmt().TableElts {
				if cd := elt.GetColumnDef(); cd != nil {
					add(cd.Location, targetColumn)
				} else if con := elt.GetConstraint(); con != nil {
					add(con.Location, tableElementKind(con))
				}
			}
		case raw.Stmt.GetCompositeTypeStmt() != nil:
			for _, elt := range raw.Stmt.GetCompositeTypeStmt().Coldeflist {
				if cd := elt.GetColumnDef(); cd != nil {
					add(cd.Location, targetAttribute)
				}
			}
		case raw.Stmt.GetCreateEnumStmt() != nil:
			end := int32(len(stmtRegion(sql, raw))) + raw.StmtLocation
			i := sort.Search(len(tokens), func(i int) bool { return tokens[i].Start >= start })
			inValues := false
			for ; i < len(tokens) && tokens[i].Start < end; i++ {
				switch tokens[i].Token {
				case pg_query.Token_ASCII_40: // "("
					inValues = true
				case pg_query.Token_SCONST, pg_query.Token_USCONST:
					if inValues {
						add(tokens[i].Start, targetEnumValue)
					}
				}
			}
		}
	}

	return targets, stmtStarts
}

// isCommentToken reports whether tok is a comment of either form.
func isCommentToken(tok *pg_query.ScanToken) bool {
	return tok.Token == pg_query.Token_SQL_COMMENT || tok.Token == pg_query.Token_C_COMMENT
}

// resolveDirectives finds the element each directive applies to and refuses
// a directive written where it applies to nothing. A prefix directive applies
// to the element that follows it, and a postfix directive to the element that
// starts on its line. It returns the postfix directives by the offset of
// their element, for the extract functions to read alongside the prefix ones.
// The caller has checked the prefix directives with validateDirectives and
// validateDirectivePlacement. allowedMeta lists the keys -- pista:meta may use,
// and allows every key when it is empty.
func resolveDirectives(sql string, stmts []*pg_query.RawStmt, allowedMeta []MetaKey) (map[int][]postfixComment, error) {
	if !strings.Contains(sql, "pista:") {
		return nil, nil
	}

	// The caller has parsed sql already, so the lexer accepts it.
	scan, err := pg_query.Scan(sql)
	if err != nil {
		return nil, fmt.Errorf("failed to scan SQL: %w", err)
	}
	tokens := scan.Tokens
	targets, stmtStarts := collectTargets(sql, stmts, tokens)

	postfix := map[int][]postfixComment{}
	type stmtDirective struct {
		name, form string
		offset     int
	}
	byStmt := map[int][]stmtDirective{}

	for i, tok := range tokens {
		if tok.Token != pg_query.Token_SQL_COMMENT {
			continue
		}
		start := int(tok.Start)
		text := sql[start:tok.End]

		var target int
		var form string
		switch {
		case postfixCommentPattern.MatchString(text):
			form = "--< pista:"
			prefix := postfixAsPrefix(text)
			if err := validateDirectives(prefix); err != nil {
				if le, ok := errors.AsType[*locatedError](err); ok {
					return nil, &locatedError{msg: strings.Replace(le.msg, "-- pista:", form, 1), offset: start + le.offset}
				}
				return nil, err
			}

			lineStart := strings.LastIndexByte(sql[:start], '\n') + 1
			found := 0
			for k := i - 1; k >= 0 && int(tokens[k].Start) >= lineStart; k-- {
				if _, ok := targets[int(tokens[k].Start)]; ok {
					target = int(tokens[k].Start)
					found++
				}
			}
			name := directiveNamePattern.FindStringSubmatch(text)[1]
			switch found {
			case 0:
				return nil, &locatedError{msg: fmt.Sprintf("%s%s: nothing starts on this line for it to apply to", form, name), offset: start}
			case 1:
				postfix[target] = append(postfix[target], postfixComment{offset: start, text: prefix})
			default:
				return nil, &locatedError{msg: fmt.Sprintf("%s%s: more than one element starts on this line", form, name), offset: start}
			}

		case directiveCommentPattern.MatchString(text):
			form = "-- pista:"
			j := i + 1
			skipComments := func() {
				for j < len(tokens) && isCommentToken(tokens[j]) {
					j++
				}
			}
			skipComments()
			// A leading comma ends the element before, so the element
			// after it is the one the directive is written for.
			if j < len(tokens) && tokens[j].Token == pg_query.Token_ASCII_44 {
				if _, ok := targets[int(tokens[j].Start)]; !ok {
					j++
					skipComments()
				}
			}
			ok := false
			if j < len(tokens) {
				target = int(tokens[j].Start)
				_, ok = targets[target]
			}
			if !ok {
				name := directiveNamePattern.FindStringSubmatch(text)[1]
				return nil, &locatedError{msg: fmt.Sprintf("%s%s: not followed by anything it can apply to", form, name), offset: start}
			}

		default:
			continue
		}

		name := directiveNamePattern.FindStringSubmatch(text)[1]
		kind := targets[target]
		applies := slices.Contains(directiveTargets[name], kind)
		if isExecuteDirective(name) {
			applies = stmtStarts[target]
		}
		if !applies {
			return nil, &locatedError{msg: fmt.Sprintf("%s%s does not apply to %s", form, name, targetNames[kind]), offset: start}
		}
		if name == "meta" {
			comment := text
			if form == "--< pista:" {
				comment = postfixAsPrefix(text)
			}
			if err := checkMetaKeys(comment, form, start, kind, allowedMeta); err != nil {
				return nil, err
			}
		}
		if stmtStarts[target] {
			byStmt[target] = append(byStmt[target], stmtDirective{name: name, form: form, offset: start})
		}
	}

	// A statement pistachio runs is not managed, so the directives that
	// shape a managed object do not apply to it.
	for _, dirs := range byStmt {
		execute := ""
		for _, d := range dirs {
			if isExecuteDirective(d.name) {
				execute = d.name
			}
		}
		if execute == "" {
			continue
		}
		for _, d := range dirs {
			if !isExecuteDirective(d.name) {
				return nil, &locatedError{msg: fmt.Sprintf("%s%s does not apply to a statement marked -- pista:%s", d.form, d.name, execute), offset: d.offset}
			}
		}
	}

	return postfix, nil
}

// stmtDirectiveText returns the text the directives of a statement are read
// from: the comments before it, and its postfix directives in the prefix
// form, each on a line of its own.
func stmtDirectiveText(sql string, stmt *pg_query.RawStmt, postfix map[int][]postfixComment) string {
	leading := leadingDirectiveText(stmtRegion(sql, stmt))
	comments := postfix[int(stmtStart(sql, stmt))]
	if len(comments) == 0 {
		return leading
	}
	var b strings.Builder
	b.WriteString(leading)
	for _, c := range comments {
		b.WriteString("\n" + c.text)
	}
	return b.String()
}

// elementOffset returns the offset in the parsed input of the element that a
// line of a CREATE TABLE, composite type or enum body starts, or -1 when the
// line starts none. lineStart is the offset of line in the parsed input. The
// opening parenthesis and a leading comma belong to no element, and neither
// does a block comment before it.
func elementOffset(line string, lineStart int) int {
	trimmed := strings.TrimLeft(line, " \t(,")
	trimmed = trimmed[findLeadingCommentEnd(trimmed):]
	if strings.TrimSpace(trimmed) == "" || strings.HasPrefix(trimmed, "--") {
		return -1
	}
	return lineStart + len(line) - len(trimmed)
}
