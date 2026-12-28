package pistachio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/winebarrel/pistachio/catalog"
	"github.com/winebarrel/pistachio/parser"
)

type PlanOptions struct {
	DropPolicy
	MetaOptions
	Files                    []string `arg:"" help:"Path to the desired schema SQL file(s)."`
	PreSQL                   string   `xor:"pre-sql" env:"PISTA_PRE_SQL" help:"SQL to prepend to the plan output."`
	PreSQLFile               string   `type:"path" xor:"pre-sql" env:"PISTA_PRE_SQL_FILE" help:"Path to a SQL file to prepend to the plan output."`
	ConcurrentlyPreSQL       string   `xor:"concurrently-pre-sql" env:"PISTA_CONCURRENTLY_PRE_SQL" help:"SQL to run before CONCURRENTLY index DDL (e.g. SET lock_timeout). Emitted only when the diff contains CONCURRENTLY index DDL."`
	ConcurrentlyPreSQLFile   string   `type:"path" xor:"concurrently-pre-sql" env:"PISTA_CONCURRENTLY_PRE_SQL_FILE" help:"Path to a SQL file to run before CONCURRENTLY index DDL."`
	DisableIndexConcurrently bool     `xor:"index-concurrently" env:"PISTA_DISABLE_INDEX_CONCURRENTLY" help:"Ignore CONCURRENTLY opt-ins (directive and inline) and emit plain CREATE/DROP INDEX."`
	ForceIndexConcurrently   bool     `xor:"index-concurrently" env:"PISTA_FORCE_INDEX_CONCURRENTLY" help:"Force CONCURRENTLY on every CREATE/DROP INDEX, including pure drops."`
	CreateIndexBeforeDrop    bool     `env:"PISTA_CREATE_INDEX_BEFORE_DROP" help:"Create new indexes before dropping the indexes the desired schema no longer declares, on each table and materialized view. An index whose definition changes under the same name is still dropped first."`
	DropInvalidIndex         bool     `env:"PISTA_DROP_INVALID_INDEX" help:"Drop the indexes that are invalid, as a failed CREATE INDEX CONCURRENTLY leaves them, without --allow-drop index. One the desired schema declares is then created again. The index of a partitioned table and an index attached to it are left alone."`
	BulkAlter                bool     `env:"PISTA_BULK_ALTER" help:"Combine consecutive ALTER TABLE actions on the same table into a single statement. FK changes, RENAME, VALIDATE CONSTRAINT, RLS toggles, and skipped DROPs stay separate."`
	NotNullViaCheck          bool     `xor:"not-null-route" env:"PISTA_NOT_NULL_VIA_CHECK" help:"Add NOT NULL to existing columns through a temporary CHECK constraint, so the table scan does not block reads and writes. The same as -- pista:not-null-via-check on every column."`
	NotNullViaNotValid       bool     `xor:"not-null-route" env:"PISTA_NOT_NULL_VIA_NOT_VALID" help:"Add NOT NULL to existing columns through a NOT NULL constraint added NOT VALID and then validated, so the table scan does not block reads and writes. Requires PostgreSQL 18. The same as -- pista:not-null-via-not-valid on every column."`
	AssumeValidated          bool     `env:"PISTA_ASSUME_VALIDATED" help:"Treat every table constraint, domain constraint, and foreign key as validated: ignore NOT VALID and never emit VALIDATE CONSTRAINT."`
	EvaluateLiterals         bool     `env:"PISTA_EVALUATE_LITERALS" help:"Compare a string literal with a cast by value, not by text, in a DEFAULT, a generated column and a CHECK constraint. The literals whose text differs are sent to the server in one query."`
	NoReadOnly               bool     `env:"PISTA_NO_READ_ONLY" help:"Open the database connection read-write. By default plan uses a read-only connection."`
	Explain                  bool     `env:"PISTA_EXPLAIN" help:"Comment each statement that scans or rewrites a table with what it does, what its lock blocks, and the table's row and byte estimate from pg_class."`
	RefuseHazard             []string `enum:"rewrite,scan,blocks-reads,blocks-writes" env:"PISTA_REFUSE_HAZARD" placeholder:"KIND" help:"Refuse the plan if it contains a statement of one of these kinds: rewrite, scan, blocks-reads, blocks-writes. The kinds are those of --explain. The plan is still printed, with each refused statement marked, and the exit code is 3. With --out, no plan file is written."`
	PlanRules                []string `type:"path" env:"PISTA_PLAN_RULES" placeholder:"PATH" help:"Refuse the plan if a rule in these files is false for one of its statements: a rule file, or a directory of .yml and .yaml rule files (can be repeated). The plan is still printed, with each refused statement marked, and the exit code is 3. With --out, no plan file is written."`
	Out                      string   `type:"path" env:"PISTA_OUT" placeholder:"FILE" help:"Also write the plan to this file, for pista apply-from to execute later. The plan is fixed when it is written: apply-from runs these statements, and only checks that the schema has not changed under them."`
}

// ObjectCount holds the number of objects inspected by type.
type ObjectCount struct {
	Schemas        []string `json:"schemas"`
	Tables         int      `json:"tables"`
	Views          int      `json:"views"`
	Enums          int      `json:"enums"`
	Domains        int      `json:"domains"`
	CompositeTypes int      `json:"composite_types"`
	Sequences      int      `json:"sequences"`
	// Routines is nil unless --manage-routine is set. A nil value leaves the
	// slot out of Summary entirely, so the line reads exactly as it did
	// before routines were managed.
	Routines *int `json:"routines"`
}

func (c ObjectCount) SchemaLabel() string {
	if len(c.Schemas) == 1 {
		return "schema " + c.Schemas[0]
	}
	return "schemas " + strings.Join(c.Schemas, ", ")
}

func (c ObjectCount) Summary() string {
	parts := []string{
		pluralize(c.Tables, "table"),
		pluralize(c.Views, "view"),
		pluralize(c.Enums, "enum"),
		pluralize(c.Domains, "domain"),
		pluralize(c.CompositeTypes, "composite type"),
		pluralize(c.Sequences, "sequence"),
	}
	if c.Routines != nil {
		parts = append(parts, pluralize(*c.Routines, "routine"))
	}
	return strings.Join(parts, ", ")
}

func pluralize(n int, singular string) string {
	return plural(n, singular, singular+"s")
}

// PlanResult holds the result of a Plan operation.
type PlanResult struct {
	SQL             string
	DisallowedDrops string
	Ignored         string
	Count           ObjectCount
	// HasChanges is true when the plan contains executable statements
	// (DDL or execute directives). Suppressed drops do not count.
	HasChanges bool
	// InvalidIndexes warns about each managed index that is invalid, one
	// comment per line.
	InvalidIndexes string
	// Refused is set when --refuse-hazard, -- pista:refuse-hazard or
	// --plan-rules refused the plan. The plan is
	// complete otherwise, so the caller prints it before reporting this.
	Refused *PlanRefusedError
}

func (client *Client) Plan(ctx context.Context, options *PlanOptions) (*PlanResult, error) {
	if err := client.validateSchemas(); err != nil {
		return nil, err
	}
	desired, err := client.loadDesiredInput(
		options.Files, options.AllowMetaKey,
		options.PreSQL, options.PreSQLFile,
		options.ConcurrentlyPreSQL, options.ConcurrentlyPreSQLFile,
	)
	if err != nil {
		return nil, err
	}
	rules, err := loadPlanRules(options.PlanRules)
	if err != nil {
		return nil, err
	}

	conn, err := client.connect(ctx, !options.NoReadOnly)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx) //nolint:errcheck

	serverVersion, err := serverMajorVersion(ctx, conn)
	if err != nil {
		return nil, err
	}

	result, err := client.diffAll(ctx, conn, &diffAllOptions{
		FilterOptions:            client.FilterOptions,
		DropPolicy:               options.DropPolicy,
		Desired:                  desired,
		DisableIndexConcurrently: options.DisableIndexConcurrently,
		ForceIndexConcurrently:   options.ForceIndexConcurrently,
		CreateIndexBeforeDrop:    options.CreateIndexBeforeDrop,
		DropInvalidIndex:         options.DropInvalidIndex,
		BulkAlter:                options.BulkAlter,
		NotNullViaCheck:          options.NotNullViaCheck,
		NotNullViaNotValid:       options.NotNullViaNotValid,
		ServerVersion:            serverVersion,
		AssumeValidated:          options.AssumeValidated,
		EvaluateLiterals:         options.EvaluateLiterals,
		StateHash:                options.Out != "",
	})
	if err != nil {
		return nil, err
	}

	// The statements as the diff wrote them. --explain rewrites result.Stmts
	// with a comment above each statement it has something to say about,
	// which belongs in the output a person reads rather than in the file
	// apply-from executes.
	planStmts := result.Stmts

	// The type names --explain resolves were printed under the connection's
	// search_path, so this runs before the SET below changes it. A plan with
	// no statements is left alone, so the common no-drift run pays for no
	// catalog read.
	var refused []int
	var by refusedBy
	if (options.Explain || len(options.RefuseHazard) > 0 || len(result.RefuseDirectives) > 0 || rules != nil) && len(result.Stmts) > 0 {
		cat, err := catalog.NewCatalog(conn, client.Schemas)
		if err != nil {
			return nil, fmt.Errorf("failed to create catalog: %w", err)
		}
		result.Stmts, refused, by, err = client.explainStmts(
			ctx, cat, result, options.Explain, options.RefuseHazard, rules,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to explain plan: %w", err)
		}
	}

	// A check SQL is evaluated under the same search_path apply gives it, so an
	// unqualified name in it resolves to the same object in both commands.
	// Without it a check reading a table in a non-public target schema failed
	// here and was reported as undetermined, while apply answered it. The
	// catalog has already been read, so this cannot change what the diff
	// compared, and only a run that has a check to evaluate pays for the
	// statement.
	if hasCheckSQL(result.ExecuteStmts) {
		if _, err := conn.Exec(ctx, client.searchPathSQL()); err != nil {
			return nil, fmt.Errorf("failed to set search_path: %w", err)
		}
	}

	// execute-first statements run before the schema changes, plain execute
	// statements after them. Order within each group follows the source file.
	// A statement whose check SQL is false is left out, so the plan shows what
	// apply would run rather than everything the file holds.
	//
	// A check that cannot be evaluated is undetermined, not fatal. plan runs
	// before the managed DDL and on a read-only connection, so a check may
	// reference a table this run creates, or write. Both answer fine at apply
	// time. Such a statement is kept in the plan, as it was before checks were
	// evaluated at all, with the reason recorded; failing here would take the
	// unrelated DDL down with it.
	//
	// --out is the exception: a plan file says what apply-from will run, and
	// there is no apply left to decide. Writing the guess as a promise is
	// worse than failing here with the reason.
	var decided []*parser.ExecuteStmt
	appendExecuteStmts := func(stmts []string, first bool) ([]string, error) {
		for _, es := range result.ExecuteStmts {
			if es.First != first {
				continue
			}
			shouldExecute := true
			note := ""
			if es.CheckSQL != "" {
				var err error
				if shouldExecute, err = evalCheck(conn.QueryRow(ctx, es.CheckSQL)); err != nil {
					// The type a check returns does not depend on the state
					// of the database, so apply would fail the same way.
					if _, ok := errors.AsType[*checkNotBooleanError](err); ok {
						return nil, fmt.Errorf("failed to evaluate check SQL: %s: %w", es.CheckSQL, err)
					}
					if options.Out != "" {
						return nil, fmt.Errorf(
							"failed to evaluate check SQL for --out: %s: %w (plan connects read-only; --no-read-only answers a check that writes)",
							es.CheckSQL, err,
						)
					}
					shouldExecute = true
					note = "check SQL could not be evaluated at plan time: " + err.Error() + "; apply will decide"
				}
			}
			if shouldExecute {
				stmts = append(stmts, parser.FormatExecuteStmtWithNote(es, note))
				// The plan file holds the decision, not the condition: the
				// statement is one apply-from runs.
				decided = append(decided, &parser.ExecuteStmt{SQL: es.SQL, First: es.First})
			}
		}
		return stmts, nil
	}

	var stmts []string
	stmts, err = appendExecuteStmts(stmts, true)
	if err != nil {
		return nil, err
	}
	stmts = append(stmts, result.Stmts...)
	stmts, err = appendExecuteStmts(stmts, false)
	if err != nil {
		return nil, err
	}

	hasChanges := len(stmts) > 0

	// Prefix order matches apply: PreSQL -> concurrently-pre-SQL -> DDL.
	// Skipped entirely when there is nothing to execute, so an empty plan
	// stays empty instead of leaking a bare SET / pre-SQL line.
	if hasChanges {
		var prefix []string
		if result.PreSQL != "" {
			prefix = append(prefix, result.PreSQL)
		}
		if result.ConcurrentlyPreSQL != "" && result.HasConcurrentlyIndex {
			prefix = append(prefix, result.ConcurrentlyPreSQL)
		}
		stmts = append(prefix, stmts...)
	}

	// A refused plan is still printed, so the marked statements can be read,
	// but is not written for apply-from to run.
	if options.Out != "" && len(refused) == 0 {
		scope := client.ScopeOptions
		// The effective value, so that apply-from opens its connection the
		// way this run did even where the default applied.
		searchPath := scope.searchPath()
		scope.SearchPath = &searchPath

		if err := writePlanFile(options.Out, &planFile{
			Version:               planFileVersion,
			ServerVersion:         serverVersion,
			Scope:                 scope,
			StateHash:             result.StateHash,
			Count:                 result.Count,
			PreSQL:                result.PreSQL,
			ConcurrentlyPreSQL:    result.ConcurrentlyPreSQL,
			HasConcurrentlyIndex:  result.HasConcurrentlyIndex,
			HasNotNullViaCheck:    result.HasNotNullViaCheck,
			HasNotNullViaNotValid: result.HasNotNullViaNotValid,
			Stmts:                 planStmts,
			ExecuteStmts:          decided,
			DisallowedDrops:       result.DisallowedDrops,
			IgnoredObjects:        result.IgnoredObjects,
		}); err != nil {
			return nil, err
		}
	}

	return &PlanResult{
		Refused:         newPlanRefusedError(len(refused), options.RefuseHazard, by, ""),
		SQL:             strings.Join(stmts, "\n"),
		DisallowedDrops: strings.Join(result.DisallowedDrops, "\n"),
		Ignored:         strings.Join(result.Ignored, "\n"),
		InvalidIndexes:  strings.Join(result.InvalidIndexes, "\n"),
		Count:           result.Count,
		HasChanges:      hasChanges,
	}, nil
}

// hasCheckSQL reports whether any execute statement carries a condition to
// evaluate, so plan sets the search_path only when one is going to run.
func hasCheckSQL(stmts []*parser.ExecuteStmt) bool {
	return slices.ContainsFunc(stmts, func(es *parser.ExecuteStmt) bool { return es.CheckSQL != "" })
}
