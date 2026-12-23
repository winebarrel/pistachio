package pistachio

import (
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/winebarrel/pistachio/parser"
)

// DefaultSearchPath is the search_path every connection is opened with unless
// --search-path says otherwise. The catalog reads the schema through
// pg_get_viewdef, pg_get_constraintdef, pg_get_expr and format_type, each of
// which drops the schema from an object the session can reach unqualified, so
// this value decides what dump writes and what the diff compares. Left to a
// server-side "ALTER ROLE ... SET search_path", one database would read
// differently depending on who connected.
//
// PostgreSQL's own default, `"$user", public`, would leave the same gap: a
// schema named after the connecting role sits on the path, so a dump taken as
// that role writes its objects without a schema and another role cannot reload
// it. The role that runs migrations is often not the role the application
// connects as, so this drops the "$user" entry and keeps public alone. Pre-SQL
// runs under this setting.
//
// kong defaults the Options field to this, and connect falls back to it, so a
// library caller that builds Options directly connects the same way the CLI
// does.
const DefaultSearchPath = "public"

// ConnOptions is how a command reaches the database. It decides nothing about
// what is read once connected, so a command that takes its scope from
// somewhere else than the command line (apply-from, which reads it from the
// plan file) embeds this alone.
type ConnOptions struct {
	ConnString string `short:"c" env:"PISTA_CONN_STR" default:"postgres://postgres@localhost/postgres" help:"PostgreSQL connection string. See https://www.postgresql.org/docs/current/libpq-connect.html#LIBPQ-CONNSTRING"`
	DBName     string `name:"dbname" short:"d" env:"PISTA_DBNAME" help:"PostgreSQL database name. Overrides the dbname in --conn-string."`
	Password   string `env:"PISTA_PASSWORD" help:"PostgreSQL password."`
}

// ScopeOptions decides the shape of the current-side schema a run reads: which
// schemas the catalog is read from, how its output is qualified, and which of
// the objects it returns are managed. Two runs that agree on every field here
// read the same model out of an unchanged database, which is what the plan
// file's state hash compares, so a plan file records this struct whole and
// apply-from restores it rather than taking it from the command line.
//
// A new option that changes what the diff reads belongs here. One that only
// shapes the statements the diff writes (--bulk-alter, the pre-SQL, the drop
// policy) does not: the plan file holds those statements already.
//
// No connection field belongs here either. The struct is written to the plan
// file as it stands, and a password cannot be written to a file it never
// reaches.
type ScopeOptions struct {
	Schemas   []string          `short:"n" env:"PISTA_SCHEMAS" default:"public" json:"schemas" help:"Schemas to inspect and modify."`
	SchemaMap map[string]string `short:"m" json:"schema_map" help:"Schema name mapping (e.g. -m old=new)."`
	// SearchPath is a pointer so that an empty value is a path of its own,
	// under which the catalog qualifies everything, rather than a request for
	// the default. nil means the default.
	SearchPath *string `env:"PISTA_SEARCH_PATH" default:"public" json:"search_path" help:"search_path for the database connection. The catalog reports an object reachable through it without its schema, so this decides how dump writes that object. Pass an empty value to qualify everything."`
	// Engine is here because dsql changes what the current side reads: the
	// catalog's values are brought to the form the desired side uses.
	Engine Engine `enum:"postgres,dsql" default:"postgres" env:"PISTA_ENGINE" json:"engine" help:"Server the schema is applied to: postgres, or dsql for Amazon Aurora DSQL."`
	FilterOptions
}

// MetaOptions restricts the keys of -- pista:meta. Every command that reads
// schema files embeds it. It is not in ScopeOptions, since the keys change
// neither what is read from the database nor the statements.
type MetaOptions struct {
	AllowMetaKey []parser.MetaKey `env:"PISTA_ALLOW_META_KEY" placeholder:"[KIND:]KEY" help:"Allow only these keys in -- pista:meta. KIND is table, column or view and limits the key to that kind of object. Any other key is an error. Without this option every key is allowed (can be repeated)."`
}

type Options struct {
	ConnOptions
	ScopeOptions
}

type FilterOptions struct {
	Include []string `short:"I" env:"PISTA_INCLUDE" json:"include" help:"Include only tables/views/enums/domains/composite types/sequences/routines matching the pattern (wildcard: *, ?; /re/ for a regular expression)."`
	Exclude []string `short:"E" env:"PISTA_EXCLUDE" json:"exclude" help:"Exclude tables/views/enums/domains/composite types/sequences/routines matching the pattern (wildcard: *, ?; /re/ for a regular expression)."`
	Enable  []string `enum:"table,view,enum,domain,composite_type,sequence,routine" env:"PISTA_ENABLE" json:"enable" help:"Enable only specified object types (can be repeated)."`
	Disable []string `enum:"table,view,enum,domain,composite_type,sequence,routine" env:"PISTA_DISABLE" json:"disable" help:"Disable specified object types (can be repeated)."`
	// ManageRoutine opts into functions and procedures. They are unmanaged by
	// default: a schema that has been maintained with -- pista:execute holds
	// routines the desired schema does not declare, and reading pg_proc
	// unasked would report every one of them as a drop.
	ManageRoutine bool `env:"PISTA_MANAGE_ROUTINE" json:"manage_routine" help:"Manage functions and procedures. Off by default; --allow-drop routine still gates dropping them."`
	// ManageStorageParam opts into the storage parameters of a table and a
	// materialized view, the WITH clause. They are unmanaged by default: the
	// autovacuum settings a relation is tuned with are usually set on the
	// database, not written in the schema file, and reading them unasked would
	// RESET every parameter the desired schema does not name. A plain view's
	// two parameters are managed either way; they decide what the view means
	// rather than how it is stored.
	ManageStorageParam bool `env:"PISTA_MANAGE_STORAGE_PARAM" json:"manage_storage_param" help:"Manage the storage parameters of a table and a materialized view, the WITH (...) clause. Off by default; without it the clause is ignored on both sides and dump does not write it. A plain view's security_barrier and security_invoker are managed either way."`
	// SkipPartitionChild leaves the partitions of a partitioned table
	// unmanaged. Where another tool creates them, their names follow no
	// pattern --exclude can state, and a schema file that declares the parent
	// alone would plan a DROP for each one.
	SkipPartitionChild bool `xor:"partition-child" env:"PISTA_SKIP_PARTITION_CHILD" json:"skip_partition_child" help:"Manage a partitioned table without its partitions. For a schema whose partitions another tool creates. An INHERITS child is unaffected."`
}

// IsTypeEnabled returns true if the given object type should be included.
// Enable takes precedence: if set, only listed types are enabled.
// Disable excludes listed types (ignored when Enable is set).
// If neither is set, all types are enabled.
func (f *FilterOptions) IsTypeEnabled(typeName string) bool {
	if len(f.Enable) > 0 {
		return slices.Contains(f.Enable, typeName)
	}
	return !slices.Contains(f.Disable, typeName)
}

// regexpPattern returns the expression inside a /.../ pattern. An unquoted
// identifier cannot hold a slash, so the delimiters do not collide with real
// names.
func regexpPattern(pattern string) (string, bool) {
	if len(pattern) >= 2 && strings.HasPrefix(pattern, "/") && strings.HasSuffix(pattern, "/") {
		return pattern[1 : len(pattern)-1], true
	}
	return "", false
}

// matchPattern reports whether name matches one --include / --exclude pattern.
// A pattern wrapped in slashes is a regular expression, which matches anywhere
// in the name unless it is anchored. Anything else is a wildcard and has to
// match the whole name.
func matchPattern(pattern, name string) (bool, error) {
	if expr, ok := regexpPattern(pattern); ok {
		re, err := regexp.Compile(expr)
		if err != nil {
			return false, err
		}
		return re.MatchString(name), nil
	}
	return path.Match(pattern, name)
}

func (f *FilterOptions) MatchName(name string) bool {
	match := func(pattern string) bool {
		ok, _ := matchPattern(pattern, name)
		return ok
	}
	if len(f.Include) > 0 && !slices.ContainsFunc(f.Include, match) {
		return false
	}
	return !slices.ContainsFunc(f.Exclude, match)
}

func (f *FilterOptions) AfterApply() error {
	for i, pattern := range f.Include {
		f.Include[i] = strings.TrimSpace(pattern)
	}
	for i, pattern := range f.Exclude {
		f.Exclude[i] = strings.TrimSpace(pattern)
	}
	return f.ValidatePatterns()
}

func (f *FilterOptions) ValidatePatterns() error {
	for _, pattern := range f.Include {
		if _, err := matchPattern(pattern, ""); err != nil {
			return fmt.Errorf("invalid --include pattern %q: %w", pattern, err)
		}
	}
	for _, pattern := range f.Exclude {
		if _, err := matchPattern(pattern, ""); err != nil {
			return fmt.Errorf("invalid --exclude pattern %q: %w", pattern, err)
		}
	}
	return nil
}

// AfterApply trims each schema name, since -n 'public, billing' reaches kong
// as ["public", " billing"] and -m 'old=new; other=third' with " other" as
// the second source, then validates the schema map. Two sources that differ
// only in whitespace are an error rather than one entry with either
// destination.
func (o *ScopeOptions) AfterApply() error {
	for i, s := range o.Schemas {
		o.Schemas[i] = strings.TrimSpace(s)
	}
	if len(o.SchemaMap) > 0 {
		trimmed := make(map[string]string, len(o.SchemaMap))
		raw := make(map[string]string, len(o.SchemaMap))
		for _, from := range slices.Sorted(maps.Keys(o.SchemaMap)) {
			key := strings.TrimSpace(from)
			if prev, ok := raw[key]; ok {
				return fmt.Errorf("duplicate schema-map source %q: both %q and %q name it", key, prev, from)
			}
			raw[key] = from
			trimmed[key] = strings.TrimSpace(o.SchemaMap[from])
		}
		o.SchemaMap = trimmed
	}
	return o.ValidateSchemaMap()
}

// ValidateSchemaMap rejects an empty source or destination, which model.Ident
// would drop and leave the object unqualified, and two sources mapping to one
// destination, which would leave ReverseRemapSchema no way to pick between
// them. The sources are walked in name order so the pair the message names is
// the same on every run; a Go map iterates in a random one, and three sources
// on one destination then produced a different message each time the same
// command was run.
func (o *ScopeOptions) ValidateSchemaMap() error {
	seen := make(map[string]string, len(o.SchemaMap))
	for _, from := range slices.Sorted(maps.Keys(o.SchemaMap)) {
		to := o.SchemaMap[from]
		if from == "" {
			return fmt.Errorf("schema-map source for %q is empty", to)
		}
		if to == "" {
			return fmt.Errorf("schema-map destination for %q is empty", from)
		}
		if prev, ok := seen[to]; ok {
			return fmt.Errorf("duplicate schema-map destination %q: both %q and %q map to it", to, prev, from)
		}
		seen[to] = from
	}
	return nil
}

// searchPath returns the search_path the connection is opened with: the value
// given, which may be empty, or the default when none was.
func (o *ScopeOptions) searchPath() string {
	if o.SearchPath != nil {
		return *o.SearchPath
	}
	return DefaultSearchPath
}

func (o *ScopeOptions) RemapSchema(schema string) string {
	if mapped, ok := o.SchemaMap[schema]; ok {
		return mapped
	}
	return schema
}

func (o *ScopeOptions) ReverseRemapSchema(schema string) string {
	for k, v := range o.SchemaMap {
		if v == schema {
			return k
		}
	}
	return schema
}
