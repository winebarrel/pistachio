package catalog

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio/test/testutil"
)

// PostgreSQL has both functions, so pg_identify_object supplies the expected
// names. The names here need quoting, which a wrong format would miss.
func TestIdentifyDependent(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx)

	testutil.SetupDB(t, ctx, conn, `
		CREATE FUNCTION public."F f"(a integer, b integer) RETURNS integer LANGUAGE sql IMMUTABLE AS $$SELECT a + b$$;
		CREATE FUNCTION public."Trg"() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$;
		CREATE TYPE public."E e" AS ENUM ('a');
		CREATE DOMAIN public."D d" AS integer CONSTRAINT "D check" CHECK (public."F f"(VALUE, 1) > 0);
		CREATE DOMAIN public."D e" AS integer DEFAULT public."F f"(1, 2);
		CREATE TABLE public."T t" (
			id integer CONSTRAINT "T pkey" PRIMARY KEY,
			"A a" integer DEFAULT public."F f"(1, 2),
			g integer GENERATED ALWAYS AS (public."F f"(id, 1)) STORED,
			e public."E e",
			CONSTRAINT "T check" CHECK (public."F f"("A a", 1) > 0)
		);
		CREATE TABLE public.c (x integer CONSTRAINT "C fkey" REFERENCES public."T t" (id));
		CREATE INDEX "I i" ON public."T t" (public."F f"("A a", 1));
		CREATE VIEW public."V v" AS SELECT id, "A a" FROM public."T t";
		CREATE RULE "R r" AS ON UPDATE TO public.c DO ALSO SELECT id FROM public."T t";
		CREATE POLICY "P p" ON public."T t" USING ("A a" > 0);
		CREATE TRIGGER "G g" BEFORE UPDATE OF "A a" ON public."T t" FOR EACH ROW EXECUTE FUNCTION public."Trg"();
		CREATE FUNCTION public.rows(a public."E e", VARIADIC b numeric[]) RETURNS SETOF public."V v" LANGUAGE sql AS $$SELECT * FROM public."V v"$$;
		CREATE PROCEDURE public.pr(a public."E e") LANGUAGE sql BEGIN ATOMIC SELECT id FROM public."T t"; END;
		CREATE AGGREGATE public.ag(integer) (SFUNC = public."F f", STYPE = integer);
	`)

	rows, err := conn.Query(ctx, `
		SELECT DISTINCT
			want.type,
			want.identity,
			oi.type,
			oi.identity
		FROM
			pg_catalog.pg_depend d
			`+identifyDependent+`
			CROSS JOIN LATERAL pg_catalog.pg_identify_object(d.classid, d.objid, 0) want
		WHERE
			d.deptype = 'n'
			AND d.refclassid IN (
				'pg_catalog.pg_class'::regclass,
				'pg_catalog.pg_type'::regclass,
				'pg_catalog.pg_proc'::regclass,
				'pg_catalog.pg_constraint'::regclass
			)
	`)
	require.NoError(t, err)
	defer rows.Close()

	seen := map[string]bool{}
	for rows.Next() {
		var wantType, wantIdentity, gotType, gotIdentity string
		require.NoError(t, rows.Scan(&wantType, &wantIdentity, &gotType, &gotIdentity))
		assert.Equal(t, wantType, gotType)
		assert.Equal(t, wantIdentity, gotIdentity, wantType)
		seen[wantType] = true
	}
	require.NoError(t, rows.Err())

	for _, typ := range []string{
		"aggregate", "default value", "domain constraint", "function", "index", "policy",
		"procedure", "rule", "table", "table constraint", "trigger", "type", "view",
	} {
		assert.True(t, seen[typ], "no %s among the dependents", typ)
	}
}
