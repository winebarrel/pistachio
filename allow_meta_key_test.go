package pistachio_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/winebarrel/pistachio"
	"github.com/winebarrel/pistachio/parser"
	"github.com/winebarrel/pistachio/test/testutil"
)

func writeMetaSchema(t *testing.T, name, sql string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	require.NoError(t, os.WriteFile(path, []byte(sql), 0o644))
	return path
}

var ownerOnly = pistachio.MetaOptions{AllowMetaKey: []parser.MetaKey{{On: "table", Key: "owner"}}}

func TestApply_AllowMetaKey(t *testing.T) {
	ctx := context.Background()
	conn := testutil.ConnectDB(t)
	defer conn.Close(ctx) //nolint:errcheck
	testutil.SetupDB(t, ctx, conn, "")

	client := pistachio.NewClient(&pistachio.Options{
		ConnString: conn.Config().ConnString(),
		Schemas:    []string{"public"},
	})
	apply := func(sql string) error {
		_, err := client.Apply(ctx, &pistachio.ApplyOptions{
			MetaOptions: ownerOnly,
			Files:       []string{writeMetaSchema(t, "schema.sql", sql)},
		}, &bytes.Buffer{})
		return err
	}
	exists := func() bool {
		var found bool
		require.NoError(t, conn.QueryRow(ctx, "SELECT to_regclass('public.meta_key_t') IS NOT NULL").Scan(&found))
		return found
	}

	err := apply("-- pista:meta onwer=a\nCREATE TABLE public.meta_key_t (id int);")
	require.ErrorContains(t, err, "key onwer is not allowed on a table")
	assert.False(t, exists(), "nothing is applied")

	require.NoError(t, apply("-- pista:meta owner=a\nCREATE TABLE public.meta_key_t (id int);"))
	assert.True(t, exists())
}

// --engine dsql reads the files another way.
func TestPlan_AllowMetaKeyDSQL(t *testing.T) {
	client := pistachio.NewClient(&pistachio.Options{Schemas: []string{"public"}, Engine: pistachio.EngineDSQL})
	path := writeMetaSchema(t, "schema.sql", "-- pista:meta onwer=a\nCREATE TABLE public.t (id int);")
	_, err := client.Plan(context.Background(), &pistachio.PlanOptions{MetaOptions: ownerOnly, Files: []string{path}})
	require.ErrorContains(t, err, "key onwer is not allowed on a table")
}

// Only the desired side is checked, so a diff that corrects a key passes.
func TestDiff_AllowMetaKey(t *testing.T) {
	client := pistachio.NewClient(&pistachio.Options{Schemas: []string{"public"}})
	bad := writeMetaSchema(t, "bad.sql", "-- pista:meta onwer=a\nCREATE TABLE public.t (id int);")
	good := writeMetaSchema(t, "good.sql", "-- pista:meta owner=a\nCREATE TABLE public.t (id int);")

	result, err := client.Diff(&pistachio.DiffOptions{MetaOptions: ownerOnly, Files: []string{bad, good}})
	require.NoError(t, err)
	assert.False(t, result.HasChanges)

	_, err = client.Diff(&pistachio.DiffOptions{MetaOptions: ownerOnly, Files: []string{good, bad}})
	require.ErrorContains(t, err, "key onwer is not allowed on a table")
	assert.ErrorContains(t, err, bad+":1:15")
}
