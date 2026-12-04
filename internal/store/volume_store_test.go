package store

import (
	"context"
	"crypto/rand"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func isolatedPostgres(t *testing.T) *PostgresMetadataStore {
	t.Helper()
	dsn := os.Getenv("KONTINUE_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set KONTINUE_TEST_POSTGRES to a disposable database")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) })
	schema := "volume_store_" + strings.ToLower(rand.Text())
	name := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &PostgresMetadataStore{pool: pool}
}

func TestRejectUnsupportedSchema(t *testing.T) {
	ctx := t.Context()
	t.Run("unversioned", func(t *testing.T) {
		db := isolatedPostgres(t)
		if _, err := db.pool.Exec(ctx, "CREATE TABLE kt_templates (id int); INSERT INTO kt_templates VALUES (7)"); err != nil {
			t.Fatal(err)
		}
		if err := db.Initialize(ctx); err == nil {
			t.Fatal("accepted an unversioned database")
		}
		var id int
		if err := db.pool.QueryRow(ctx, "SELECT id FROM kt_templates").Scan(&id); err != nil || id != 7 {
			t.Fatalf("existing data changed: %d %v", id, err)
		}
	})
	t.Run("different schema", func(t *testing.T) {
		db := isolatedPostgres(t)
		if err := db.Initialize(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := db.pool.Exec(ctx, "UPDATE kt_schema SET digest='other'"); err != nil {
			t.Fatal(err)
		}
		if err := db.Initialize(ctx); err == nil {
			t.Fatal("accepted a different schema")
		}
	})
}

func TestConcurrentPostgresVolumeStoreBinding(t *testing.T) {
	ctx := t.Context()
	db := isolatedPostgres(t)
	if err := db.InitializeVolumeStore(ctx, ""); err != nil {
		t.Fatal(err)
	}

	type result struct {
		id  string
		err error
	}
	out := make(chan result, 2)
	for _, id := range []string{"alpha", "beta"} {
		go func() { out <- result{id, db.InitializeVolumeStore(ctx, id)} }()
	}
	a, b := <-out, <-out
	if (a.err == nil) == (b.err == nil) {
		t.Fatalf("conflicting store bindings: %v, %v", a.err, b.err)
	}
	if a.err != nil {
		a, b = b, a
	}
	if err := db.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := db.InitializeVolumeStore(ctx, a.id); err != nil {
		t.Fatalf("cannot reopen bound store: %v", err)
	}
	for _, id := range []string{b.id, ""} {
		if err := db.InitializeVolumeStore(ctx, id); err == nil {
			t.Fatalf("replaced existing binding with %q", id)
		}
	}
}
