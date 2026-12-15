package store

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"hash/fnv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
)

//go:embed schema.sql
var schemaDDL string

// PostgresMetadataStore implements MetadataStore backed by PostgreSQL (pgxpool).
type PostgresMetadataStore struct {
	pool          *pgxpool.Pool
	locks         *pgxpool.Pool
	snapshotLocks *pgxpool.Pool
}

func NewPostgresMetadataStore(ctx context.Context, connString string) (*PostgresMetadataStore, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	// Keep lock holders from exhausting the connections used for metadata writes.
	cfg := pool.Config()
	cfg.MaxConns = max(cfg.MaxConns, 4)
	locks, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		pool.Close()
		return nil, err
	}
	// Publishers can already hold a lifecycle lock while waiting for GC.
	snapshotLocks, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		locks.Close()
		pool.Close()
		return nil, err
	}
	return &PostgresMetadataStore{pool: pool, locks: locks, snapshotLocks: snapshotLocks}, nil
}

func (s *PostgresMetadataStore) Close() { s.snapshotLocks.Close(); s.locks.Close(); s.pool.Close() }

func (s *PostgresMetadataStore) Ping(ctx context.Context) error {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	var writable bool
	err = conn.QueryRow(ctx, "SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean").Scan(&writable)
	if err == nil && !writable {
		// Discard this connection so the next probe can resolve the writer
		// endpoint again after a Service or DNS cutover.
		_ = conn.Hijack().Close(ctx)
		return errors.New("PostgreSQL metadata endpoint is read-only")
	}
	conn.Release()
	return err
}

func (s *PostgresMetadataStore) Initialize(ctx context.Context) error {
	return s.initialize(ctx, nil)
}

// InitializeVolumeStore binds the database to the site's shared filesystem before
// an API replica can serve requests. Schema initialization alone leaves the binding intact.
func (s *PostgresMetadataStore) InitializeVolumeStore(ctx context.Context, id string) error {
	if id != "" && !protocol.ValidVolumeStoreID(id) {
		return errors.New("invalid shared volume store identifier")
	}
	return s.initialize(ctx, &id)
}

func (s *PostgresMetadataStore) initialize(ctx context.Context, volumeStoreID *string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Multiple API replicas can start against a new database together.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryKey("kontinue:schema-migration")); err != nil {
			return err
		}
		if err := initializeSchema(ctx, tx); err != nil {
			return err
		}
		if volumeStoreID == nil {
			return nil
		}
		if *volumeStoreID != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO kt_volume_store (store_id) VALUES ($1) ON CONFLICT (singleton) DO NOTHING`, *volumeStoreID); err != nil {
				return err
			}
		}
		var stored string
		if err := tx.QueryRow(ctx, `SELECT COALESCE((SELECT store_id FROM kt_volume_store WHERE singleton), '')`).Scan(&stored); err != nil {
			return err
		}
		if stored != *volumeStoreID {
			return errors.New("configured shared volume store differs from the metadata database")
		}
		return nil
	})
}

// The DDL and its digest are committed together under the initialization lock.
// An existing database is never upgraded or reset during startup.
func initializeSchema(ctx context.Context, tx pgx.Tx) error {
	var initialized bool
	if err := tx.QueryRow(ctx, "SELECT to_regclass('kt_schema') IS NOT NULL").Scan(&initialized); err != nil {
		return err
	}
	digest := sha256.Sum256([]byte(schemaDDL))
	if initialized {
		var matches bool
		if err := tx.QueryRow(ctx, "SELECT digest = $1 FROM kt_schema WHERE singleton", digest[:]).Scan(&matches); err != nil {
			return fmt.Errorf("read metadata schema identity: %w", err)
		}
		if !matches {
			return errors.New("unsupported metadata schema: configure a fresh database")
		}
		return nil
	}
	if _, err := tx.Exec(ctx, schemaDDL); err != nil {
		return fmt.Errorf("initialize metadata schema (requires a fresh database): %w", err)
	}
	_, err := tx.Exec(ctx, "INSERT INTO kt_schema (singleton, digest) VALUES (true, $1)", digest[:])
	return err
}

func advisoryKey(name string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(name))
	return int64(h.Sum64() & 0x7fffffffffffffff)
}

// TryLeader holds a session-scoped pg_try_advisory_lock on a dedicated connection
// so multi-replica apiservers do not double-run replenish / eviction sweeps.
func (s *PostgresMetadataStore) TryLeader(ctx context.Context, name string) (func(), bool, error) {
	acquireCtx, span := telemetry.StartSpan(ctx, "kontinue-apiserver", "postgres.acquire_advisory_connection")
	conn, err := s.locks.Acquire(acquireCtx)
	telemetry.EndSpan(span, err)
	if err != nil {
		return nil, false, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, advisoryKey(name)).Scan(&ok); err != nil {
		_ = conn.Conn().Close(context.Background())
		conn.Release()
		return nil, false, err
	}
	if !ok {
		conn.Release()
		return func() {}, false, nil
	}
	released := false
	return func() {
		if released {
			return
		}
		released = true
		if _, err := conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, advisoryKey(name)); err != nil {
			_ = conn.Conn().Close(context.Background())
		}
		conn.Release()
	}, true, nil
}
