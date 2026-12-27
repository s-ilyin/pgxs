package pgxs_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

// --- Тесты PoolOption ---

func TestPoolOptions(t *testing.T) {
	t.Parallel()

	t.Run("WithPoolMaxConns", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		pgxs.WithPoolMaxConns(10)(cfg)
		require.Equal(t, int32(10), cfg.MaxConns)

		// отрицательное значение не меняет конфиг
		pgxs.WithPoolMaxConns(-1)(cfg)
		require.Equal(t, int32(10), cfg.MaxConns)
	})

	t.Run("WithPoolMinConns", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		pgxs.WithPoolMinConns(5)(cfg)
		require.Equal(t, int32(5), cfg.MinConns)

		// ноль допустим
		pgxs.WithPoolMinConns(0)(cfg)
		require.Equal(t, int32(0), cfg.MinConns)

		// отрицательное значение игнорируется
		pgxs.WithPoolMinConns(-5)(cfg)
		require.Equal(t, int32(0), cfg.MinConns)
	})

	t.Run("WithPoolMaxConnIdleTime", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 5 * time.Minute
		pgxs.WithPoolMaxConnIdleTime(dur)(cfg)
		require.Equal(t, dur, cfg.MaxConnIdleTime)

		// отрицательное значение игнорируется
		pgxs.WithPoolMaxConnIdleTime(-time.Second)(cfg)
		require.Equal(t, dur, cfg.MaxConnIdleTime)
	})

	t.Run("WithPoolHealthCheckPeriod", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 30 * time.Second
		pgxs.WithPoolHealthCheckPeriod(dur)(cfg)
		require.Equal(t, dur, cfg.HealthCheckPeriod)
	})

	t.Run("WithPoolMaxConnLifetime", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		dur := 1 * time.Hour
		pgxs.WithPoolMaxConnLifetime(dur)(cfg)
		require.Equal(t, dur, cfg.MaxConnLifetime)
	})

	t.Run("WithPoolConnConfig", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		called := false
		pgxs.WithPoolConnConfig(func(c *pgxpool.Config) {
			called = true
			c.MaxConns = 99
		})(cfg)

		require.True(t, called)
		require.Equal(t, int32(99), cfg.MaxConns)
	})

	t.Run("WithPoolTracer sets pgx tracer", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxpool.ParseConfig("postgres://localhost:5432/db")
		require.NoError(t, err)

		tracer := &poolTestTracer{}
		pgxs.WithPoolTracer(tracer)(cfg)
		require.Same(t, tracer, cfg.ConnConfig.Tracer)
	})
}

type poolTestTracer struct{}

func (t *poolTestTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (t *poolTestTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// --- Тесты newPool (требуют реальную БД) ---

func TestNewPool(t *testing.T) {
	t.Parallel()

	t.Run("fails on invalid DSN", func(t *testing.T) {
		t.Parallel()
		cfg := pgxs.Config{
			Buckets:      4,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "invalid-dsn://%%%"},
			},
			Mapping: []pgxs.BucketMapping{
				{Bucket: 0, Shard: "shard_1"},
				{Bucket: 1, Shard: "shard_1"},
				{Bucket: 2, Shard: "shard_1"},
				{Bucket: 3, Shard: "shard_1"},
			},
		}

		pool, err := pgxs.New(context.Background(), cfg)
		require.Error(t, err)
		require.Nil(t, pool)
		require.Contains(t, err.Error(), "failed to parse DSN")
	})

	t.Run("fails on unreachable shard", func(t *testing.T) {
		t.Parallel()
		cfg := pgxs.Config{
			Buckets:      4,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "postgres://user:pass@localhost:1/db"},
			},
			Mapping: []pgxs.BucketMapping{
				{Bucket: 0, Shard: "shard_1"},
				{Bucket: 1, Shard: "shard_1"},
				{Bucket: 2, Shard: "shard_1"},
				{Bucket: 3, Shard: "shard_1"},
			},
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		pool, err := pgxs.New(ctx, cfg)
		require.Error(t, err)
		require.Nil(t, pool)
	})
}
