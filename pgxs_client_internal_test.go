package pgxs_test

import (
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

// --- Тесты функциональных опций ---

func TestClientOptions(t *testing.T) {
	t.Parallel()

	t.Run("WithConcurrency sets concurrency", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)
		pgxs.WithConcurrency(8)(c)
		require.Equal(t, 8, c.Concurrency())

		// отрицательное значение игнорируется
		pgxs.WithConcurrency(-1)(c)
		require.Equal(t, 8, c.Concurrency())
	})

	t.Run("WithBatchTx enables/disables batch tx", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)

		pgxs.WithBatchTx(true)(c)
		require.True(t, pgxs.BatchTxForTest(c))

		pgxs.WithBatchTx(false)(c)
		require.False(t, pgxs.BatchTxForTest(c))
	})

	t.Run("WithSchemaReplacer sets custom replacer", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)
		called := false
		fn := func(sql, schema string) string {
			called = true
			return sql + ":" + schema
		}

		pgxs.WithSchemaReplacer(fn)(c)

		result := c.ReplaceSchema("SELECT * FROM {schema}", "bucket_0")
		require.True(t, called)
		require.Equal(t, "SELECT * FROM {schema}:bucket_0", result)
	})

	t.Run("WithPoolOptions appends options", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)

		opt1 := func(_ *pgxpool.Config) {}
		opt2 := func(_ *pgxpool.Config) {}

		pgxs.WithPoolOptions(opt1)(c)
		pgxs.WithPoolOptions(opt2)(c)

		require.Len(t, pgxs.PoolOptionsForTest(c), 2)
	})
}

// --- Тесты replaceSchema ---

func TestClient_replaceSchema(t *testing.T) {
	t.Parallel()

	t.Run("default replacer", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)

		got := c.ReplaceSchema(
			`INSERT INTO {schema}.users (id) VALUES ($1)`,
			"bucket_0",
		)
		require.Equal(t, `INSERT INTO bucket_0.users (id) VALUES ($1)`, got)
	})

	t.Run("default replacer handles multiple placeholders", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)

		got := c.ReplaceSchema(
			`SELECT * FROM {schema}.users JOIN {schema}.orders ON ...`,
			"bucket_1",
		)
		require.Equal(t, `SELECT * FROM bucket_1.users JOIN bucket_1.orders ON ...`, got)
	})

	t.Run("custom replacer", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClientWithReplacer(func(sql, schema string) string {
			return "custom:" + schema
		})

		got := c.ReplaceSchema(`SELECT 1`, "bucket_2")
		require.Equal(t, "custom:bucket_2", got)
	})

	t.Run("no placeholder returns same string", func(t *testing.T) {
		t.Parallel()
		c := pgxs.NewTestClient(pgxs.Config{Buckets: 1}, nil, nil)

		got := c.ReplaceSchema(`SELECT 1`, "bucket_0")
		require.Equal(t, `SELECT 1`, got)
	})
}
