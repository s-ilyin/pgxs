package pgxs_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExec(t *testing.T) {
	t.Parallel()

	type testItem struct {
		ID   string
		Name string
	}

	prehasher := func(i testItem) []byte { return []byte(i.ID) }
	queryBuilder := func(_ pgxs.BucketID, i testItem) (string, []any) {
		return `INSERT INTO {schema}.users (id, name) VALUES ($1, $2)`, []any{i.ID, i.Name}
	}

	t.Run("success single shard", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		items := []testItem{{ID: "1", Name: "Alice"}}
		bucket := pgxs.BucketIdFromHash(prehasher(items[0]), db.Buckets())

		db.run = func(
			_ context.Context,
			_ string,
			queries []queuedQuery,
			consume func(pgx.BatchResults, int) error,
		) error {
			require.Len(t, queries, 1)
			require.Equal(t, `INSERT INTO bucket_`+bucket.String()+`.users (id, name) VALUES ($1, $2)`, queries[0].SQL)
			require.Equal(t, []any{"1", "Alice"}, queries[0].Args)
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{tag: pgconn.NewCommandTag("INSERT 1")}}}, len(queries))
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 1, result.Total)
		require.Equal(t, int64(1), result.RowsAffected)
		require.Contains(t, result.BatchResults, "shard_1")
		require.Len(t, result.BatchResults["shard_1"].CommandTags, 1)
		require.NoError(t, result.BatchResults.Err())
	})

	t.Run("success multiple shards", func(t *testing.T) {
		t.Parallel()
		b1 := pgxs.BucketIdFromHash([]byte("1"), 4)
		b2 := pgxs.BucketIdFromHash([]byte("2"), 4)
		require.NotEqual(t, b1, b2)

		mapping := map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"}
		mapping[b1] = "shard_1"
		mapping[b2] = "shard_2"
		db := newFakeRunner(mapping)

		items := []testItem{{ID: "1", Name: "Alice"}, {ID: "2", Name: "Bob"}}
		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{tag: pgconn.NewCommandTag("INSERT 1")}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 2, result.Total)
		require.Equal(t, int64(2), result.RowsAffected)
		require.Contains(t, result.BatchResults, "shard_1")
		require.Contains(t, result.BatchResults, "shard_2")
		require.NoError(t, result.BatchResults.Err())
		require.NoError(t, result.Err())
	})

	t.Run("empty items", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		result, err := pgxs.Exec(t.Context(), db, []testItem{}, prehasher, queryBuilder)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
		require.Empty(t, result.BatchResults)
	})

	t.Run("mapping error", func(t *testing.T) {
		t.Parallel()
		items := []testItem{{ID: "1", Name: "Alice"}}
		missing := pgxs.BucketIdFromHash(prehasher(items[0]), 4)
		mapping := map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"}
		delete(mapping, missing)
		db := newFakeRunner(mapping)
		db.buckets = 4

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.Contains(t, err.Error(), "mapping error")
		require.Nil(t, result)
	})

	t.Run("get pool error is returned", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		items := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(context.Context, string, []queuedQuery, func(pgx.BatchResults, int) error) error {
			return assert.AnError
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.NotNil(t, result)
		require.Contains(t, result.BatchResults, "shard_1")
		require.Error(t, result.BatchResults["shard_1"].Err)
		require.Error(t, result.BatchResults.Err())
		require.ErrorIs(t, result.Err(), assert.AnError)
	})

	t.Run("exec error", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		items := []testItem{{ID: "1", Name: "Alice"}}
		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{err: assert.AnError}}}, len(queries))
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.NotNil(t, result)
		require.Contains(t, result.BatchResults, "shard_1")
		require.Error(t, result.BatchResults["shard_1"].Err)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
	})

	t.Run("error on one shard does not lose results of another", func(t *testing.T) {
		t.Parallel()
		b1 := pgxs.BucketIdFromHash([]byte("1"), 4)
		b2 := pgxs.BucketIdFromHash([]byte("2"), 4)
		require.NotEqual(t, b1, b2)

		mapping := map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"}
		mapping[b1] = "shard_1"
		mapping[b2] = "shard_2"
		db := newFakeRunner(mapping)
		items := []testItem{{ID: "1", Name: "Alice"}, {ID: "2", Name: "Bob"}}

		db.run = func(_ context.Context, shard string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			if shard == "shard_2" {
				return assert.AnError
			}
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{tag: pgconn.NewCommandTag("INSERT 1")}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, queryBuilder)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 1, result.Total)
		require.Equal(t, int64(1), result.RowsAffected)
		require.NoError(t, result.BatchResults["shard_1"].Err)
		require.Error(t, result.BatchResults["shard_2"].Err)
	})

	t.Run("prehasher nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		result, err := pgxs.Exec(t.Context(), db, []testItem{}, nil, queryBuilder)
		require.Error(t, err)
		require.Nil(t, result)
	})

	t.Run("query nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		result, err := pgxs.Exec(t.Context(), db, []testItem{}, prehasher, nil)
		require.Error(t, err)
		require.Nil(t, result)
	})

	t.Run("nil runner", func(t *testing.T) {
		t.Parallel()

		result, err := pgxs.Exec(t.Context(), nil, []testItem{}, prehasher, queryBuilder)
		require.Error(t, err)
		require.Nil(t, result)
	})
}
