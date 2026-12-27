package pgxs_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestForEachRow(t *testing.T) {
	t.Parallel()

	scanRows := func(rows pgx.Rows) (string, error) {
		var id string
		err := rows.Scan(&id)
		return id, err
	}

	t.Run("success with multiple shards and buckets", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_2", 3: "shard_2"})
		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			require.Len(t, queries, 2)
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{rows: newTestRows(t, 1)}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		results, err := pgxs.ForEachRow(t.Context(), db, scanRows,
			`SELECT id FROM {schema}.users WHERE name = $1`, "Alice")
		require.NoError(t, err)
		require.Len(t, results, 4)

		recorded := db.recorded()
		require.Len(t, recorded["shard_1"], 1)
		require.Len(t, recorded["shard_1"][0], 2)
		require.Equal(t, `SELECT id FROM bucket_0.users WHERE name = $1`, recorded["shard_1"][0][0].SQL)
		require.Equal(t, `SELECT id FROM bucket_1.users WHERE name = $1`, recorded["shard_1"][0][1].SQL)
		require.Equal(t, []any{"Alice"}, recorded["shard_1"][0][0].Args)
		require.Len(t, recorded["shard_2"][0], 2)
		require.Equal(t, `SELECT id FROM bucket_2.users WHERE name = $1`, recorded["shard_2"][0][0].SQL)
		require.Equal(t, `SELECT id FROM bucket_3.users WHERE name = $1`, recorded["shard_2"][0][1].SQL)
	})

	t.Run("uses BatchRunner.RunBatch so tx policy is applied", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_2", 2: "shard_1", 3: "shard_2"})
		var called atomic.Int32
		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			called.Add(1)
			results := make([]*fakeQueryResult, len(queries))
			for i := range results {
				results[i] = &fakeQueryResult{rows: newTestRows(t, 0)}
			}
			return consume(&fakeBatchResults{results: results}, len(queries))
		}

		_, err := pgxs.ForEachRow(t.Context(), db, scanRows, `UPDATE {schema}.users SET x = 1 RETURNING id`)
		require.NoError(t, err)
		require.Equal(t, int32(2), called.Load())
	})

	t.Run("error mapping fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1"})
		db.buckets = 4

		_, err := pgxs.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.Contains(t, err.Error(), "get shard for bucket")
	})

	t.Run("error RunBatch fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		db.run = func(context.Context, string, []queuedQuery, func(pgx.BatchResults, int) error) error {
			return assert.AnError
		}

		_, err := pgxs.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error batch result Query fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{err: assert.AnError}}}, len(queries))
		}

		_, err := pgxs.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error scanRows fails", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		rowsMock := mocks.NewPgxRowsMock(t)
		rowsMock.EXPECT().Next().Return(true).Once()
		rowsMock.EXPECT().Close().Return().Once()

		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rowsMock}}}, len(queries))
		}

		_, err := pgxs.ForEachRow(t.Context(), db, func(rows pgx.Rows) (string, error) {
			return "", assert.AnError
		}, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("error rows.Err after iteration", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		rowsMock := mocks.NewPgxRowsMock(t)
		rowsMock.EXPECT().Next().Return(false).Once()
		rowsMock.EXPECT().Close().Return().Once()
		rowsMock.EXPECT().Err().Return(assert.AnError).Once()

		db.run = func(_ context.Context, _ string, queries []queuedQuery, consume func(pgx.BatchResults, int) error) error {
			return consume(&fakeBatchResults{results: []*fakeQueryResult{{rows: rowsMock}}}, len(queries))
		}

		_, err := pgxs.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("scanRows nil", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})

		_, err := pgxs.ForEachRow[string](t.Context(), db, nil, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
	})

	t.Run("nil runner", func(t *testing.T) {
		t.Parallel()

		_, err := pgxs.ForEachRow[string](t.Context(), nil, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
	})

	t.Run("context cancelled", func(t *testing.T) {
		t.Parallel()
		db := newFakeRunner(map[pgxs.BucketID]string{0: "shard_1", 1: "shard_1", 2: "shard_1", 3: "shard_1"})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := pgxs.ForEachRow(ctx, db, scanRows, `SELECT id FROM {schema}.users`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})
}

// Проверяем, что newTestRows не конфликтует с mock.Anything в этом файле.
var _ = mock.Anything
