package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

type shardErrorTestItem struct {
	ID string
}

// newTwoShardTestRunner возвращает fakeRunner, в котором два элемента
// гарантированно попадают в разные шарды (shard_1 и shard_2).
func newTwoShardTestRunner(
	t *testing.T,
) (
	db *fakeRunner,
	items []shardErrorTestItem,
	prehasher func(shardErrorTestItem) []byte,
	query func(pgxs.BucketID, shardErrorTestItem) (string, []any),
) {
	t.Helper()

	prehasher = func(item shardErrorTestItem) []byte { return []byte(item.ID) }
	items = []shardErrorTestItem{{ID: "1"}, {ID: "2"}}

	b1 := pgxs.BucketIdFromHash(prehasher(items[0]), 4)
	b2 := pgxs.BucketIdFromHash(prehasher(items[1]), 4)
	require.NotEqual(t, b1, b2)

	mapping := map[pgxs.BucketID]string{
		0: "shard_1",
		1: "shard_1",
		2: "shard_1",
		3: "shard_1",
	}
	mapping[b1] = "shard_1"
	mapping[b2] = "shard_2"

	db = newFakeRunner(mapping)
	query = func(_ pgxs.BucketID, _ shardErrorTestItem) (string, []any) {
		return `SELECT 1`, nil
	}
	return db, items, prehasher, query
}

func TestShardError(t *testing.T) {
	t.Parallel()

	root := errors.New("boom")
	err := &pgxs.ShardError{Shard: "shard_1", Err: root}

	require.Equal(t, "shard shard_1: boom", err.Error())
	require.ErrorIs(t, err, root)

	wrapped := fmt.Errorf("operation: %w", err)
	var shardErr *pgxs.ShardError
	require.ErrorAs(t, wrapped, &shardErr)
	require.Same(t, err, shardErr)
	require.Equal(t, "shard_1", shardErr.Shard)
	require.ErrorIs(t, shardErr, root)

	// Nil-безопасность и ошибка без имени шарда.
	var nilShard *pgxs.ShardError
	require.Equal(t, "<nil>", nilShard.Error())
	require.NoError(t, nilShard.Unwrap())
	require.Equal(t, "boom", (&pgxs.ShardError{Err: root}).Error())
}

func TestMultiShardError(t *testing.T) {
	t.Parallel()

	err1 := errors.New("serialization")
	err2 := errors.New("duplicate")
	multi := &pgxs.MultiShardError{Errs: []*pgxs.ShardError{
		{Shard: "shard_2", Err: err2},
		{Shard: "shard_1", Err: err1},
		nil,
		{Shard: "shard_3"},
	}}

	// Ошибки должны выводиться в порядке имён шардов независимо от порядка в Errs.
	require.Equal(t, "shard shard_1: serialization\nshard shard_2: duplicate", multi.Error())
	require.ErrorIs(t, multi, err1)
	require.ErrorIs(t, multi, err2)

	wrapped := fmt.Errorf("exec: %w", multi)
	var got *pgxs.MultiShardError
	require.ErrorAs(t, wrapped, &got)
	require.Same(t, multi, got)

	var shardErr *pgxs.ShardError
	require.ErrorAs(t, wrapped, &shardErr)
	require.Equal(t, "shard_1", shardErr.Shard)

	shards := multi.Shards()
	require.Equal(t, map[string]error{"shard_1": err1, "shard_2": err2}, shards)

	// Shards возвращает копию: изменение map не должно влиять на ошибку.
	shards["shard_1"] = errors.New("mutated")
	require.ErrorIs(t, multi.Shards()["shard_1"], err1)

	unwrapped := multi.Unwrap()
	require.Len(t, unwrapped, 2)
	require.ErrorIs(t, unwrapped[0], err1)
	require.ErrorIs(t, unwrapped[1], err2)

	// Пустая и nil-ошибка не паникуют и не возвращают ошибок.
	var nilMulti *pgxs.MultiShardError
	require.Equal(t, "<nil>", nilMulti.Error())
	require.Nil(t, nilMulti.Unwrap())
	require.Nil(t, nilMulti.Shards())

	empty := &pgxs.MultiShardError{}
	require.Equal(t, "", empty.Error())
	require.Nil(t, empty.Unwrap())
	require.Empty(t, empty.Shards())
}

func TestClassifyError_MultiShardError(t *testing.T) {
	t.Parallel()

	retryable := &pgconn.PgError{Code: "40001", Message: "serialization"}
	deadlock := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permanent := &pgconn.PgError{Code: "23505", Message: "duplicate"}
	ambiguous := &pgconn.PgError{Code: "40003", Message: "unknown completion"}

	allRetryable := &pgxs.MultiShardError{Errs: []*pgxs.ShardError{
		{Shard: "shard_1", Err: retryable},
		{Shard: "shard_2", Err: deadlock},
	}}
	require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(allRetryable))
	require.True(t, pgxs.IsRetryable(allRetryable))
	require.Equal(t, "40001", pgxs.SQLState(allRetryable))

	mixed := &pgxs.MultiShardError{Errs: []*pgxs.ShardError{
		{Shard: "shard_1", Err: retryable},
		{Shard: "shard_2", Err: permanent},
		{Shard: "shard_3", Err: ambiguous},
	}}
	require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(mixed))
	require.False(t, pgxs.IsRetryable(mixed))

	// Пошардовый разбор позволяет принять решение по каждому шарду отдельно.
	shards := mixed.Shards()
	require.True(t, pgxs.IsRetryable(shards["shard_1"]))
	require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(shards["shard_2"]))
	require.Equal(t, pgxs.ErrorKindAmbiguous, pgxs.ClassifyError(shards["shard_3"]))
}

func TestBatchResults_ErrMultiShard(t *testing.T) {
	t.Parallel()

	err1 := errors.New("shard one")
	err2 := errors.New("shard two")
	br := pgxs.BatchResults{
		"shard_2": {Err: err2},
		"shard_1": {Err: err1},
		"shard_3": {},
	}

	err := br.Err()
	require.Error(t, err)

	var multi *pgxs.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Equal(t, map[string]error{
		"shard_1": err1,
		"shard_2": err2,
	}, multi.Shards())
	require.Equal(t, "shard shard_1: shard one\nshard shard_2: shard two", err.Error())
	require.ErrorIs(t, err, err1)
	require.ErrorIs(t, err, err2)

	require.NoError(t, pgxs.BatchResults{}.Err())
	require.NoError(t, pgxs.BatchResults{"shard_1": {}}.Err())
}

func TestExec_MultiShardError(t *testing.T) {
	t.Parallel()

	t.Run("mixed retryable and permanent", func(t *testing.T) {
		t.Parallel()

		db, items, prehasher, query := newTwoShardTestRunner(t)
		retryErr := &pgconn.PgError{Code: "40001", Message: "serialization"}
		permErr := &pgconn.PgError{Code: "23505", Message: "duplicate"}

		db.run = func(
			_ context.Context,
			shard string,
			_ []queuedQuery,
			_ func(pgx.BatchResults, int) error,
		) error {
			if shard == "shard_1" {
				return retryErr
			}
			return permErr
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, query)
		require.Error(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Equal(t, map[string]error{
			"shard_1": retryErr,
			"shard_2": permErr,
		}, multi.Shards())
		require.ErrorIs(t, err, retryErr)
		require.ErrorIs(t, err, permErr)
		require.ErrorIs(t, result.BatchResults["shard_1"].Err, retryErr)
		require.ErrorIs(t, result.BatchResults["shard_2"].Err, permErr)

		// Верхнеуровневый вердикт консервативен: один permanent-шард
		// делает всю ошибку permanent, но пошардовый retry остаётся возможным.
		require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
		require.Equal(t, "40001", pgxs.SQLState(err))

		var retryableShards []string
		for shard, shardErr := range multi.Shards() {
			if pgxs.IsRetryable(shardErr) {
				retryableShards = append(retryableShards, shard)
			}
		}
		require.Equal(t, []string{"shard_1"}, retryableShards)

		require.Contains(t, err.Error(), "shard shard_1:")
		require.Contains(t, err.Error(), "shard shard_2:")
		require.Less(t, strings.Index(err.Error(), "shard_1"), strings.Index(err.Error(), "shard_2"))
	})

	t.Run("all shards retryable", func(t *testing.T) {
		t.Parallel()

		db, items, prehasher, query := newTwoShardTestRunner(t)
		db.run = func(
			_ context.Context,
			shard string,
			_ []queuedQuery,
			_ func(pgx.BatchResults, int) error,
		) error {
			if shard == "shard_1" {
				return &pgconn.PgError{Code: "40001"}
			}
			return &pgconn.PgError{Code: "40P01"}
		}

		result, err := pgxs.Exec(t.Context(), db, items, prehasher, query)
		require.Error(t, err)
		require.NotNil(t, result)
		require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
		require.True(t, pgxs.IsRetryable(err))
	})
}

func TestQuery_MultiShardError(t *testing.T) {
	t.Parallel()

	db, items, prehasher, query := newTwoShardTestRunner(t)
	retryErr := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permErr := &pgconn.PgError{Code: "23505", Message: "duplicate"}

	db.run = func(
		_ context.Context,
		shard string,
		_ []queuedQuery,
		_ func(pgx.BatchResults, int) error,
	) error {
		if shard == "shard_1" {
			return retryErr
		}
		return permErr
	}

	scanRows := func(pgx.Rows) (string, error) { return "", nil }
	got, err := pgxs.Query(t.Context(), db, items, prehasher, query, scanRows)
	require.Nil(t, got)
	require.Error(t, err)

	var multi *pgxs.MultiShardError
	require.ErrorAs(t, err, &multi)
	shards := multi.Shards()
	require.Len(t, shards, 2)
	require.ErrorIs(t, shards["shard_1"], retryErr)
	require.ErrorIs(t, shards["shard_2"], permErr)
	require.True(t, pgxs.IsRetryable(shards["shard_1"]))
	require.False(t, pgxs.IsRetryable(shards["shard_2"]))

	require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
	require.False(t, pgxs.IsRetryable(err))
	require.Contains(t, err.Error(), "shard shard_1:")
	require.Contains(t, err.Error(), "shard shard_2:")
	require.Less(t, strings.Index(err.Error(), "shard_1"), strings.Index(err.Error(), "shard_2"))
}

func TestForEachRow_MultiShardError(t *testing.T) {
	t.Parallel()

	db := newFakeRunner(map[pgxs.BucketID]string{
		0: "shard_1",
		1: "shard_1",
		2: "shard_2",
		3: "shard_2",
	})
	err1 := errors.New("shard_1 failed")
	err2 := &pgconn.PgError{Code: "40001", Message: "serialization"}

	db.run = func(
		_ context.Context,
		shard string,
		_ []queuedQuery,
		_ func(pgx.BatchResults, int) error,
	) error {
		if shard == "shard_1" {
			return err1
		}
		return err2
	}

	scanRows := func(pgx.Rows) (string, error) { return "", nil }
	got, err := pgxs.ForEachRow(t.Context(), db, scanRows, `SELECT id FROM {schema}.users`)
	require.Nil(t, got)
	require.Error(t, err)

	var multi *pgxs.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Equal(t, map[string]error{
		"shard_1": err1,
		"shard_2": err2,
	}, multi.Shards())
	require.True(t, pgxs.IsRetryable(multi.Shards()["shard_2"]))
	require.Equal(t, pgxs.ErrorKindUnknown, pgxs.ClassifyError(err))
	require.False(t, pgxs.IsRetryable(err))
}
