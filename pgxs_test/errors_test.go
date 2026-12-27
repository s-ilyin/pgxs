//go:build pgxs_integration

package pgxs_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestErrors_SQLState(t *testing.T) {
	env := newTestEnv(t)

	cases := []struct {
		name      string
		setup     func(t *testing.T) (bucket pgxs.BucketID, sql string, args []any)
		wantState string
	}{
		{
			name: "unique violation",
			setup: func(t *testing.T) (pgxs.BucketID, string, []any) {
				t.Helper()
				u := usersForBucket("err-unique", 0, 1)[0]
				env.insert(t, 0, u)
				return 0, insertUserSQL, []any{string(u.ID), u.Name, u.Age}
			},
			wantState: "23505",
		},
		{
			name: "syntax error",
			setup: func(t *testing.T) (pgxs.BucketID, string, []any) {
				t.Helper()
				return 0, `THIS IS INVALID SQL SYNTAX`, nil
			},
			wantState: "42601",
		},
		{
			name: "undefined table",
			setup: func(t *testing.T) (pgxs.BucketID, string, []any) {
				t.Helper()
				return 2, `SELECT * FROM {schema}.missing_table`, nil
			},
			wantState: "42P01",
		},
		{
			name: "division by zero",
			setup: func(t *testing.T) (pgxs.BucketID, string, []any) {
				t.Helper()
				return 2, `SELECT 1 / 0`, nil
			},
			wantState: "22012",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env.reset(t)

			bucket, query, args := tc.setup(t)
			_, err := env.client.ExecBucket(t.Context(), bucket, query, args...)
			require.Error(t, err)
			require.Equal(t, tc.wantState, pgxs.SQLState(err))
			require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
			require.False(t, pgxs.IsRetryable(err))

			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, tc.wantState, pgErr.Code)
		})
	}

	t.Run("no rows", func(t *testing.T) {
		env.reset(t)

		missing := usersForBucket("err-no-rows", 0, 1)[0].ID
		var id string
		err := env.client.QueryRowPrehasher(t.Context(), missing, selectUserSQL, string(missing)).
			Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)
		require.Empty(t, pgxs.SQLState(err))
		require.Equal(t, pgxs.ErrorKindUnknown, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("nil error", func(t *testing.T) {
		require.Equal(t, pgxs.ErrorKindNone, pgxs.ClassifyError(nil))
		require.Empty(t, pgxs.SQLState(nil))
		require.False(t, pgxs.IsRetryable(nil))
	})
}

func TestErrors_MultiShard(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForBucket("err-multi-s1", 0, 1),
		usersForBucket("err-multi-s2", 2, 1)...,
	)

	result, err := pgxs.Exec(t.Context(), env.client, users, testUserPrehash,
		func(_ pgxs.BucketID, _ testUser) (string, []any) {
			return `THIS IS INVALID SQL SYNTAX`, nil
		},
	)
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, 0, result.Total)
	require.Equal(t, int64(0), result.RowsAffected)

	var multi *pgxs.MultiShardError
	require.ErrorAs(t, err, &multi)
	require.Len(t, multi.Errs, 2)
	// Ошибки детерминированно отсортированы по имени шарда.
	require.Equal(t, "shard_1", multi.Errs[0].Shard)
	require.Equal(t, "shard_2", multi.Errs[1].Shard)
	require.Len(t, multi.Shards(), 2)
	require.Equal(t, "42601", pgxs.SQLState(err))

	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "42601", pgErr.Code)

	for _, shardErr := range multi.Errs {
		require.Equal(t, pgxs.RoleMaster, shardErr.Role)
		require.Equal(t, "42601", pgxs.SQLState(shardErr))
		require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(shardErr))
		require.ErrorAs(t, shardErr, &pgErr)
	}
	require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
	require.False(t, pgxs.IsRetryable(err))

	// Query при ошибке любого шарда возвращает nil и ошибку по всем шардам.
	values, err := pgxs.Query(t.Context(), env.client, users, testUserPrehash,
		func(_ pgxs.BucketID, _ testUser) (string, []any) {
			return `THIS IS INVALID SQL SYNTAX`, nil
		},
		scanID,
	)
	require.Error(t, err)
	require.Nil(t, values)

	var queryMulti *pgxs.MultiShardError
	require.ErrorAs(t, err, &queryMulti)
	require.Len(t, queryMulti.Errs, 2)
	require.Equal(t, "shard_1", queryMulti.Errs[0].Shard)
	require.Equal(t, "shard_2", queryMulti.Errs[1].Shard)
}

func TestErrors_Context(t *testing.T) {
	env := newTestEnv(t)

	t.Run("canceled before call", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err := env.client.ExecBucket(ctx, 0, `SELECT 1`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("deadline exceeded during query", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		_, err := env.client.ExecBucket(ctx, 0, `SELECT pg_sleep(1)`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxs.ErrorKindTimeout, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("statement timeout in transaction", func(t *testing.T) {
		env.reset(t)

		tx, err := env.client.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), `SET LOCAL statement_timeout = '50ms'`)
		require.NoError(t, err)

		_, err = tx.Exec(t.Context(), `SELECT pg_sleep(1)`)
		require.Error(t, err)
		require.Equal(t, "57014", pgxs.SQLState(err))
		require.Equal(t, pgxs.ErrorKindTimeout, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))

		require.NoError(t, tx.Rollback(t.Context()))
		require.Equal(t, 0, env.client.InFlight())

		// Пул возвращён в рабочее состояние: следующая операция успешна.
		u := usersForBucket("err-after-timeout", 0, 1)[0]
		_, err = env.client.ExecBucket(t.Context(), 0, insertUserSQL,
			string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.Equal(t, u, env.mustGetUser(t, 0, u.ID))
	})

	t.Run("bulk canceled context", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		users := append(
			usersForBucket("err-bulk-cancel-s1", 0, 1),
			usersForBucket("err-bulk-cancel-s2", 2, 1)...,
		)
		result, err := pgxs.Exec(ctx, env.client, users, testUserPrehash, insertUserQuery)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
		require.Equal(t, 0, env.totalUsers(t))
	})

	t.Run("bulk deadline exceeded", func(t *testing.T) {
		env.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		users := append(
			usersForBucket("err-bulk-deadline-s1", 0, 1),
			usersForBucket("err-bulk-deadline-s2", 2, 1)...,
		)
		result, err := pgxs.Query(ctx, env.client, users, testUserPrehash,
			func(_ pgxs.BucketID, _ testUser) (string, []any) {
				return `SELECT pg_sleep(1)`, nil
			},
			scanID,
		)
		require.Error(t, err)
		require.Nil(t, result)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxs.ErrorKindTimeout, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
		require.Equal(t, 0, env.client.InFlight())
	})
}
