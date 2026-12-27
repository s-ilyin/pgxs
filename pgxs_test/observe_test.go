//go:build pgxs_integration

package pgxs_test

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

type observerEvent struct {
	info  pgxs.OperationInfo
	calls int
	err   error
}

// recordingObserver потокобезопасно записывает события Observer.
type recordingObserver struct {
	mu     sync.Mutex
	events []observerEvent
}

func (o *recordingObserver) StartOperation(ctx context.Context, info pgxs.OperationInfo) (context.Context, func(error)) {
	o.mu.Lock()
	idx := len(o.events)
	o.events = append(o.events, observerEvent{info: info})
	o.mu.Unlock()

	return ctx, func(err error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.events[idx].calls++
		if o.events[idx].calls == 1 {
			o.events[idx].err = err
		}
	}
}

func (o *recordingObserver) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

func (o *recordingObserver) snapshot() []observerEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]observerEvent(nil), o.events...)
}

func requireFinishedOnce(t *testing.T, events []observerEvent) {
	t.Helper()

	for _, e := range events {
		require.Equal(t, 1, e.calls, "finish must be called once for %+v", e.info)
	}
}

func TestObserver_Operations(t *testing.T) {
	obs := &recordingObserver{}
	env := newTestEnv(t, pgxs.WithObserver(obs))

	t.Run("bucket Exec success", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-exec-ok", 0, 1)[0]
		_, err := env.client.ExecBucket(t.Context(), 0, insertUserSQL,
			string(u.ID), u.Name, u.Age)
		require.NoError(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxs.OperationInfo{
			Operation: pgxs.OpExec,
			Shard:     "shard_1",
			Bucket:    0,
			Schema:    "bucket_0",
			Role:      pgxs.RoleMaster,
		}, events[0].info)
		require.NoError(t, events[0].err)
	})

	t.Run("bucket Exec error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		_, err := env.client.ExecBucket(t.Context(), 2, `THIS IS INVALID SQL`)
		require.Error(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxs.OperationInfo{
			Operation: pgxs.OpExec,
			Shard:     "shard_2",
			Bucket:    2,
			Schema:    "bucket_2",
			Role:      pgxs.RoleMaster,
		}, events[0].info)
		require.Error(t, events[0].err)
		require.Equal(t, "42601", pgxs.SQLState(events[0].err))
	})

	t.Run("bucket QueryRow success and no rows", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-query-row", 1, 1)[0]
		env.insert(t, 1, u)

		var (
			rawID string
			got   testUser
		)
		err := env.client.QueryRowBucket(t.Context(), 1, selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)

		missing := usersForBucket("obs-query-row-missing", 1, 1)[0].ID
		var id string
		err = env.client.QueryRowBucket(t.Context(), 1, selectUserSQL, string(missing)).
			Scan(&id)
		require.ErrorIs(t, err, pgx.ErrNoRows)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxs.OpQueryRow, e.info.Operation)
			require.Equal(t, "shard_1", e.info.Shard)
			require.Equal(t, pgxs.BucketID(1), e.info.Bucket)
			require.Equal(t, "bucket_1", e.info.Schema)
			require.Equal(t, pgxs.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.ErrorIs(t, events[1].err, pgx.ErrNoRows)
	})

	t.Run("bucket Query success and error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-query", 2, 1)[0]
		env.insert(t, 2, u)

		rows, err := env.client.QueryBucket(t.Context(), 2, selectAllUsersSQL)
		require.NoError(t, err)
		require.Equal(t, []testUser{u}, scanTestUsers(t, rows))

		errRows, err := env.client.QueryBucket(t.Context(), 2,
			`SELECT * FROM {schema}.missing_table`)
		require.Error(t, err)
		if errRows != nil {
			errRows.Close()
		}

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxs.OpQuery, e.info.Operation)
			require.Equal(t, "shard_2", e.info.Shard)
			require.Equal(t, pgxs.BucketID(2), e.info.Bucket)
			require.Equal(t, "bucket_2", e.info.Schema)
			require.Equal(t, pgxs.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.Error(t, events[1].err)
		require.Equal(t, "42P01", pgxs.SQLState(events[1].err))
	})

	t.Run("transaction begin exec commit", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-tx-commit", 0, 1)[0]
		tx, err := env.client.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		events := obs.snapshot()
		wantOps := []pgxs.Operation{pgxs.OpBegin, pgxs.OpExec, pgxs.OpCommit}
		require.Len(t, events, len(wantOps))
		requireFinishedOnce(t, events)
		for i, e := range events {
			require.Equal(t, wantOps[i], e.info.Operation)
			require.Equal(t, "shard_1", e.info.Shard)
			require.Equal(t, pgxs.BucketID(0), e.info.Bucket)
			require.Equal(t, "bucket_0", e.info.Schema)
			require.Equal(t, pgxs.RoleMaster, e.info.Role)
			require.NoError(t, e.err)
		}
	})

	t.Run("transaction rollback", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		tx, err := env.client.BeginBucket(t.Context(), 1)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(t.Context()))

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxs.OpBegin, events[0].info.Operation)
		require.Equal(t, pgxs.OpRollback, events[1].info.Operation)
		require.Equal(t, pgxs.BucketID(1), events[1].info.Bucket)
		require.NoError(t, events[0].err)
		require.NoError(t, events[1].err)
	})

	t.Run("bucket SendBatch success and error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-send-batch", 3, 1)[0]
		batch := &pgx.Batch{}
		batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		br := env.client.SendBatchBucket(t.Context(), 3, batch)
		_, err := br.Exec()
		require.NoError(t, err)
		require.NoError(t, br.Close())

		// Повторная вставка того же id в новом батче завершится ошибкой 23505.
		batchDup := &pgx.Batch{}
		batchDup.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		brDup := env.client.SendBatchBucket(t.Context(), 3, batchDup)
		_, err = brDup.Exec()
		require.Error(t, err)
		_ = brDup.Close()

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)
		for _, e := range events {
			require.Equal(t, pgxs.OpSendBatch, e.info.Operation)
			require.Equal(t, "shard_2", e.info.Shard)
			require.Equal(t, pgxs.BucketID(3), e.info.Bucket)
			require.Equal(t, "bucket_3", e.info.Schema)
			require.Equal(t, pgxs.RoleMaster, e.info.Role)
		}
		require.NoError(t, events[0].err)
		require.Equal(t, "23505", pgxs.SQLState(events[1].err))
	})

	t.Run("bulk Exec success", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		s1Users := usersForBucket("obs-bulk-s1", 0, 2)
		s2Users := usersForBucket("obs-bulk-s2", 2, 1)
		users := append(append([]testUser{}, s1Users...), s2Users...)

		result, err := pgxs.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.Equal(t, 3, result.Total)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[string]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.Shard] = e
		}

		e1 := byShard["shard_1"]
		require.Equal(t, pgxs.OpBatch, e1.info.Operation)
		require.Equal(t, pgxs.RoleMaster, e1.info.Role)
		require.Equal(t, 2, e1.info.BatchSize)
		require.Zero(t, e1.info.Bucket)
		require.Empty(t, e1.info.Schema)
		require.NoError(t, e1.err)

		e2 := byShard["shard_2"]
		require.Equal(t, pgxs.OpBatch, e2.info.Operation)
		require.Equal(t, pgxs.RoleMaster, e2.info.Role)
		require.Equal(t, 1, e2.info.BatchSize)
		require.NoError(t, e2.err)
	})

	t.Run("bulk Exec error", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		users := append(
			usersForBucket("obs-bulk-err-s1", 0, 1),
			usersForBucket("obs-bulk-err-s2", 2, 1)...,
		)

		_, err := pgxs.Exec(t.Context(), env.client, users, testUserPrehash,
			func(bucket pgxs.BucketID, u testUser) (string, []any) {
				if bucket == 2 {
					return `THIS IS INVALID SQL`, nil
				}
				return insertUserQuery(bucket, u)
			},
		)
		require.Error(t, err)

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[string]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.Shard] = e
		}
		require.NoError(t, byShard["shard_1"].err)
		require.Error(t, byShard["shard_2"].err)
		require.Equal(t, "42601", pgxs.SQLState(byShard["shard_2"].err))
	})

	t.Run("Ping", func(t *testing.T) {
		obs.reset()

		require.NoError(t, env.client.Ping(t.Context()))

		events := obs.snapshot()
		require.Len(t, events, 2)
		requireFinishedOnce(t, events)

		byShard := make(map[string]observerEvent, len(events))
		for _, e := range events {
			byShard[e.info.Shard] = e
		}
		for _, shard := range []string{"shard_1", "shard_2"} {
			e := byShard[shard]
			require.Equal(t, pgxs.OpPing, e.info.Operation)
			require.Equal(t, shard, e.info.Shard)
			require.Equal(t, pgxs.RoleMaster, e.info.Role)
			require.Zero(t, e.info.Bucket)
			require.Empty(t, e.info.Schema)
			require.NoError(t, e.err)
		}
	})

	t.Run("role view fills role", func(t *testing.T) {
		env.reset(t)
		obs.reset()

		u := usersForBucket("obs-role", 1, 1)[0]
		env.insert(t, 1, u)

		roleDB, err := env.client.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)

		var (
			rawID string
			got   testUser
		)
		err = roleDB.QueryRowPrehasher(t.Context(), u.ID, selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)

		events := obs.snapshot()
		require.Len(t, events, 1)
		requireFinishedOnce(t, events)
		require.Equal(t, pgxs.OpQueryRow, events[0].info.Operation)
		require.Equal(t, "shard_1", events[0].info.Shard)
		require.Equal(t, pgxs.BucketID(1), events[0].info.Bucket)
		require.Equal(t, "bucket_1", events[0].info.Schema)
		require.Equal(t, pgxs.RoleAsync, events[0].info.Role)
		require.NoError(t, events[0].err)
	})
}
