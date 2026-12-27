package pgxs_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type observedEvent struct {
	info     pgxs.OperationInfo
	err      error
	finishes int
}

type testObserver struct {
	mu      sync.Mutex
	events  []*observedEvent
	onStart func(context.Context, pgxs.OperationInfo) context.Context
}

func (o *testObserver) StartOperation(ctx context.Context, info pgxs.OperationInfo) (context.Context, func(error)) {
	ev := &observedEvent{info: info}
	o.mu.Lock()
	o.events = append(o.events, ev)
	o.mu.Unlock()

	if o.onStart != nil {
		ctx = o.onStart(ctx, info)
	}

	return ctx, func(err error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		ev.err = err
		ev.finishes++
	}
}

func (o *testObserver) snapshot() []observedEvent {
	o.mu.Lock()
	defer o.mu.Unlock()

	res := make([]observedEvent, len(o.events))
	for i, ev := range o.events {
		res[i] = *ev
	}
	return res
}

func (o *testObserver) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

func resolveBucket(t *testing.T, cm *clientMock, id pgxs.BucketID) *pgxs.Bucket {
	t.Helper()

	cm.mappingMock.EXPECT().GetShard(id).Return("shard_1", nil).Once()
	cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()

	b, err := cm.ResolveID(id)
	require.NoError(t, err)
	return b
}

func newObservedWrapTx(t *testing.T, cm *clientMock, o *testObserver) pgx.Tx {
	t.Helper()

	pgxs.WithObserver(o)(cm.Client)
	b := resolveBucket(t, cm, 0)
	cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()

	tx, err := b.Begin(t.Context())
	require.NoError(t, err)
	o.reset()
	return tx
}

type observeCtxKey struct{}

func TestObserver_BucketOperations(t *testing.T) {
	t.Parallel()

	t.Run("Exec success emits operation info and finishes once", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		b := resolveBucket(t, cm, 1)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO bucket_1.users (name) VALUES ($1)`, mock.Anything).
			Return(pgconn.NewCommandTag("INSERT 1"), nil).
			Once()

		tag, err := b.Exec(t.Context(), `INSERT INTO {schema}.users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OperationInfo{
			Operation: pgxs.OpExec,
			Shard:     "shard_1",
			Bucket:    1,
			Schema:    "bucket_1",
			Role:      pgxs.RoleMaster,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Exec error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		b := resolveBucket(t, cm, 0)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, mock.Anything, mock.Anything).
			Return(pgconn.CommandTag{}, assert.AnError).
			Once()

		_, err := b.Exec(t.Context(), `DELETE FROM {schema}.users WHERE id = $1`, 1)
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Query success and error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 2)

		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM bucket_2.users WHERE id = $1`, mock.Anything).
			Return(rows, nil).
			Once()

		got, err := b.Query(t.Context(), `SELECT * FROM {schema}.users WHERE id = $1`, 1)
		require.NoError(t, err)
		// Результат обёрнут в leasedRows, чтобы удерживать lifecycle-lease
		// до исчерпания строк или Close.
		require.NotSame(t, rows, got)
		require.NotNil(t, got)
		got.Close()

		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM bucket_2.users WHERE id = $1`, mock.Anything).
			Return(nil, assert.AnError).
			Once()

		errRows, err := b.Query(t.Context(), `SELECT * FROM {schema}.users WHERE id = $1`, 1)
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, errRows)
		if errRows != nil {
			errRows.Close()
		}

		events := o.snapshot()
		require.Len(t, events, 2)
		require.Equal(t, pgxs.OpQuery, events[0].info.Operation)
		require.Equal(t, "bucket_2", events[0].info.Schema)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
		require.ErrorIs(t, events[1].err, assert.AnError)
		require.Equal(t, 1, events[1].finishes)
	})

	t.Run("QueryRow finishes on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 3)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_3.users`).
			Return(cm.pgxRowMock).
			Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Times(2)

		row := b.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		require.NotNil(t, row)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpQueryRow, events[0].info.Operation)
		require.Equal(t, "shard_1", events[0].info.Shard)
		require.Equal(t, 0, events[0].finishes)

		var name string
		err := row.Scan(&name)
		require.ErrorIs(t, err, assert.AnError)
		err = row.Scan(&name)
		require.ErrorIs(t, err, assert.AnError)

		events = o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("QueryRow success finishes on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_0.users`).
			Return(cm.pgxRowMock).
			Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(nil).Once()

		row := b.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		var name string
		require.NoError(t, row.Scan(&name))

		events := o.snapshot()
		require.Len(t, events, 1)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("QueryRow nil row finishes immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_0.users`).
			Return(nil).
			Once()

		row := b.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		require.Nil(t, row)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch finishes on Close and records Exec error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 1)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(batch *pgx.Batch) bool {
				return batch.Len() == 1 && batch.QueuedQueries[0].SQL == `DELETE FROM bucket_1.users`
			})).
			Return(br).
			Once()
		br.EXPECT().Exec().Return(pgconn.CommandTag{}, assert.AnError).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`DELETE FROM {schema}.users`)
		got := b.SendBatch(t.Context(), batch)
		require.NotNil(t, got)
		require.NotSame(t, br, got)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpSendBatch, events[0].info.Operation)
		require.Equal(t, 0, events[0].finishes)

		_, err := got.Exec()
		require.ErrorIs(t, err, assert.AnError)
		events = o.snapshot()
		require.Equal(t, 0, events[0].finishes)

		require.NoError(t, got.Close())
		events = o.snapshot()
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch Close error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.poolMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(br).Once()
		br.EXPECT().Close().Return(assert.AnError).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := b.SendBatch(t.Context(), batch)
		require.ErrorIs(t, got.Close(), assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch records Query and QueryRow errors until Close", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		br := mocks.NewPgxBatchResultsMock(t)
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.poolMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(br).Once()
		br.EXPECT().Query().Return(rows, nil).Once()
		br.EXPECT().QueryRow().Return(cm.pgxRowMock).Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := b.SendBatch(t.Context(), batch)

		gotRows, err := got.Query()
		require.NoError(t, err)
		require.Same(t, rows, gotRows)
		gotRows.Close()

		row := got.QueryRow()
		require.NotNil(t, row)
		var id string
		require.ErrorIs(t, row.Scan(&id), assert.AnError)

		require.NoError(t, got.Close())
		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch nil batch emits error and does not call pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		got := b.SendBatch(t.Context(), nil)
		require.Error(t, got.Close())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpSendBatch, events[0].info.Operation)
		require.Error(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch nil result from pool finishes immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(nil).Once()
		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)

		got := b.SendBatch(t.Context(), batch)
		require.Nil(t, got)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Begin and BeginTx emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		tx, err := b.Begin(t.Context())
		require.NoError(t, err)
		require.NotNil(t, tx)

		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil).Once()
		tx, err = b.BeginTx(t.Context(), opts)
		require.NoError(t, err)
		require.NotNil(t, tx)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError).Once()
		_, err = b.Begin(t.Context())
		require.ErrorIs(t, err, assert.AnError)

		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(nil, assert.AnError).Once()
		_, err = b.BeginTx(t.Context(), opts)
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 4)
		for i, wantOp := range []pgxs.Operation{pgxs.OpBegin, pgxs.OpBeginTx, pgxs.OpBegin, pgxs.OpBeginTx} {
			require.Equal(t, wantOp, events[i].info.Operation)
			require.Equal(t, "shard_1", events[i].info.Shard)
			require.Equal(t, pgxs.BucketID(0), events[i].info.Bucket)
			require.Equal(t, "bucket_0", events[i].info.Schema)
			require.Equal(t, 1, events[i].finishes)
		}
		require.NoError(t, events[0].err)
		require.NoError(t, events[1].err)
		require.ErrorIs(t, events[2].err, assert.AnError)
		require.ErrorIs(t, events[3].err, assert.AnError)
	})

	t.Run("observer context is passed to pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{
			onStart: func(ctx context.Context, _ pgxs.OperationInfo) context.Context {
				return context.WithValue(ctx, observeCtxKey{}, "observed")
			},
		}
		pgxs.WithObserver(o)(cm.Client)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			Exec(
				mock.MatchedBy(func(ctx context.Context) bool {
					return ctx.Value(observeCtxKey{}) == "observed"
				}),
				`DELETE FROM bucket_0.users WHERE id = $1`,
				mock.Anything,
			).
			Return(pgconn.NewCommandTag("DELETE 1"), nil).
			Once()

		_, err := b.Exec(t.Context(), `DELETE FROM {schema}.users WHERE id = $1`, 1)
		require.NoError(t, err)
		require.NoError(t, o.snapshot()[0].err)
	})

	t.Run("ObserverFunc adapter and nil returned values are supported", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		calls := 0
		observer := pgxs.ObserverFunc(func(ctx context.Context, info pgxs.OperationInfo) (context.Context, func(error)) {
			calls++
			require.Equal(t, pgxs.OpExec, info.Operation)
			return nil, nil
		})
		pgxs.WithObserver(observer)(cm.Client)
		b := resolveBucket(t, cm, 0)

		origCtx := t.Context()
		cm.poolMock.EXPECT().
			Exec(origCtx, `DELETE FROM bucket_0.users WHERE id = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("DELETE 1"), nil).
			Once()

		_, err := b.Exec(origCtx, `DELETE FROM {schema}.users WHERE id = $1`, 1)
		require.NoError(t, err)
		require.Equal(t, 1, calls)
	})
}

func TestObserver_WrapTxOperations(t *testing.T) {
	t.Parallel()

	t.Run("Exec and Query emit operations with bucket info", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE bucket_0.users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()
		rows := mocks.NewPgxRowsMock(t)
		rows.EXPECT().Close().Return().Once()
		cm.pgxTxMock.EXPECT().
			Query(mock.Anything, `SELECT * FROM bucket_0.users WHERE id = $1`, mock.Anything).
			Return(rows, nil).
			Once()

		_, err := tx.Exec(t.Context(), `UPDATE {schema}.users SET name = $1`, "Bob")
		require.NoError(t, err)
		gotRows, err := tx.Query(t.Context(), `SELECT * FROM {schema}.users WHERE id = $1`, 1)
		require.NoError(t, err)
		require.Same(t, rows, gotRows)
		gotRows.Close()

		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE bucket_0.users SET name = $1`, mock.Anything).
			Return(pgconn.CommandTag{}, assert.AnError).
			Once()
		_, err = tx.Exec(t.Context(), `UPDATE {schema}.users SET name = $1`, "Bob")
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 3)
		for _, ev := range events {
			require.Equal(t, "shard_1", ev.info.Shard)
			require.Equal(t, pgxs.BucketID(0), ev.info.Bucket)
			require.Equal(t, "bucket_0", ev.info.Schema)
			require.Equal(t, 1, ev.finishes)
		}
		require.Equal(t, pgxs.OpExec, events[0].info.Operation)
		require.NoError(t, events[0].err)
		require.Equal(t, pgxs.OpQuery, events[1].info.Operation)
		require.NoError(t, events[1].err)
		require.Equal(t, pgxs.OpExec, events[2].info.Operation)
		require.ErrorIs(t, events[2].err, assert.AnError)
	})

	t.Run("QueryRow finishes on Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_0.users`).
			Return(cm.pgxRowMock).
			Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(assert.AnError).Once()

		row := tx.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		require.Len(t, o.snapshot(), 1)
		require.Equal(t, 0, o.snapshot()[0].finishes)

		var name string
		require.ErrorIs(t, row.Scan(&name), assert.AnError)
		events := o.snapshot()
		require.Equal(t, pgxs.OpQueryRow, events[0].info.Operation)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("Commit Rollback and nested Begin emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))

		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(assert.AnError).Once()
		require.ErrorIs(t, tx.Rollback(t.Context()), assert.AnError)

		sub := mocks.NewPgxTxMock(t)
		cm.pgxTxMock.EXPECT().Begin(mock.Anything).Return(sub, nil).Once()
		_, err := tx.Begin(t.Context())
		require.NoError(t, err)

		events := o.snapshot()
		require.Len(t, events, 3)
		require.Equal(t, pgxs.OpCommit, events[0].info.Operation)
		require.NoError(t, events[0].err)
		require.Equal(t, pgxs.OpRollback, events[1].info.Operation)
		require.ErrorIs(t, events[1].err, assert.AnError)
		require.Equal(t, pgxs.OpBegin, events[2].info.Operation)
		require.NoError(t, events[2].err)
		for _, ev := range events {
			require.Equal(t, "shard_1", ev.info.Shard)
			require.Equal(t, pgxs.BucketID(0), ev.info.Bucket)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("Prepare and CopyFrom emit operations", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		cm.pgxTxMock.EXPECT().
			Prepare(mock.Anything, "stmt1", `SELECT * FROM bucket_0.users`).
			Return(&pgconn.StatementDescription{Name: "stmt1"}, nil).
			Once()
		desc, err := tx.Prepare(t.Context(), "stmt1", `SELECT * FROM {schema}.users`)
		require.NoError(t, err)
		require.Equal(t, "stmt1", desc.Name)

		cm.pgxTxMock.EXPECT().
			CopyFrom(
				mock.Anything,
				mock.MatchedBy(func(id pgx.Identifier) bool {
					return len(id) == 2 && id[0] == "bucket_0" && id[1] == "users"
				}),
				mock.Anything,
				mock.Anything,
			).
			Return(int64(2), nil).
			Once()
		n, err := tx.CopyFrom(t.Context(), pgx.Identifier{"{schema}", "users"}, []string{"id"}, nil)
		require.NoError(t, err)
		require.Equal(t, int64(2), n)

		events := o.snapshot()
		require.Len(t, events, 2)
		require.Equal(t, pgxs.OpPrepare, events[0].info.Operation)
		require.NoError(t, events[0].err)
		require.Equal(t, pgxs.OpCopyFrom, events[1].info.Operation)
		require.NoError(t, events[1].err)
	})

	t.Run("SendBatch wraps results and finishes on Close", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.pgxTxMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(batch *pgx.Batch) bool {
				return batch.Len() == 1 && batch.QueuedQueries[0].SQL == `SELECT * FROM bucket_0.users`
			})).
			Return(br).
			Once()
		br.EXPECT().Exec().Return(pgconn.NewCommandTag("SELECT 1"), nil).Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT * FROM {schema}.users`)
		got := tx.SendBatch(t.Context(), batch)
		require.NotSame(t, br, got)

		_, err := got.Exec()
		require.NoError(t, err)
		require.NoError(t, got.Close())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpSendBatch, events[0].info.Operation)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("SendBatch nil batch emits error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		tx := newObservedWrapTx(t, cm, o)

		got := tx.SendBatch(t.Context(), nil)
		require.Error(t, got.Close())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpSendBatch, events[0].info.Operation)
		require.Error(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})
}

func TestObserver_RunBatch(t *testing.T) {
	t.Parallel()

	newBatch := func(b *pgx.Batch) {
		b.Queue(`SELECT * FROM {schema}.users WHERE id = $1`, 1)
	}

	t.Run("success with tx emits one batch operation", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil).Once()
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock).Once()
		cm.pgxBatchResultMock.EXPECT().Exec().Return(pgconn.NewCommandTag("SELECT 1"), nil).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		cm.connMock.EXPECT().Release().Once()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				_, err := br.Exec()
				return err
			})
		require.NoError(t, err)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OperationInfo{
			Operation: pgxs.OpBatch,
			Shard:     "shard_1",
			Role:      pgxs.RoleMaster,
			BatchSize: 1,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("consume error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil).Once()
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock).Once()
		cm.pgxBatchResultMock.EXPECT().Exec().Return(pgconn.CommandTag{}, assert.AnError).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		cm.connMock.EXPECT().Release().Once()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				_, err := br.Exec()
				return err
			})
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("commit error is passed to finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil).Once()
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(assert.AnError).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		cm.connMock.EXPECT().Release().Once()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("pool error is observed with batch size", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(nil, assert.AnError).Once()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.ErrorIs(t, err, assert.AnError)

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OpBatch, events[0].info.Operation)
		require.Equal(t, "shard_1", events[0].info.Shard)
		require.Equal(t, 1, events[0].info.BatchSize)
		require.ErrorIs(t, events[0].err, assert.AnError)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("observed context is passed through RunBatch", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{
			onStart: func(ctx context.Context, _ pgxs.OperationInfo) context.Context {
				return context.WithValue(ctx, observeCtxKey{}, "observed")
			},
		}
		pgxs.WithObserver(o)(cm.Client)
		cm.setBatchTx(false)

		hasValue := mock.MatchedBy(func(ctx context.Context) bool {
			return ctx.Value(observeCtxKey{}) == "observed"
		})
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Acquire(hasValue).Return(cm.connMock, nil).Once()
		cm.connMock.EXPECT().SendBatch(hasValue, mock.Anything).Return(cm.pgxBatchResultMock).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.connMock.EXPECT().Release().Once()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(pgx.BatchResults, int) error { return nil })
		require.NoError(t, err)
		require.NoError(t, o.snapshot()[0].err)
	})

	t.Run("panic in consume is reported and repanicked", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil).Once()
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		cm.connMock.EXPECT().Release().Once()

		require.PanicsWithValue(t, "boom", func() {
			_ = cm.RunBatch(t.Context(), "shard_1", newBatch,
				func(pgx.BatchResults, int) error { panic("boom") })
		})

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Error(t, events[0].err)
		require.Contains(t, events[0].err.Error(), "panic in batch")
		require.Equal(t, 1, events[0].finishes)
	})
}

func TestClient_Ping(t *testing.T) {
	t.Parallel()

	t.Run("success observes each shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		pool2 := mocks.NewPoolMock(t)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleMaster).Return(pool2, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(nil).Once()
		pool2.EXPECT().Ping(mock.Anything).Return(nil).Once()

		require.NoError(t, cm.Ping(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 2)
		byShard := make(map[string]observedEvent, len(events))
		for _, ev := range events {
			byShard[ev.info.Shard] = ev
		}
		for _, shard := range []string{"shard_1", "shard_2"} {
			ev, ok := byShard[shard]
			require.True(t, ok)
			require.Equal(t, pgxs.OpPing, ev.info.Operation)
			require.NoError(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("pool and ping errors are joined and observed per shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		pingErr := errors.New("shard_1 ping failed")
		poolErr := errors.New("shard_2 pool missing")
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleMaster).Return(nil, poolErr).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(pingErr).Once()

		err := cm.Ping(t.Context())
		require.Error(t, err)
		require.ErrorIs(t, err, pingErr)
		require.ErrorIs(t, err, poolErr)
		require.Contains(t, err.Error(), "shard_1")
		require.Contains(t, err.Error(), "shard_2")

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		shards := multi.Shards()
		require.Len(t, shards, 2)
		require.ErrorIs(t, shards["shard_1"], pingErr)
		require.ErrorIs(t, shards["shard_2"], poolErr)

		events := o.snapshot()
		require.Len(t, events, 2)
		byShard := make(map[string]observedEvent, len(events))
		for _, ev := range events {
			byShard[ev.info.Shard] = ev
		}
		require.ErrorIs(t, byShard["shard_1"].err, pingErr)
		require.ErrorIs(t, byShard["shard_2"].err, poolErr)
		require.Equal(t, 1, byShard["shard_1"].finishes)
		require.Equal(t, 1, byShard["shard_2"].finishes)
	})

	t.Run("observer error does not cancel other shards", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		pool2 := mocks.NewPoolMock(t)
		pingErr := errors.New("ping failed")
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleMaster).Return(pool2, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(pingErr).Once()
		pool2.EXPECT().Ping(mock.Anything).Return(nil).Once()

		err := cm.Ping(t.Context())
		require.ErrorIs(t, err, pingErr)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Shards(), 1)
		require.ErrorIs(t, multi.Shards()["shard_1"], pingErr)

		events := o.snapshot()
		require.Len(t, events, 2)
		for _, ev := range events {
			require.Equal(t, pgxs.OpPing, ev.info.Operation)
			require.Equal(t, 1, ev.finishes)
		}
	})
}
