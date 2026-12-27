package pgxs_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// testGate — одноразовый «затвор» для детерминированной блокировки моков
// в тестах жизненного цикла. Release безопасно вызывать несколько раз
// (в том числе из t.Cleanup).
type testGate struct {
	once sync.Once
	ch   chan struct{}
}

func newTestGate() *testGate {
	return &testGate{ch: make(chan struct{})}
}

func (g *testGate) Release() {
	g.once.Do(func() { close(g.ch) })
}

func (g *testGate) Wait() {
	<-g.ch
}

func newTestGateWithCleanup(t *testing.T) *testGate {
	t.Helper()
	g := newTestGate()
	t.Cleanup(g.Release)
	return g
}

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %s", what)
	}
}

func waitState(t *testing.T, c *pgxs.Client, want pgxs.ClientState) {
	t.Helper()
	require.Eventually(t, func() bool {
		return c.State() == want
	}, 3*time.Second, time.Millisecond, "client state did not become %s", want)
}

func waitInFlight(t *testing.T, c *pgxs.Client, want int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return c.InFlight() == want
	}, 3*time.Second, time.Millisecond, "in-flight count did not become %d", want)
}

// requirePending проверяет, что операция ещё не завершилась. Используется
// после waitState(StateDraining), когда клиент уже точно ждёт in-flight.
func requirePending[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("operation completed while it was expected to wait; got %v", v)
	case <-time.After(50 * time.Millisecond):
	}
}

func startShutdown(t *testing.T, c *pgxs.Client) <-chan error {
	t.Helper()
	ch := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	go func() {
		ch <- c.Shutdown(ctx)
	}()
	return ch
}

// requireClientClosedOperations проверяет, что все публичные операции,
// начинающие новую работу с БД, отклоняются с ErrClientClosed и не доходят
// до пула/маппинга. Моки в clientMocks не имеют ожиданий на эти вызовы,
// поэтому любой неожиданный вызов привёл бы к падению теста.
func requireClientClosedOperations(t *testing.T, cm *clientMock, b *pgxs.Bucket) {
	t.Helper()

	_, err := cm.ResolveID(0)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = cm.ResolveKey(testPrehasher("user_key"))
	require.ErrorIs(t, err, pgxs.ErrClientClosed)

	_, err = b.Exec(t.Context(), `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)

	rows, err := b.Query(t.Context(), `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.Nil(t, rows)
	if rows != nil {
		rows.Close()
	}

	row := b.QueryRow(t.Context(), `SELECT 1`)
	require.NotNil(t, row)
	var n int
	require.ErrorIs(t, row.Scan(&n), pgxs.ErrClientClosed)

	br := b.SendBatch(t.Context(), &pgx.Batch{})
	require.NotNil(t, br)
	_, err = br.Exec()
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.ErrorIs(t, br.Close(), pgxs.ErrClientClosed)

	nilBr := b.SendBatch(t.Context(), nil)
	require.ErrorIs(t, nilBr.Close(), pgxs.ErrClientClosed)

	_, err = b.Begin(t.Context())
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = b.BeginTx(t.Context(), pgx.TxOptions{})
	require.ErrorIs(t, err, pgxs.ErrClientClosed)

	callbackCalled := false
	err = b.BeginFunc(t.Context(), func(pgx.Tx) error {
		callbackCalled = true
		return nil
	})
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.False(t, callbackCalled)

	_, err = cm.ExecBucket(t.Context(), 0, `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	rows, err = cm.QueryBucket(t.Context(), 0, `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.Nil(t, rows)
	if rows != nil {
		rows.Close()
	}
	row = cm.QueryRowBucket(t.Context(), 0, `SELECT 1`)
	require.ErrorIs(t, row.Scan(&n), pgxs.ErrClientClosed)
	br = cm.SendBatchBucket(t.Context(), 0, &pgx.Batch{})
	require.ErrorIs(t, br.Close(), pgxs.ErrClientClosed)
	_, err = cm.BeginBucket(t.Context(), 0)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = cm.BeginTxBucket(t.Context(), 0, pgx.TxOptions{})
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = cm.ExecPrehasher(t.Context(), testPrehasher("user_key"), `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	rows, err = cm.QueryPrehasher(t.Context(), testPrehasher("user_key"), `SELECT 1`)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.Nil(t, rows)
	if rows != nil {
		rows.Close()
	}
	row = cm.QueryRowPrehasher(t.Context(), testPrehasher("user_key"), `SELECT 1`)
	require.ErrorIs(t, row.Scan(&n), pgxs.ErrClientClosed)
	_, err = cm.BeginPrehasher(t.Context(), testPrehasher("user_key"))
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = cm.BeginTxPrehasher(t.Context(), testPrehasher("user_key"), pgx.TxOptions{})
	require.ErrorIs(t, err, pgxs.ErrClientClosed)

	buildCalled := false
	err = cm.RunBatch(t.Context(), "shard_1",
		func(*pgx.Batch) { buildCalled = true },
		func(pgx.BatchResults, int) error { return nil },
	)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.False(t, buildCalled)

	require.ErrorIs(t, cm.Ping(t.Context()), pgxs.ErrClientClosed)
}

func TestClientState_String(t *testing.T) {
	t.Parallel()

	require.Equal(t, "open", pgxs.StateOpen.String())
	require.Equal(t, "draining", pgxs.StateDraining.String())
	require.Equal(t, "closed", pgxs.StateClosed.String())
	require.Equal(t, "unknown", pgxs.ClientState(99).String())
}

func TestClient_LifecycleInitialState(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	require.Equal(t, pgxs.StateOpen, cm.State())
	require.Equal(t, 0, cm.InFlight())
}

func TestClient_ShutdownDrainsExec(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	b := resolveBucket(t, cm, 0)

	started := make(chan struct{})
	gate := newTestGateWithCleanup(t)
	cm.poolMock.EXPECT().
		Exec(mock.Anything, `UPDATE bucket_0.users SET name = $1`, mock.Anything).
		RunAndReturn(func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			close(started)
			gate.Wait()
			return pgconn.NewCommandTag("UPDATE 1"), nil
		}).
		Once()

	execCh := make(chan error, 1)
	go func() {
		_, err := b.Exec(t.Context(), `UPDATE {schema}.users SET name = $1`, "Alice")
		execCh <- err
	}()

	waitSignal(t, started, "Exec start")
	require.Equal(t, 1, cm.InFlight())

	var closeCalled atomic.Bool
	cm.wrapPoolMock.EXPECT().
		Close().
		RunAndReturn(func() { closeCalled.Store(true) }).
		Once()

	shutdownCh := startShutdown(t, cm.Client)
	waitState(t, cm.Client, pgxs.StateDraining)

	// Shutdown ждёт in-flight Exec и ещё не начал закрывать пулы.
	requirePending(t, shutdownCh)
	require.False(t, closeCalled.Load())
	require.Equal(t, 1, cm.InFlight())

	// Новые операции во время draining должны сразу отклоняться.
	requireClientClosedOperations(t, cm, b)

	gate.Release()
	require.NoError(t, <-execCh)
	require.NoError(t, <-shutdownCh)
	require.Equal(t, pgxs.StateClosed, cm.State())
	require.Equal(t, 0, cm.InFlight())
	require.True(t, closeCalled.Load())

	// После полного закрытия операции также отклоняются.
	requireClientClosedOperations(t, cm, b)
}

func TestClient_ShutdownDrainsQuery(t *testing.T) {
	t.Parallel()

	t.Run("waits until rows closed", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		rows := mocks.NewPgxRowsMock(t)
		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT id FROM bucket_0.users`).
			Return(rows, nil).
			Once()
		rows.EXPECT().Close().Return().Once()

		got, err := b.Query(t.Context(), `SELECT id FROM {schema}.users`)
		require.NoError(t, err)
		require.Equal(t, 1, cm.InFlight())

		var closeCalled atomic.Bool
		cm.wrapPoolMock.EXPECT().
			Close().
			RunAndReturn(func() { closeCalled.Store(true) }).
			Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)
		require.False(t, closeCalled.Load())
		require.Equal(t, 1, cm.InFlight())

		got.Close()
		require.Equal(t, 0, cm.InFlight())
		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.True(t, closeCalled.Load())
	})

	t.Run("exhausted rows release lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		rows := mocks.NewPgxRowsMock(t)
		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT id FROM bucket_0.users`).
			Return(rows, nil).
			Once()
		rows.EXPECT().Next().Return(false).Once()

		got, err := b.Query(t.Context(), `SELECT id FROM {schema}.users`)
		require.NoError(t, err)
		require.Equal(t, 1, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)

		require.False(t, got.Next())
		require.Equal(t, 0, cm.InFlight())

		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
	})

	t.Run("query error releases lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT 1`).
			Return(nil, assert.AnError).
			Once()

		rows, err := b.Query(t.Context(), `SELECT 1`)
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, rows)
		if rows != nil {
			rows.Close()
		}
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, cm.State())
	})

	t.Run("nil rows release lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			Query(mock.Anything, `SELECT 1`).
			Return(nil, nil).
			Once()

		rows, err := b.Query(t.Context(), `SELECT 1`)
		require.NoError(t, err)
		require.Nil(t, rows)
		if rows != nil {
			rows.Close()
		}
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})
}

func TestClient_ShutdownDrainsQueryRow(t *testing.T) {
	t.Parallel()

	t.Run("waits until Scan", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_0.users`).
			Return(cm.pgxRowMock).
			Once()
		cm.pgxRowMock.EXPECT().Scan(mock.Anything).Return(nil).Once()

		row := b.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		require.NotNil(t, row)
		require.Equal(t, 1, cm.InFlight())

		var closeCalled atomic.Bool
		cm.wrapPoolMock.EXPECT().
			Close().
			RunAndReturn(func() { closeCalled.Store(true) }).
			Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)
		require.False(t, closeCalled.Load())

		var name string
		require.NoError(t, row.Scan(&name))
		require.Equal(t, 0, cm.InFlight())

		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.True(t, closeCalled.Load())
	})

	t.Run("nil row releases lease immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			QueryRow(mock.Anything, `SELECT name FROM bucket_0.users`).
			Return(nil).
			Once()

		row := b.QueryRow(t.Context(), `SELECT name FROM {schema}.users`)
		require.Nil(t, row)
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})
}

func TestClient_ShutdownDrainsSendBatch(t *testing.T) {
	t.Parallel()

	t.Run("waits until Close", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		br := mocks.NewPgxBatchResultsMock(t)
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.Anything).
			Return(br).
			Once()
		br.EXPECT().Close().Return(nil).Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := b.SendBatch(t.Context(), batch)
		require.NotNil(t, got)
		require.Equal(t, 1, cm.InFlight())

		var closeCalled atomic.Bool
		cm.wrapPoolMock.EXPECT().
			Close().
			RunAndReturn(func() { closeCalled.Store(true) }).
			Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)
		require.False(t, closeCalled.Load())

		// Новый SendBatch во время draining отклоняется без обращения к пулу.
		rejected := b.SendBatch(t.Context(), batch)
		require.ErrorIs(t, rejected.Close(), pgxs.ErrClientClosed)

		require.NoError(t, got.Close())
		require.Equal(t, 0, cm.InFlight())

		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.True(t, closeCalled.Load())
	})

	t.Run("nil batch releases lease immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		got := b.SendBatch(t.Context(), nil)
		require.EqualError(t, got.Close(), "batch is nil")
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})

	t.Run("nil pool result releases lease immediately", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.Anything).
			Return(nil).
			Once()

		batch := &pgx.Batch{}
		batch.Queue(`SELECT 1`)
		got := b.SendBatch(t.Context(), batch)
		require.Nil(t, got)
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})
}

func TestClient_ShutdownDrainsTransaction(t *testing.T) {
	t.Parallel()

	t.Run("commit and nested savepoint release outer lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		tx, err := b.Begin(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, cm.InFlight())

		var closeCalled atomic.Bool
		cm.wrapPoolMock.EXPECT().
			Close().
			RunAndReturn(func() { closeCalled.Store(true) }).
			Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)
		require.False(t, closeCalled.Load())

		// Уже начатая транзакция продолжает работать во время draining.
		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE bucket_0.users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()
		_, err = tx.Exec(t.Context(), `UPDATE {schema}.users SET name = $1`, "Bob")
		require.NoError(t, err)

		// Новая транзакция через ранее полученный объект Bucket отклоняется.
		_, err = b.Begin(t.Context())
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		// Вложенная транзакция не увеличивает InFlight: её покрывает
		// lease внешней транзакции.
		sub := mocks.NewPgxTxMock(t)
		cm.pgxTxMock.EXPECT().Begin(mock.Anything).Return(sub, nil).Once()
		subTx, err := tx.Begin(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, cm.InFlight())

		sub.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, subTx.Commit(t.Context()))
		require.Equal(t, 1, cm.InFlight())
		requirePending(t, shutdownCh)

		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))
		require.Equal(t, 0, cm.InFlight())

		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.True(t, closeCalled.Load())
	})

	t.Run("rollback releases lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().BeginTx(mock.Anything, pgx.TxOptions{}).Return(cm.pgxTxMock, nil).Once()
		tx, err := b.BeginTx(t.Context(), pgx.TxOptions{})
		require.NoError(t, err)
		require.Equal(t, 1, cm.InFlight())

		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Rollback(t.Context()))
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, cm.State())
	})

	t.Run("begin error releases lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError).Once()
		_, err := b.Begin(t.Context())
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, cm.InFlight())

		cm.poolMock.EXPECT().BeginTx(mock.Anything, pgx.TxOptions{}).Return(nil, assert.AnError).Once()
		_, err = b.BeginTx(t.Context(), pgx.TxOptions{})
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, 0, cm.InFlight())
	})

	t.Run("callback tx releases lease on error and panic", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := resolveBucket(t, cm, 0)

		callbackErr := errors.New("callback failed")
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		err := b.BeginFunc(t.Context(), func(pgx.Tx) error { return callbackErr })
		require.ErrorIs(t, err, callbackErr)
		require.Equal(t, 0, cm.InFlight())

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil).Once()
		require.PanicsWithValue(t, "boom", func() {
			_ = b.BeginFunc(t.Context(), func(pgx.Tx) error {
				panic("boom")
			})
		})
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})
}

func TestClient_ShutdownDrainsRunBatch(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	buildStarted := make(chan struct{})
	buildGate := newTestGateWithCleanup(t)

	cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
	cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil).Once()
	cm.connMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock).Once()
	cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
	cm.connMock.EXPECT().Release().Once()

	batchCh := make(chan error, 1)
	go func() {
		batchCh <- cm.RunBatch(t.Context(), "shard_1",
			func(b *pgx.Batch) {
				close(buildStarted)
				buildGate.Wait()
				b.Queue(`SELECT 1`)
			},
			func(pgx.BatchResults, int) error { return nil },
		)
	}()

	waitSignal(t, buildStarted, "RunBatch build start")
	require.Equal(t, 1, cm.InFlight())

	var closeCalled atomic.Bool
	cm.wrapPoolMock.EXPECT().
		Close().
		RunAndReturn(func() { closeCalled.Store(true) }).
		Once()

	shutdownCh := startShutdown(t, cm.Client)
	waitState(t, cm.Client, pgxs.StateDraining)
	requirePending(t, shutdownCh)
	require.False(t, closeCalled.Load())

	buildCalled := false
	err := cm.RunBatch(t.Context(), "shard_1",
		func(*pgx.Batch) { buildCalled = true },
		func(pgx.BatchResults, int) error { return nil },
	)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.False(t, buildCalled)

	buildGate.Release()
	require.NoError(t, <-batchCh)
	require.Equal(t, 0, cm.InFlight())
	require.NoError(t, <-shutdownCh)
	require.Equal(t, pgxs.StateClosed, cm.State())
	require.True(t, closeCalled.Load())
}

func TestClient_RunBatchPanicInBuildReleasesLease(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)

	require.PanicsWithValue(t, "boom", func() {
		_ = cm.RunBatch(t.Context(), "shard_1",
			func(*pgx.Batch) { panic("boom") },
			func(pgx.BatchResults, int) error { return nil },
		)
	})
	require.Equal(t, 0, cm.InFlight())
	require.Equal(t, pgxs.StateOpen, cm.State())
}

func TestClient_ShutdownDrainsPing(t *testing.T) {
	t.Parallel()

	t.Run("waits until all shards finish", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		pool2 := mocks.NewPoolMock(t)
		started := make(chan struct{}, 2)
		gate := newTestGateWithCleanup(t)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleMaster).Return(pool2, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).RunAndReturn(func(context.Context) error {
			started <- struct{}{}
			gate.Wait()
			return nil
		}).Once()
		pool2.EXPECT().Ping(mock.Anything).RunAndReturn(func(context.Context) error {
			started <- struct{}{}
			gate.Wait()
			return nil
		}).Once()

		pingCh := make(chan error, 1)
		go func() {
			pingCh <- cm.Ping(t.Context())
		}()

		waitSignal(t, started, "first shard ping")
		waitSignal(t, started, "second shard ping")
		require.Equal(t, 1, cm.InFlight())

		var closeCalled atomic.Bool
		cm.wrapPoolMock.EXPECT().
			Close().
			RunAndReturn(func() { closeCalled.Store(true) }).
			Once()

		shutdownCh := startShutdown(t, cm.Client)
		waitState(t, cm.Client, pgxs.StateDraining)
		requirePending(t, shutdownCh)
		require.False(t, closeCalled.Load())

		require.ErrorIs(t, cm.Ping(t.Context()), pgxs.ErrClientClosed)

		gate.Release()
		require.NoError(t, <-pingCh)
		require.Equal(t, 0, cm.InFlight())
		require.NoError(t, <-shutdownCh)
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.True(t, closeCalled.Load())
	})

	t.Run("ping error releases lease", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		pool2 := mocks.NewPoolMock(t)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleMaster).Return(pool2, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(assert.AnError).Once()
		pool2.EXPECT().Ping(mock.Anything).Return(nil).Once()

		require.ErrorIs(t, cm.Ping(t.Context()), assert.AnError)
		require.Equal(t, 0, cm.InFlight())

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
	})
}

func TestClient_ShutdownTimeoutDuringDrain(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	b := resolveBucket(t, cm, 0)

	started := make(chan struct{})
	gate := newTestGateWithCleanup(t)
	cm.poolMock.EXPECT().
		Exec(mock.Anything, `SELECT 1`).
		RunAndReturn(func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			close(started)
			gate.Wait()
			return pgconn.NewCommandTag("SELECT 1"), nil
		}).
		Once()

	execCh := make(chan error, 1)
	go func() {
		_, err := b.Exec(t.Context(), `SELECT 1`)
		execCh <- err
	}()
	waitSignal(t, started, "Exec start")

	var closeCalled atomic.Bool
	cm.wrapPoolMock.EXPECT().
		Close().
		RunAndReturn(func() { closeCalled.Store(true) }).
		Once()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := cm.Shutdown(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	// Закрытие пулов запускается в фоновой горутине, поэтому даём ей
	// мгновение на выполнение wrapPool.Close.
	require.Eventually(t, closeCalled.Load, 3*time.Second, time.Millisecond)

	// Новые операции уже отклоняются, даже если in-flight Exec ещё не завершён.
	require.ErrorIs(t, cm.Ping(t.Context()), pgxs.ErrClientClosed)

	// Уже начатая операция не обрывается: она завершается штатно.
	gate.Release()
	require.NoError(t, <-execCh)
	waitState(t, cm.Client, pgxs.StateClosed)
	waitInFlight(t, cm.Client, 0)

	// Повторный Shutdown после завершения закрытия идемпотентен.
	require.NoError(t, cm.Shutdown(t.Context()))
}

func TestClient_ShutdownCanceledContextStartsClose(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	closeStarted := make(chan struct{})
	closeGate := newTestGateWithCleanup(t)
	cm.wrapPoolMock.EXPECT().Close().RunAndReturn(func() {
		close(closeStarted)
		closeGate.Wait()
	}).Once()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := cm.Shutdown(ctx)
	require.ErrorIs(t, err, context.Canceled)

	waitSignal(t, closeStarted, "wrapPool.Close start")
	require.Equal(t, pgxs.StateDraining, cm.State())

	closeGate.Release()
	waitState(t, cm.Client, pgxs.StateClosed)
	require.NoError(t, cm.Shutdown(t.Context()))
}

func TestClient_ShutdownTimeoutDuringClose(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	closeStarted := make(chan struct{})
	closeGate := newTestGateWithCleanup(t)
	cm.wrapPoolMock.EXPECT().Close().RunAndReturn(func() {
		close(closeStarted)
		closeGate.Wait()
	}).Once()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	shutdownCh := make(chan error, 1)
	go func() {
		shutdownCh <- cm.Shutdown(ctx)
	}()

	waitSignal(t, closeStarted, "wrapPool.Close start")
	waitState(t, cm.Client, pgxs.StateDraining)
	require.Equal(t, 0, cm.InFlight())

	err := <-shutdownCh
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, pgxs.StateDraining, cm.State())

	// Закрытие пулов продолжается в фоне и после таймаута Shutdown.
	closeGate.Release()
	waitState(t, cm.Client, pgxs.StateClosed)
	require.NoError(t, cm.Shutdown(t.Context()))
}

func TestClient_ConcurrentShutdown(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	closeStarted := make(chan struct{})
	closeGate := newTestGateWithCleanup(t)
	// Once гарантирует, что wrapPool.Close будет вызван ровно один раз,
	// а mock.AssertExpectations это проверит.
	cm.wrapPoolMock.EXPECT().Close().RunAndReturn(func() {
		close(closeStarted)
		closeGate.Wait()
	}).Once()

	const shutdowns = 8

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	shutdownErrs := make(chan error, shutdowns)
	var wg sync.WaitGroup
	for range shutdowns {
		wg.Go(func() {
			shutdownErrs <- cm.Shutdown(ctx)
		})
	}

	waitSignal(t, closeStarted, "wrapPool.Close start")
	waitState(t, cm.Client, pgxs.StateDraining)
	require.ErrorIs(t, cm.Ping(t.Context()), pgxs.ErrClientClosed)

	closeGate.Release()

	wg.Wait()
	for range shutdowns {
		require.NoError(t, <-shutdownErrs)
	}

	require.Equal(t, pgxs.StateClosed, cm.State())
	require.Equal(t, 0, cm.InFlight())
	require.NoError(t, cm.Shutdown(t.Context()))
}

func TestClient_ShutdownIdempotentAndClosedState(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)
	cm.wrapPoolMock.EXPECT().Close().Once()

	require.NoError(t, cm.Shutdown(t.Context()))
	require.Equal(t, pgxs.StateClosed, cm.State())

	// Повторный Shutdown не вызывает wrapPool.Close повторно.
	require.NoError(t, cm.Shutdown(t.Context()))
	require.Equal(t, pgxs.StateClosed, cm.State())
}

func TestWrapPool_CloseParallelAndFastFail(t *testing.T) {
	t.Parallel()

	pool1 := mocks.NewPoolMock(t)
	pool2 := mocks.NewPoolMock(t)
	pool1Started := make(chan struct{})
	pool1Gate := newTestGateWithCleanup(t)
	var pool2Closed atomic.Bool

	pool1.EXPECT().Close().RunAndReturn(func() {
		close(pool1Started)
		pool1Gate.Wait()
	}).Once()
	pool2.EXPECT().Close().RunAndReturn(func() {
		pool2Closed.Store(true)
	}).Once()

	wp := pgxs.NewWrapPoolForTest(map[string]pgxs.Pool{
		"shard_1": pool1,
		"shard_2": pool2,
	})

	closeDone := make(chan struct{})
	go func() {
		wp.Close()
		close(closeDone)
	}()

	waitSignal(t, pool1Started, "pool1 close start")

	// shard_2 закрывается параллельно, не дожидаясь shard_1.
	require.Eventually(t, pool2Closed.Load, 3*time.Second, time.Millisecond)

	// Пока закрытие shard_1 ещё идёт, менеджер уже закрыт для новых запросов.
	_, err := wp.GetPool("shard_1", pgxs.RoleMaster)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	_, err = wp.GetPool("shard_2", pgxs.RoleMaster)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.Empty(t, wp.Stats())

	pool1Gate.Release()
	waitSignal(t, closeDone, "wrapPool close done")

	// Повторный Close безопасен и не вызывает пулы повторно (Once в EXPECT).
	wp.Close()
	require.Nil(t, pgxs.WrapPoolPoolsForTest(wp))
	_, err = wp.GetPool("shard_1", pgxs.RoleMaster)
	require.ErrorIs(t, err, pgxs.ErrClientClosed)
	require.Empty(t, wp.Stats())
}
