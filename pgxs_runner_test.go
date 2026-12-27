package pgxs_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var _ pgxs.BatchRunner = (*fakeRunner)(nil)

func TestClient_RunBatch(t *testing.T) {
	t.Parallel()

	newBatch := func(b *pgx.Batch) {
		b.Queue(`SELECT * FROM {schema}.users WHERE id = $1`, 1)
	}

	t.Run("success with tx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `SELECT * FROM {schema}.users WHERE id = $1`
			})).
			Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Exec().Return(pgconn.NewCommandTag("SELECT 1"), nil).Once()
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 1, batchLen)
				_, err := br.Exec()
				return err
			})
		require.NoError(t, err)
	})

	t.Run("success without tx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(false)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().
			SendBatch(mock.Anything, mock.Anything).
			Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				require.Equal(t, 1, batchLen)
				return nil
			})
		require.NoError(t, err)
	})

	t.Run("get pool error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(nil, assert.AnError)

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("acquire error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(nil, assert.AnError)

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("begin tx error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("consume error rolls back and does not commit", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Exec().Return(pgconn.CommandTag{}, assert.AnError)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				_, err := br.Exec()
				return err
			})
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("rollback uses non-canceled context after callback cancels ctx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().
			Rollback(mock.MatchedBy(func(rbCtx context.Context) bool {
				return rbCtx.Err() == nil
			})).
			Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(ctx, "shard_1", newBatch,
			func(br pgx.BatchResults, batchLen int) error {
				cancel()
				return assert.AnError
			})
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("batch close error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(assert.AnError).Once()
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("commit error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.setBatchTx(true)

		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Acquire(mock.Anything).Return(cm.connMock, nil)
		cm.connMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().SendBatch(mock.Anything, mock.Anything).Return(cm.pgxBatchResultMock)
		cm.pgxBatchResultMock.EXPECT().Close().Return(nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(assert.AnError)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)
		cm.connMock.EXPECT().Release()

		err := cm.RunBatch(t.Context(), "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("context canceled", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := cm.RunBatch(ctx, "shard_1", newBatch, func(pgx.BatchResults, int) error { return nil })
		require.Error(t, err)
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("nil build and consume", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		require.Error(t, cm.RunBatch(t.Context(), "shard_1", nil, func(pgx.BatchResults, int) error { return nil }))
		require.Error(t, cm.RunBatch(t.Context(), "shard_1", newBatch, nil))
	})
}
