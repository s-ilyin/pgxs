package pgxs_test

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func mustBucket(t *testing.T, cm *clientMock, id pgxs.BucketID) *pgxs.Bucket {
	t.Helper()

	cm.mappingMock.EXPECT().GetShard(id).Return("shard_1", nil)
	cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)

	b, err := cm.ResolveID(id)
	require.NoError(t, err)
	return b
}

func TestBucket_BeginFunc(t *testing.T) {
	t.Parallel()

	t.Run("commits on success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO bucket_0.users (name) VALUES ($1)`, []any{"Alice"}).
			Return(pgconn.NewCommandTag("INSERT 1"), nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		called := false
		err := b.BeginFunc(t.Context(), func(tx pgx.Tx) error {
			called = true
			_, err := tx.Exec(t.Context(), `INSERT INTO {schema}.users (name) VALUES ($1)`, "Alice")
			return err
		})
		require.NoError(t, err)
		require.True(t, called)
	})

	t.Run("rolls back on callback error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		callbackErr := errors.New("callback failed")
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)

		err := b.BeginFunc(t.Context(), func(pgx.Tx) error {
			return callbackErr
		})
		require.ErrorIs(t, err, callbackErr)
	})

	t.Run("joins rollback error with callback error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		callbackErr := errors.New("callback failed")
		rollbackErr := errors.New("rollback failed")
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(rollbackErr)

		err := b.BeginFunc(t.Context(), func(pgx.Tx) error {
			return callbackErr
		})
		require.ErrorIs(t, err, callbackErr)
		require.ErrorIs(t, err, rollbackErr)
	})

	t.Run("returns begin error without calling callback", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(nil, assert.AnError)

		called := false
		err := b.BeginFunc(t.Context(), func(pgx.Tx) error {
			called = true
			return nil
		})
		require.ErrorIs(t, err, assert.AnError)
		require.False(t, called)
	})

	t.Run("returns commit error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(assert.AnError)

		err := b.BeginFunc(t.Context(), func(pgx.Tx) error { return nil })
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("rolls back and repanics on panic", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)

		require.PanicsWithValue(t, "boom", func() {
			_ = b.BeginFunc(t.Context(), func(pgx.Tx) error {
				panic("boom")
			})
		})
	})

	t.Run("rejects nil callback", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		err := b.BeginFunc(t.Context(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "func tx is nil")
	})
}

func TestBucket_BeginTxFunc(t *testing.T) {
	t.Parallel()

	t.Run("commits with options", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		opts := pgx.TxOptions{IsoLevel: pgx.Serializable, AccessMode: pgx.ReadOnly}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		called := false
		err := b.BeginTxFunc(t.Context(), opts, func(tx pgx.Tx) error {
			called = true
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
		require.True(t, called)
	})

	t.Run("rolls back on callback error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead}
		callbackErr := errors.New("callback failed")
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Rollback(mock.Anything).Return(nil)

		err := b.BeginTxFunc(t.Context(), opts, func(pgx.Tx) error {
			return callbackErr
		})
		require.ErrorIs(t, err, callbackErr)
	})

	t.Run("returns begin error without calling callback", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		b := mustBucket(t, cm, 0)

		opts := pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(nil, assert.AnError)

		called := false
		err := b.BeginTxFunc(t.Context(), opts, func(pgx.Tx) error {
			called = true
			return nil
		})
		require.ErrorIs(t, err, assert.AnError)
		require.False(t, called)
	})
}

func TestClient_BeginFuncs(t *testing.T) {
	t.Parallel()

	t.Run("BeginBucketFunc commits", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(1)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		called := false
		err := cm.BeginBucketFunc(t.Context(), 1, func(tx pgx.Tx) error {
			called = true
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
		require.True(t, called)
	})

	t.Run("BeginTxBucketFunc commits with options", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(1)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		err := cm.BeginTxBucketFunc(t.Context(), 1, opts, func(tx pgx.Tx) error {
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("BeginPrehasherFunc commits", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")
		bucketID := pgxs.BucketIdFromHash(key.Prehash(), cm.config.Buckets)
		cm.mappingMock.EXPECT().GetShard(bucketID).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		called := false
		err := cm.BeginPrehasherFunc(t.Context(), key, func(tx pgx.Tx) error {
			called = true
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
		require.True(t, called)
	})

	t.Run("BeginTxPrehasherFunc commits with options", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")
		bucketID := pgxs.BucketIdFromHash(key.Prehash(), cm.config.Buckets)
		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}
		cm.mappingMock.EXPECT().GetShard(bucketID).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil)

		err := cm.BeginTxPrehasherFunc(t.Context(), key, opts, func(tx pgx.Tx) error {
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("returns bucket resolution error without calling callback", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(2)).Return("", assert.AnError)

		called := false
		err := cm.BeginBucketFunc(t.Context(), 2, func(pgx.Tx) error {
			called = true
			return nil
		})
		require.ErrorIs(t, err, assert.AnError)
		require.False(t, called)
	})

	t.Run("nil key error without calling callback", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		called := false
		err := cm.BeginPrehasherFunc(t.Context(), nil, func(pgx.Tx) error {
			called = true
			return nil
		})
		require.Error(t, err)
		require.False(t, called)
	})

	t.Run("nil callback rejected before resolving bucket", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		err := cm.BeginBucketFunc(t.Context(), 1, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "func tx is nil")
	})
}
