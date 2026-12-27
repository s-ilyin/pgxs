package pgxs_test

import (
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestClient_BeginBucket(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		bucketID := pgxs.BucketID(0)
		cm.mappingMock.EXPECT().
			GetShard(bucketID).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Begin(mock.Anything).
			Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		require.NotNil(t, tx)

		// Проверяем, что tx является wrapTx с правильной схемой
		_, schema, ok := pgxs.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, cm.config.SchemaPrefix+bucketID.String(), schema)
	})

	t.Run("pool not found", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(nil, assert.AnError)

		_, err := cm.BeginBucket(t.Context(), 0)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("shard not found", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return("", assert.AnError)

		_, err := cm.BeginBucket(t.Context(), 0)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Begin(mock.Anything).
			Return(nil, assert.AnError)

		_, err := cm.BeginBucket(t.Context(), 0)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})
}

// --- Begin (с Prehasher) ---

func TestClient_BeginPrehasher_NilKey(t *testing.T) {
	t.Parallel()

	cm := clientMocks(t)

	_, err := cm.BeginPrehasher(t.Context(), nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "prehasher key is nil")
}

func TestClient_BeginTxPrehasher(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")
		bucketID := pgxs.BucketID(pgxs.HashKey(key.Prehash(), cm.config.Buckets))
		opts := pgx.TxOptions{IsoLevel: pgx.Serializable}

		cm.mappingMock.EXPECT().GetShard(bucketID).Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().GetPool(mock.Anything, pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().BeginTx(mock.Anything, opts).Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginTxPrehasher(t.Context(), key, opts)
		require.NoError(t, err)
		require.NotNil(t, tx)

		_, schema, ok := pgxs.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, cm.config.SchemaPrefix+bucketID.String(), schema)
	})

	t.Run("nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.BeginTxPrehasher(t.Context(), nil, pgx.TxOptions{})
		require.Error(t, err)
		require.Contains(t, err.Error(), "prehasher key is nil")
	})
}

func TestClient_BeginPrehasher(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")

		// Вычисляем bucketID из ключа
		bucketID := pgxs.BucketID(pgxs.HashKey(key.Prehash(), cm.config.Buckets))

		cm.mappingMock.EXPECT().
			GetShard(bucketID).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Begin(mock.Anything).
			Return(cm.pgxTxMock, nil)

		tx, err := cm.BeginPrehasher(t.Context(), key)
		require.NoError(t, err)
		require.NotNil(t, tx)

		_, schema, ok := pgxs.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, cm.config.SchemaPrefix+bucketID.String(), schema)
	})

	t.Run("pool not found", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")

		bucketID := pgxs.BucketID(pgxs.HashKey(key.Prehash(), 4))
		cm.mappingMock.EXPECT().
			GetShard(bucketID).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(nil, assert.AnError)

		_, err := cm.BeginPrehasher(t.Context(), key)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("shard not found", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")

		bucketID := pgxs.BucketID(pgxs.HashKey(key.Prehash(), 4))
		cm.mappingMock.EXPECT().
			GetShard(bucketID).
			Return(mock.Anything, assert.AnError)

		_, err := cm.BeginPrehasher(t.Context(), key)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("begin error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")

		bucketID := pgxs.BucketID(pgxs.HashKey(key.Prehash(), 4))
		cm.mappingMock.EXPECT().
			GetShard(bucketID).
			Return(mock.Anything, nil)
		cm.wrapPoolMock.EXPECT().
			GetPool(mock.Anything, pgxs.RoleMaster).
			Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Begin(mock.Anything).
			Return(nil, assert.AnError)

		_, err := cm.BeginPrehasher(t.Context(), key)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})
}
