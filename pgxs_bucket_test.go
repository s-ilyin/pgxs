package pgxs_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestClient_BucketHandle(t *testing.T) {
	t.Parallel()

	t.Run("Bucket validates and resolves", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(1)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)

		b, err := cm.ResolveID(1)
		require.NoError(t, err)
		require.Equal(t, pgxs.BucketID(1), b.ID())
		require.Equal(t, "bucket_1", b.Schema())
	})

	t.Run("Bucket out of range", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ResolveID(99)
		require.Error(t, err)
	})

	t.Run("Bucket mapping error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("", assert.AnError)

		_, err := cm.ResolveID(0)
		require.Error(t, err)
		require.ErrorIs(t, err, assert.AnError)
	})

	t.Run("For computes bucket and returns handle", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		key := testPrehasher("user_key")
		bucket := pgxs.BucketIdFromHash(key.Prehash(), cm.config.Buckets)

		cm.mappingMock.EXPECT().GetShard(bucket).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)

		b, err := cm.ResolveKey(key)
		require.NoError(t, err)
		require.Equal(t, bucket, b.ID())
		require.Equal(t, "bucket_"+bucket.String(), b.Schema())
	})

	t.Run("For nil key", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ResolveKey(nil)
		require.Error(t, err)
	})

	t.Run("Exec substitutes schema", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO bucket_0.users (name) VALUES ($1)`, mock.Anything).
			Return(pgconn.NewCommandTag("INSERT 1"), nil)

		b, err := cm.ResolveID(0)
		require.NoError(t, err)
		tag, err := b.Exec(t.Context(), `INSERT INTO {schema}.users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())
	})

	t.Run("Begin returns schema-aware tx", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil)

		b, err := cm.ResolveID(0)
		require.NoError(t, err)
		tx, err := b.Begin(t.Context())
		require.NoError(t, err)
		_, schema, ok := pgxs.UnwrapTxForTest(tx)
		require.True(t, ok)
		require.Equal(t, "bucket_0", schema)
	})

	t.Run("SendBatch does not mutate input batch and can be reused for another bucket", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(1)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)

		br1 := mocks.NewPgxBatchResultsMock(t)
		br2 := mocks.NewPgxBatchResultsMock(t)

		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `DELETE FROM bucket_0.users WHERE id = $1`
			})).
			Return(br1).Once()
		cm.poolMock.EXPECT().
			SendBatch(mock.Anything, mock.MatchedBy(func(b *pgx.Batch) bool {
				return b.Len() == 1 && b.QueuedQueries[0].SQL == `DELETE FROM bucket_1.users WHERE id = $1`
			})).
			Return(br2).Once()

		batch := &pgx.Batch{}
		batch.Queue(`DELETE FROM {schema}.users WHERE id = $1`, 42)

		b0, err := cm.ResolveID(0)
		require.NoError(t, err)
		b0.SendBatch(t.Context(), batch)

		b1, err := cm.ResolveID(1)
		require.NoError(t, err)
		b1.SendBatch(t.Context(), batch)

		// Исходный батч не должен быть изменён.
		require.Equal(t, `DELETE FROM {schema}.users WHERE id = $1`, batch.QueuedQueries[0].SQL)
	})

	t.Run("SendBatch nil batch returns error results", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleMaster).Return(cm.poolMock, nil)

		b, err := cm.ResolveID(0)
		require.NoError(t, err)
		br := b.SendBatch(t.Context(), nil)
		require.Error(t, br.Close())
	})
}
