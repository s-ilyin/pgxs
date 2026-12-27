package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type clientMock struct {
	*pgxs.Client
	config             *pgxs.Config
	poolMock           *mocks.PoolMock
	connMock           *mocks.ConnMock
	wrapPoolMock       *mocks.WrapPoolMock
	mappingMock        *mocks.MappingMock
	pgxTxMock          *mocks.PgxTxMock
	pgxBatchResultMock *mocks.PgxBatchResultsMock
	pgxRowMock         *mocks.PgxRowMock
	pgxRowsMock        *mocks.PgxRowsMock
}

func (cm *clientMock) setBatchTx(enabled bool) {
	pgxs.SetBatchTxForTest(cm.Client, enabled)
}

func clientMocks(t *testing.T) *clientMock {
	t.Helper()

	var (
		poolMock           = mocks.NewPoolMock(t)
		connMock           = mocks.NewConnMock(t)
		wrapPoolMock       = mocks.NewWrapPoolMock(t)
		mappingMock        = mocks.NewMappingMock(t)
		pgxTxMock          = mocks.NewPgxTxMock(t)
		pgxBatchResultMock = mocks.NewPgxBatchResultsMock(t)
		pgxRowMock         = mocks.NewPgxRowMock(t)
		pgxRowsMock        = mocks.NewPgxRowsMock(t)
	)
	cfg := &pgxs.Config{
		Buckets:      4,
		SchemaPrefix: "bucket_",
		Shards: []pgxs.Shard{
			{
				Name:      "shard_1",
				MasterDSN: "postgres://localhost:5432/db1",
				SyncDSN:   "postgres://localhost:5433/db1",
				AsyncDSN:  "postgres://localhost:5434/db1",
			},
			{
				Name:      "shard_2",
				MasterDSN: "postgres://localhost:5432/db2",
				SyncDSN:   "postgres://localhost:5433/db2",
				AsyncDSN:  "postgres://localhost:5434/db2",
			},
		},
	}
	client := pgxs.NewTestClient(*cfg, mappingMock, wrapPoolMock)

	return &clientMock{
		Client:             client,
		config:             cfg,
		wrapPoolMock:       wrapPoolMock,
		mappingMock:        mappingMock,
		poolMock:           poolMock,
		connMock:           connMock,
		pgxTxMock:          pgxTxMock,
		pgxBatchResultMock: pgxBatchResultMock,
		pgxRowMock:         pgxRowMock,
		pgxRowsMock:        pgxRowsMock,
	}
}

type mockRow struct {
	scanFunc func(dest ...any) error
}

func (m *mockRow) Scan(dest ...any) error {
	if m.scanFunc != nil {
		return m.scanFunc(dest...)
	}
	return nil
}

// --- Тесты resolve (через публичные ShardFor/SchemaFor) ---

func TestClient_resolve(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(2)).
			Return("shard_1", nil)

		shard, err := cm.ShardFor(pgxs.BucketID(2))
		require.NoError(t, err)
		require.Equal(t, "shard_1", shard)
		require.Equal(t, "bucket_2", cm.SchemaFor(pgxs.BucketID(2)))
	})

	t.Run("mapping error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		_, err := cm.ShardFor(pgxs.BucketID(5))
		require.Error(t, err)
	})
}

// --- Тесты getPoolByBucket ---

func TestClient_getPoolByBucket(t *testing.T) {
	t.Parallel()

	t.Run("success", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleMaster).
			Return(cm.poolMock, nil)

		pool, schema, err := pgxs.GetPoolByBucketForTest(cm.Client, pgxs.BucketID(0))
		require.NoError(t, err)
		require.Same(t, cm.poolMock, pool)
		require.Equal(t, "bucket_0", schema)
	})

	t.Run("mapping error", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return("", assert.AnError)

		pool, _, err := pgxs.GetPoolByBucketForTest(cm.Client, pgxs.BucketID(0))
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, pool)
	})

	t.Run("pool not found", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		cm.mappingMock.EXPECT().
			GetShard(pgxs.BucketID(0)).
			Return("shard_1", nil)
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleMaster).
			Return(nil, assert.AnError)

		pool, _, err := pgxs.GetPoolByBucketForTest(cm.Client, pgxs.BucketID(0))
		require.ErrorIs(t, err, assert.AnError)
		require.Nil(t, pool)
	})
}
