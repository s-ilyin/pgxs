package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestNewMapping(t *testing.T) {
	cfg := &pgxs.Config{
		Buckets: 2,
		Shards: []pgxs.Shard{
			{Name: "shard_1", MasterDSN: "..."},
		},
		Mapping: []pgxs.BucketMapping{
			{Bucket: 0, Shard: "shard_1"},
			{Bucket: 1, Shard: "shard_1"},
		},
	}

	m, err := pgxs.NewMappingForTest(cfg)
	require.NoError(t, err)
	require.NotNil(t, m)

	shard, err := m.GetShard(0)
	require.NoError(t, err)
	require.Equal(t, "shard_1", shard)

	shard, err = m.GetShard(1)
	require.NoError(t, err)
	require.Equal(t, "shard_1", shard)

	_, err = m.GetShard(2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no shard for bucket")
}
