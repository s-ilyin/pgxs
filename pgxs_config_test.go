package pgxs_test

import (
	"strings"
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate(t *testing.T) {
	t.Run("valid config", func(t *testing.T) {
		cfg := &pgxs.Config{
			Buckets:      4,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "postgres://user:pass@localhost:5432/db"},
			},
			Mapping: []pgxs.BucketMapping{
				{Bucket: 0, Shard: "shard_1"},
				{Bucket: 1, Shard: "shard_1"},
				{Bucket: 2, Shard: "shard_1"},
				{Bucket: 3, Shard: "shard_1"},
			},
		}
		err := cfg.Validate()
		require.NoError(t, err)
	})

	t.Run("missing mapping", func(t *testing.T) {
		cfg := &pgxs.Config{
			Buckets:      2,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "postgres://..."},
			},
			Mapping: []pgxs.BucketMapping{},
		}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "mapping must be explicitly defined")
	})

	t.Run("invalid bucket mapping", func(t *testing.T) {
		cfg := &pgxs.Config{
			Buckets:      2,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "postgres://..."},
			},
			Mapping: []pgxs.BucketMapping{
				{Bucket: 0, Shard: "shard_1"},
				{Bucket: 2, Shard: "shard_1"}, // bucket out of range
			},
		}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "bucket 2 out of range")
	})

	t.Run("shard not found in mapping", func(t *testing.T) {
		cfg := &pgxs.Config{
			Buckets:      1,
			SchemaPrefix: "bucket_",
			Shards: []pgxs.Shard{
				{Name: "shard_1", MasterDSN: "postgres://..."},
			},
			Mapping: []pgxs.BucketMapping{
				{Bucket: 0, Shard: "shard_2"},
			},
		}
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "shard \"shard_2\" not found")
	})
}

func TestConfigClone(t *testing.T) {
	t.Parallel()

	cfg := pgxs.Config{
		Buckets:      2,
		SchemaPrefix: "bucket_",
		Shards:       []pgxs.Shard{{Name: "shard_1", MasterDSN: "postgres://localhost/db"}},
		Mapping: []pgxs.BucketMapping{
			{Bucket: 0, Shard: "shard_1"},
			{Bucket: 1, Shard: "shard_1"},
		},
	}

	cp := pgxs.CloneConfigForTest(cfg)
	cp.Shards[0].Name = "changed"
	cp.Mapping[0].Shard = "changed"

	require.Equal(t, "shard_1", cfg.Shards[0].Name)
	require.Equal(t, "shard_1", cfg.Mapping[0].Shard)
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()

	valid := `{
		"Buckets": 2,
		"SchemaPrefix": "bucket_",
		"Shards": [{"Name": "shard_1", "MasterDSN": "postgres://user:pass@localhost:5432/db"}],
		"Mapping": [
			{"Bucket": 0, "Shard": "shard_1"},
			{"Bucket": 1, "Shard": "shard_1"}
		]
	}`

	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		cfg, err := pgxs.LoadConfig(strings.NewReader(valid))
		require.NoError(t, err)
		require.Equal(t, pgxs.MaxBucketID(2), cfg.Buckets)
		require.Equal(t, "bucket_", cfg.SchemaPrefix)
		require.Len(t, cfg.Shards, 1)
		require.Len(t, cfg.Mapping, 2)
	})

	t.Run("invalid json", func(t *testing.T) {
		t.Parallel()
		_, err := pgxs.LoadConfig(strings.NewReader(`{`))
		require.Error(t, err)
		require.Contains(t, err.Error(), "decode config")
	})

	t.Run("invalid config", func(t *testing.T) {
		t.Parallel()
		_, err := pgxs.LoadConfig(strings.NewReader(`{"Buckets": 0}`))
		require.Error(t, err)
		require.Contains(t, err.Error(), "buckets must be positive")
	})
}
