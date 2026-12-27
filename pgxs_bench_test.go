package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

// BenchmarkBucketIdFromHash измеряет стоимость хеширования ключа и вычисления bucketID.
// Вызывается на каждый элемент в Query/Exec/ForEachRow — это hot path.
func BenchmarkBucketIdFromHash(b *testing.B) {
	key := []byte("user_12345")
	const buckets pgxs.MaxBucketID = 256

	b.ReportAllocs()

	for b.Loop() {
		_ = pgxs.BucketIdFromHash(key, buckets)
	}
}

// BenchmarkClientResolve измеряет стоимость определения шарда по bucketID
// и формирования имени схемы. Вызывается на каждый запрос.
func BenchmarkClientResolve(b *testing.B) {
	const buckets = 256

	cfg := pgxs.Config{
		Buckets:      buckets,
		SchemaPrefix: "bucket_",
		Shards: []pgxs.Shard{
			{Name: "shard_1", MasterDSN: "postgres://localhost:5432/db"},
		},
		Mapping: make([]pgxs.BucketMapping, buckets),
	}
	for i := range buckets {
		cfg.Mapping[i] = pgxs.BucketMapping{Bucket: pgxs.BucketID(i), Shard: "shard_1"}
	}

	m, err := pgxs.NewMappingForTest(&cfg)
	require.NoError(b, err)

	c := pgxs.NewTestClient(cfg, m, nil)

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		id := pgxs.BucketID(i % buckets)
		_, _ = c.ShardFor(id)
		_ = c.SchemaFor(id)
	}
}
