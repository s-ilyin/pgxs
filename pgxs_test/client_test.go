//go:build pgxs_integration

package pgxs_test

import (
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestClient_ResolveID(t *testing.T) {
	env := newTestEnv(t)

	for _, tc := range []struct {
		bucket pgxs.BucketID
		shard  string
	}{
		{bucket: 0, shard: "shard_1"},
		{bucket: 1, shard: "shard_1"},
		{bucket: 2, shard: "shard_2"},
		{bucket: 3, shard: "shard_2"},
	} {
		t.Run(fmt.Sprintf("bucket_%d", tc.bucket), func(t *testing.T) {
			b, err := env.client.ResolveID(tc.bucket)
			require.NoError(t, err)
			require.Equal(t, tc.bucket, b.ID())
			require.Equal(t, schemaName(tc.bucket), b.Schema())
			require.Equal(t, pgxs.RoleMaster, b.Role())

			shard, err := env.client.ShardFor(tc.bucket)
			require.NoError(t, err)
			require.Equal(t, tc.shard, shard)
		})
	}

	t.Run("out of range", func(t *testing.T) {
		_, err := env.client.ResolveID(99)
		require.Error(t, err)
	})
}

func TestClient_ResolveKey(t *testing.T) {
	env := newTestEnv(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			u := usersForBucket("resolve-key", bucket, 1)[0]

			b, err := env.client.ResolveKey(u.ID)
			require.NoError(t, err)
			require.Equal(t, bucket, b.ID())
			require.Equal(t, schemaName(bucket), b.Schema())
			require.Equal(t, pgxs.RoleMaster, b.Role())
		})
	}

	t.Run("nil key", func(t *testing.T) {
		_, err := env.client.ResolveKey(nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "prehasher key is nil")
	})
}

func TestClient_ResolveKey_matchesHash(t *testing.T) {
	env := newTestEnv(t)

	for i := range 20 {
		key := testKey(fmt.Sprintf("hash-key-%d", i))
		want := pgxs.BucketIdFromHash(key.Prehash(), testBuckets)

		b, err := env.client.ResolveKey(key)
		require.NoError(t, err)
		require.Equal(t, want, b.ID())
	}
}

func TestClient_BucketHandle(t *testing.T) {
	env := newTestEnv(t)

	t.Run("Exec substitutes schema and writes to owning shard", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("bucket-exec", 2, 1)[0]
		b, err := env.client.ResolveID(2)
		require.NoError(t, err)

		tag, err := b.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.Equal(t, int64(1), tag.RowsAffected())

		require.Equal(t, u, env.mustGetUser(t, 2, u.ID))
		for _, other := range []pgxs.BucketID{0, 1, 3} {
			require.Equal(t, 0, env.count(t, other, u.ID))
		}
	})

	t.Run("Query substitutes schema and returns rows", func(t *testing.T) {
		env.reset(t)

		users := usersForBucket("bucket-query", 1, 2)
		env.insert(t, 1, users...)

		b, err := env.client.ResolveID(1)
		require.NoError(t, err)

		rows, err := b.Query(t.Context(), selectAllUsersSQL)
		require.NoError(t, err)
		require.ElementsMatch(t, users, scanTestUsers(t, rows))
	})

	t.Run("SendBatch does not mutate input batch", func(t *testing.T) {
		env.reset(t)

		u0 := usersForBucket("bucket-batch-0", 0, 1)[0]
		u3 := usersForBucket("bucket-batch-3", 3, 1)[0]

		batch := &pgx.Batch{}
		batch.Queue(insertUserSQL, string(u0.ID), u0.Name, u0.Age)

		b0, err := env.client.ResolveID(0)
		require.NoError(t, err)
		br := b0.SendBatch(t.Context(), batch)
		tag, err := br.Exec()
		require.NoError(t, err)
		require.Equal(t, int64(1), tag.RowsAffected())
		require.NoError(t, br.Close())

		require.Contains(t, batch.QueuedQueries[0].SQL, pgxs.BucketPattern,
			"input batch must not be mutated")

		// Тот же батч можно безопасно отправить в другой бакет.
		batch3 := &pgx.Batch{}
		batch3.Queue(insertUserSQL, string(u3.ID), u3.Name, u3.Age)
		br3 := env.client.SendBatchBucket(t.Context(), 3, batch3)
		_, err = br3.Exec()
		require.NoError(t, err)
		require.NoError(t, br3.Close())

		require.Equal(t, u0, env.mustGetUser(t, 0, u0.ID))
		require.Equal(t, u3, env.mustGetUser(t, 3, u3.ID))
	})

	t.Run("SendBatch nil batch returns error", func(t *testing.T) {
		env.reset(t)

		b, err := env.client.ResolveID(0)
		require.NoError(t, err)
		br := b.SendBatch(t.Context(), nil)
		require.EqualError(t, br.Close(), "batch is nil")
	})
}

func TestClient_ExecBucket(t *testing.T) {
	env := newTestEnv(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			env.reset(t)

			u := usersForBucket("exec-bucket", bucket, 1)[0]
			tag, err := env.client.ExecBucket(t.Context(), bucket, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())

			require.Equal(t, u, env.mustGetUser(t, bucket, u.ID))
			for _, other := range []pgxs.BucketID{0, 1, 2, 3} {
				if other == bucket {
					continue
				}
				require.Equal(t, 0, env.count(t, other, u.ID))
			}
		})
	}

	t.Run("out of range bucket", func(t *testing.T) {
		_, err := env.client.ExecBucket(t.Context(), 99, insertUserSQL, "id", "name", 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "out of range")
	})
}

func TestClient_ExecPrehasher(t *testing.T) {
	env := newTestEnv(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			env.reset(t)

			u := usersForBucket("exec-prehasher", bucket, 1)[0]
			tag, err := env.client.ExecPrehasher(t.Context(), u.ID, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())

			require.Equal(t, bucket, bucketForKey(u.ID))
			require.Equal(t, u, env.mustGetUser(t, bucket, u.ID))
			require.Equal(t, 1, env.totalUsers(t))
		})
	}

	t.Run("nil key", func(t *testing.T) {
		_, err := env.client.ExecPrehasher(t.Context(), nil, insertUserSQL, "id", "name", 1)
		require.Error(t, err)
		require.Contains(t, err.Error(), "prehasher key is nil")
	})
}

func TestClient_QueryRowBucket(t *testing.T) {
	env := newTestEnv(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			env.reset(t)

			want := usersForBucket("query-row-bucket", bucket, 1)[0]
			env.insert(t, bucket, want)

			var (
				rawID string
				got   testUser
			)
			err := env.client.QueryRowBucket(t.Context(), bucket, selectUserSQL, string(want.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, want, got)
		})
	}

	t.Run("no rows", func(t *testing.T) {
		env.reset(t)

		var id, name string
		var age int
		err := env.client.QueryRowBucket(t.Context(), 0, selectUserSQL, "missing").
			Scan(&id, &name, &age)
		require.ErrorIs(t, err, pgx.ErrNoRows)
	})

	t.Run("out of range bucket", func(t *testing.T) {
		var id, name string
		var age int
		err := env.client.QueryRowBucket(t.Context(), 99, selectUserSQL, "missing").
			Scan(&id, &name, &age)
		require.Error(t, err)
		require.Contains(t, err.Error(), "out of range")
	})
}

func TestClient_QueryRowPrehasher(t *testing.T) {
	env := newTestEnv(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			env.reset(t)

			want := usersForBucket("query-row-prehasher", bucket, 1)[0]
			env.insert(t, bucket, want)

			var (
				rawID string
				got   testUser
			)
			err := env.client.QueryRowPrehasher(t.Context(), want.ID, selectUserSQL, string(want.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, want, got)
		})
	}

	t.Run("no rows", func(t *testing.T) {
		env.reset(t)

		missing := usersForBucket("query-row-missing", 0, 1)[0].ID
		var id, name string
		var age int
		err := env.client.QueryRowPrehasher(t.Context(), missing, selectUserSQL, string(missing)).
			Scan(&id, &name, &age)
		require.ErrorIs(t, err, pgx.ErrNoRows)
	})
}

func TestClient_QueryBucket(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			want := usersForBucket("query-bucket", bucket, 2)
			env.insert(t, bucket, want...)

			rows, err := env.client.QueryBucket(t.Context(), bucket, selectAllUsersSQL)
			require.NoError(t, err)
			require.ElementsMatch(t, want, scanTestUsers(t, rows))
		})
	}
}

func TestClient_QueryPrehasher(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
		t.Run(fmt.Sprintf("bucket_%d", bucket), func(t *testing.T) {
			want := usersForBucket("query-prehasher", bucket, 2)
			env.insert(t, bucket, want...)
			key := want[0].ID

			rows, err := env.client.QueryPrehasher(t.Context(), key, selectAllUsersSQL)
			require.NoError(t, err)
			require.ElementsMatch(t, want, scanTestUsers(t, rows))
		})
	}
}

func TestClient_SendBatchBucket(t *testing.T) {
	env := newTestEnv(t)

	t.Run("executes batch and returns tags", func(t *testing.T) {
		env.reset(t)

		users := usersForBucket("send-batch-bucket", 2, 2)
		batch := &pgx.Batch{}
		for _, u := range users {
			batch.Queue(insertUserSQL, string(u.ID), u.Name, u.Age)
		}

		br := env.client.SendBatchBucket(t.Context(), 2, batch)
		for range users {
			tag, err := br.Exec()
			require.NoError(t, err)
			require.Equal(t, int64(1), tag.RowsAffected())
		}
		require.NoError(t, br.Close())

		for _, u := range users {
			require.Equal(t, u, env.mustGetUser(t, 2, u.ID))
		}
		require.Contains(t, batch.QueuedQueries[0].SQL, pgxs.BucketPattern)
	})

	t.Run("nil batch", func(t *testing.T) {
		env.reset(t)

		br := env.client.SendBatchBucket(t.Context(), 0, nil)
		require.EqualError(t, br.Close(), "batch is nil")
	})

	t.Run("out of range bucket", func(t *testing.T) {
		br := env.client.SendBatchBucket(t.Context(), 99, &pgx.Batch{})
		require.Error(t, br.Close())
	})
}
