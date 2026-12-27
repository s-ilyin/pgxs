//go:build pgxs_integration

package pgxs_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestClient_Transaction(t *testing.T) {
	env := newTestEnv(t)

	t.Run("commit", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("tx-commit", 0, 1)[0]
		env.insert(t, 0, u)

		tx, err := env.client.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		updated := u
		updated.Name = "updated"
		updated.Age = 99
		_, err = tx.Exec(t.Context(),
			`UPDATE {schema}.users SET name = $1, age = $2 WHERE id = $3`,
			updated.Name, updated.Age, string(u.ID))
		require.NoError(t, err)

		var (
			rawID string
			got   testUser
		)
		err = tx.QueryRow(t.Context(), selectUserSQL, string(u.ID)).
			Scan(&rawID, &got.Name, &got.Age)
		require.NoError(t, err)
		got.ID = testKey(rawID)
		require.Equal(t, updated, got)

		require.NoError(t, tx.Commit(t.Context()))
		require.Equal(t, updated, env.mustGetUser(t, 0, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("rollback", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("tx-rollback", 0, 1)[0]
		env.insert(t, 0, u)

		tx, err := env.client.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(),
			`UPDATE {schema}.users SET name = $1 WHERE id = $2`, "rolled-back", string(u.ID))
		require.NoError(t, err)

		require.NoError(t, tx.Rollback(t.Context()))
		require.Equal(t, u, env.mustGetUser(t, 0, u.ID))
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("isolation between buckets", func(t *testing.T) {
		env.reset(t)

		// Один и тот же id в двух разных бакетах (схемах) одного шарда.
		key := testKey("tx-isolation")
		u0 := testUser{ID: key, Name: "bucket-0", Age: 10}
		u1 := testUser{ID: key, Name: "bucket-1", Age: 20}
		env.insert(t, 0, u0)
		env.insert(t, 1, u1)

		tx, err := env.client.BeginBucket(t.Context(), 0)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(),
			`UPDATE {schema}.users SET name = $1 WHERE id = $2`, "changed", string(key))
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		got0 := env.mustGetUser(t, 0, key)
		got1 := env.mustGetUser(t, 1, key)
		require.Equal(t, "changed", got0.Name)
		require.Equal(t, u1, got1)
	})

	t.Run("read only transaction rejects writes", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("tx-readonly", 0, 1)[0]
		tx, err := env.client.BeginTxBucket(t.Context(), 0, pgx.TxOptions{AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.Error(t, err)
		require.Equal(t, "25006", pgxs.SQLState(err))
		require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))

		require.NoError(t, tx.Rollback(t.Context()))
		env.assertUserAbsent(t, 0, u.ID)
	})

	t.Run("BeginPrehasher commits", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("tx-begin-prehasher", 1, 1)[0]
		tx, err := env.client.BeginPrehasher(t.Context(), u.ID)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		require.Equal(t, u, env.mustGetUser(t, 1, u.ID))
	})

	t.Run("BeginTxPrehasher commits", func(t *testing.T) {
		env.reset(t)

		u := usersForBucket("tx-begin-tx-prehasher", 3, 1)[0]
		tx, err := env.client.BeginTxPrehasher(t.Context(), u.ID,
			pgx.TxOptions{IsoLevel: pgx.Serializable})
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()

		_, err = tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(t.Context()))

		require.Equal(t, u, env.mustGetUser(t, 3, u.ID))
	})
}

func TestClient_BeginFuncs(t *testing.T) {
	type runner struct {
		name string
		run  func(t *testing.T, env *testEnv, bucket pgxs.BucketID, key testKey, fn func(pgx.Tx) error) error
	}

	runners := []runner{
		{
			name: "Bucket_BeginFunc",
			run: func(t *testing.T, env *testEnv, _ pgxs.BucketID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				b, err := env.client.ResolveKey(key)
				if err != nil {
					return err
				}
				return b.BeginFunc(t.Context(), fn)
			},
		},
		{
			name: "Bucket_BeginTxFunc",
			run: func(t *testing.T, env *testEnv, _ pgxs.BucketID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				b, err := env.client.ResolveKey(key)
				if err != nil {
					return err
				}
				return b.BeginTxFunc(t.Context(), pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
		{
			name: "Client_BeginBucketFunc",
			run: func(t *testing.T, env *testEnv, bucket pgxs.BucketID, _ testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginBucketFunc(t.Context(), bucket, fn)
			},
		},
		{
			name: "Client_BeginTxBucketFunc",
			run: func(t *testing.T, env *testEnv, bucket pgxs.BucketID, _ testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginTxBucketFunc(t.Context(), bucket,
					pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
		{
			name: "Client_BeginPrehasherFunc",
			run: func(t *testing.T, env *testEnv, _ pgxs.BucketID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginPrehasherFunc(t.Context(), key, fn)
			},
		},
		{
			name: "Client_BeginTxPrehasherFunc",
			run: func(t *testing.T, env *testEnv, _ pgxs.BucketID, key testKey, fn func(pgx.Tx) error) error {
				t.Helper()
				return env.client.BeginTxPrehasherFunc(t.Context(), key,
					pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
			},
		},
	}

	for _, r := range runners {
		t.Run(r.name, func(t *testing.T) {
			env := newTestEnv(t)

			key := usersForBucket("tx-func", 1, 1)[0].ID
			bucket := bucketForKey(key)
			u := testUser{ID: key, Name: "callback", Age: 42}

			t.Run("commits on success", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, bucket, key, func(tx pgx.Tx) error {
					_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
					return err
				})
				require.NoError(t, err)
				require.Equal(t, u, env.mustGetUser(t, bucket, u.ID))
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rolls back on callback error", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, bucket, key, func(tx pgx.Tx) error {
					_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
					require.NoError(t, err)
					return errTestCallback
				})
				require.ErrorIs(t, err, errTestCallback)
				env.assertUserAbsent(t, bucket, u.ID)
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rolls back and repanics on panic", func(t *testing.T) {
				env.reset(t)

				require.PanicsWithValue(t, "boom", func() {
					_ = r.run(t, env, bucket, key, func(tx pgx.Tx) error {
						_, err := tx.Exec(t.Context(), insertUserSQL, string(u.ID), u.Name, u.Age)
						require.NoError(t, err)
						panic("boom")
					})
				})
				env.assertUserAbsent(t, bucket, u.ID)
				require.Equal(t, 0, env.client.InFlight())
			})

			t.Run("rejects nil callback", func(t *testing.T) {
				env.reset(t)

				err := r.run(t, env, bucket, key, nil)
				require.Error(t, err)
				require.Contains(t, err.Error(), "func tx is nil")
				require.Equal(t, 0, env.client.InFlight())
			})
		})
	}
}
