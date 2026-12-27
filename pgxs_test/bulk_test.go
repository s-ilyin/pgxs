//go:build pgxs_integration

package pgxs_test

import (
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func testUserPrehash(u testUser) []byte { return u.ID.Prehash() }

func insertUserQuery(_ pgxs.BucketID, u testUser) (string, []any) {
	return insertUserSQL, []any{string(u.ID), u.Name, u.Age}
}

func selectUserNameQuery(_ pgxs.BucketID, u testUser) (string, []any) {
	return `SELECT name FROM {schema}.users WHERE id = $1`, []any{string(u.ID)}
}

func scanID(rows pgx.Rows) (string, error) {
	var id string
	err := rows.Scan(&id)
	return id, err
}

func scanName(rows pgx.Rows) (string, error) {
	var name string
	err := rows.Scan(&name)
	return name, err
}

func TestExec(t *testing.T) {
	env := newTestEnv(t)

	t.Run("inserts across shards", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForBucket("exec-shard1", 0, 2),
			usersForBucket("exec-shard2", 2, 2)...,
		)

		result, err := pgxs.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 4, result.Total)
		require.Equal(t, int64(4), result.RowsAffected)
		require.Len(t, result.BatchResults, 2)
		require.Contains(t, result.BatchResults, "shard_1")
		require.Contains(t, result.BatchResults, "shard_2")
		require.NoError(t, result.BatchResults.Err())
		require.NoError(t, result.Err())

		for _, u := range users {
			bucket := bucketForKey(u.ID)
			require.Equal(t, u, env.mustGetUser(t, bucket, u.ID))
		}
		require.Equal(t, 4, env.totalUsers(t))
	})

	t.Run("empty items", func(t *testing.T) {
		env.reset(t)

		result, err := pgxs.Exec(t.Context(), env.client, []testUser{}, testUserPrehash, insertUserQuery)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, 0, result.Total)
		require.Equal(t, int64(0), result.RowsAffected)
		require.Empty(t, result.BatchResults)
		require.NoError(t, result.Err())
	})
}

func TestExec_PartialShardError(t *testing.T) {
	for _, batchTx := range []bool{true, false} {
		name := "without_batch_tx"
		if batchTx {
			name = "with_batch_tx"
		}

		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t, pgxs.WithBatchTx(batchTx))
			env.reset(t)

			// dup уже есть в bucket_2 (shard_2): вставка дубликата в батче
			// шарда_2 упадёт с unique_violation (23505).
			dup := usersForBucket("exec-dup", 2, 1)[0]
			env.insert(t, 2, dup)

			shard1Users := usersForBucket("exec-ok-s1", 0, 2)
			goodBefore := usersForBucket("exec-good-before", 2, 1)[0]
			goodAfter := usersForBucket("exec-good-after", 2, 1)[0]

			items := []testUser{
				shard1Users[0],
				goodBefore,
				dup,
				goodAfter,
				shard1Users[1],
			}

			var queryCalls atomic.Int64
			result, err := pgxs.Exec(t.Context(), env.client, items,
				testUserPrehash,
				func(bucket pgxs.BucketID, u testUser) (string, []any) {
					queryCalls.Add(1)
					return insertUserQuery(bucket, u)
				},
			)
			require.Error(t, err)
			require.NotNil(t, result)

			// Библиотека не делает внутренних повторов: query вызван ровно
			// по одному разу на элемент.
			require.Equal(t, int64(len(items)), queryCalls.Load())

			var multi *pgxs.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, "shard_2", multi.Errs[0].Shard)
			require.Equal(t, pgxs.RoleMaster, multi.Errs[0].Role)
			require.Len(t, multi.Shards(), 1)
			require.Contains(t, multi.Shards(), "shard_2")

			require.Equal(t, "23505", pgxs.SQLState(err))
			require.Equal(t, "23505", pgxs.SQLState(multi.Shards()["shard_2"]))
			require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
			require.False(t, pgxs.IsRetryable(err))

			// Успешный shard_1 закоммичен и учтён в результате.
			require.NoError(t, result.BatchResults["shard_1"].Err)
			require.Error(t, result.BatchResults["shard_2"].Err)
			require.Equal(t, pgxs.RoleMaster, result.BatchResults["shard_2"].Role)
			require.Equal(t, 2, result.Total)
			require.Equal(t, int64(2), result.RowsAffected)
			require.Error(t, result.Err())

			for _, u := range shard1Users {
				require.Equal(t, u, env.mustGetUser(t, 0, u.ID))
			}

			// Ошибка в батче откатывает весь батч шарда_2: остаётся только
			// заранее вставленный dup. При batchTx=true это явная транзакция
			// pgxs; при batchTx=false pgx отправляет батч через pipeline, где
			// запросы до Sync выполняются в неявной транзакции. Отсутствие
			// частичных эффектов при batchTx=false не является гарантией
			// библиотеки, поэтому тест фиксирует фактическое поведение.
			env.assertUserAbsent(t, 2, goodBefore.ID)
			env.assertUserAbsent(t, 2, goodAfter.ID)
			require.Equal(t, 1, env.count(t, 2))
		})
	}
}

func TestQuery(t *testing.T) {
	env := newTestEnv(t)

	t.Run("insert returning", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForBucket("query-insert-s1", 0, 2),
			usersForBucket("query-insert-s2", 2, 2)...,
		)

		ids, err := pgxs.Query(t.Context(), env.client, users,
			testUserPrehash,
			func(_ pgxs.BucketID, u testUser) (string, []any) {
				return `INSERT INTO {schema}.users (id, name, age) VALUES ($1, $2, $3) RETURNING id`,
					[]any{string(u.ID), u.Name, u.Age}
			},
			scanID,
		)
		require.NoError(t, err)

		wantIDs := make([]string, len(users))
		for i, u := range users {
			wantIDs[i] = string(u.ID)
		}
		require.ElementsMatch(t, wantIDs, ids)
		require.Equal(t, len(users), env.totalUsers(t))
	})

	t.Run("select rows", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForBucket("query-select-s1", 1, 2),
			usersForBucket("query-select-s2", 3, 2)...,
		)
		for _, u := range users {
			env.insert(t, bucketForKey(u.ID), u)
		}

		names, err := pgxs.Query(t.Context(), env.client, users,
			testUserPrehash, selectUserNameQuery, scanName)
		require.NoError(t, err)

		wantNames := make([]string, len(users))
		for i, u := range users {
			wantNames[i] = u.Name
		}
		require.ElementsMatch(t, wantNames, names)
	})

	t.Run("update returning", func(t *testing.T) {
		env.reset(t)

		users := append(
			usersForBucket("query-update-s1", 0, 1),
			usersForBucket("query-update-s2", 2, 1)...,
		)
		for _, u := range users {
			env.insert(t, bucketForKey(u.ID), u)
		}

		ids, err := pgxs.Query(t.Context(), env.client, users,
			testUserPrehash,
			func(_ pgxs.BucketID, u testUser) (string, []any) {
				return `UPDATE {schema}.users SET age = age + 1 WHERE id = $1 RETURNING id`,
					[]any{string(u.ID)}
			},
			scanID,
		)
		require.NoError(t, err)

		for _, u := range users {
			require.Contains(t, ids, string(u.ID))
			got := env.mustGetUser(t, bucketForKey(u.ID), u.ID)
			require.Equal(t, u.Age+1, got.Age)
		}
	})

	t.Run("empty source", func(t *testing.T) {
		env.reset(t)

		result, err := pgxs.Query(t.Context(), env.client, []testUser{},
			testUserPrehash, selectUserNameQuery, scanName)
		require.NoError(t, err)
		require.Nil(t, result)
	})
}

func TestQuery_PartialShardError(t *testing.T) {
	for _, batchTx := range []bool{true, false} {
		name := "without_batch_tx"
		if batchTx {
			name = "with_batch_tx"
		}

		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t, pgxs.WithBatchTx(batchTx))
			env.reset(t)

			shard1Users := usersForBucket("query-err-s1", 0, 2)
			shard2Users := usersForBucket("query-err-s2", 2, 2)
			env.insert(t, 0, shard1Users...)

			items := append(append([]testUser{}, shard1Users...), shard2Users...)

			var queryCalls atomic.Int64
			result, err := pgxs.Query(t.Context(), env.client, items,
				testUserPrehash,
				func(bucket pgxs.BucketID, u testUser) (string, []any) {
					queryCalls.Add(1)
					if bucket == 2 {
						return `THIS IS INVALID SQL SYNTAX !!!`, nil
					}
					return selectUserNameQuery(bucket, u)
				},
				scanName,
			)
			require.Error(t, err)
			require.Nil(t, result, "при ошибке хотя бы одного шарда Query возвращает nil")

			// Внутренних ретраев нет: query вызван ровно по разу на элемент.
			require.Equal(t, int64(len(items)), queryCalls.Load())

			var multi *pgxs.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, "shard_2", multi.Errs[0].Shard)
			require.Equal(t, pgxs.RoleMaster, multi.Errs[0].Role)

			require.Equal(t, "42601", pgxs.SQLState(err))
			require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
			require.False(t, pgxs.IsRetryable(err))
		})
	}
}

func TestForEachRow(t *testing.T) {
	env := newTestEnv(t)

	t.Run("all rows", func(t *testing.T) {
		env.reset(t)

		var all []testUser
		for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
			users := usersForBucket("foreach-all", bucket, 2)
			env.insert(t, bucket, users...)
			all = append(all, users...)
		}

		ids, err := pgxs.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM {schema}.users ORDER BY id`)
		require.NoError(t, err)

		want := make([]string, len(all))
		for i, u := range all {
			want[i] = string(u.ID)
		}
		require.ElementsMatch(t, want, ids)
	})

	t.Run("filter", func(t *testing.T) {
		env.reset(t)

		var (
			want []string
			all  []testUser
		)
		for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
			users := usersForBucket("foreach-filter", bucket, 2)
			for i := range users {
				users[i].Age = 10 + i*30
			}
			env.insert(t, bucket, users...)
			all = append(all, users...)
		}
		for _, u := range all {
			if u.Age > 30 {
				want = append(want, string(u.ID))
			}
		}

		ids, err := pgxs.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM {schema}.users WHERE age > $1`, 30)
		require.NoError(t, err)
		require.ElementsMatch(t, want, ids)
	})

	t.Run("empty tables", func(t *testing.T) {
		env.reset(t)

		ids, err := pgxs.ForEachRow(t.Context(), env.client, scanID,
			`SELECT id FROM {schema}.users`)
		require.NoError(t, err)
		require.Empty(t, ids)
	})

	t.Run("scan handler error", func(t *testing.T) {
		env.reset(t)

		var all []testUser
		for bucket := pgxs.BucketID(0); bucket < pgxs.BucketID(testBuckets); bucket++ {
			users := usersForBucket("foreach-scan-err", bucket, 2)
			env.insert(t, bucket, users...)
			all = append(all, users...)
		}
		failID := usersForBucket("foreach-scan-err", 2, 1)[0].ID

		ids, err := pgxs.ForEachRow(t.Context(), env.client,
			func(rows pgx.Rows) (string, error) {
				id, err := scanID(rows)
				if err != nil {
					return "", err
				}
				if id == string(failID) {
					return "", errTestScan
				}
				return id, nil
			},
			`SELECT id FROM {schema}.users ORDER BY id`,
		)
		require.Error(t, err)
		require.Nil(t, ids)
		require.ErrorIs(t, err, errTestScan)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, "shard_2", multi.Errs[0].Shard)
		require.Contains(t, multi.Errs[0].Error(), "scan rows error on bucket 2")
		require.Len(t, all, 8)
	})

	t.Run("partial shard error", func(t *testing.T) {
		env.reset(t)

		// Ошибка возникает только на шарде, где есть строки: деление на ноль
		// вычисляется для каждой строки. На пустом shard_1 запрос успешен.
		u := usersForBucket("foreach-div-zero", 2, 1)[0]
		env.insert(t, 2, u)

		ids, err := pgxs.ForEachRow(t.Context(), env.client, scanID,
			`SELECT 100 / (age - age) FROM {schema}.users`)
		require.Error(t, err)
		require.Nil(t, ids)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, "shard_2", multi.Errs[0].Shard)
		require.Equal(t, "22012", pgxs.SQLState(err))
		require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
	})
}
