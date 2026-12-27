//go:build pgxs_integration

package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

const invalidRole = pgxs.ClusterRole(99)

func TestClient_WithRole(t *testing.T) {
	env := newTestEnv(t)

	for _, role := range []pgxs.ClusterRole{pgxs.RoleMaster, pgxs.RoleSync, pgxs.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			env.reset(t)

			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)
			require.Equal(t, role, roleDB.Role())
			require.NoError(t, roleDB.Ping(t.Context()))
			require.Len(t, roleDB.Stats(), 2)

			u := usersForBucket("with-role-"+role.String(), 1, 1)[0]
			// В локальном и CI окружении роли реплик указывают на тот же
			// PostgreSQL, поэтому запись через любую роль допустима.
			_, err = roleDB.ExecPrehasher(t.Context(), u.ID, insertUserSQL,
				string(u.ID), u.Name, u.Age)
			require.NoError(t, err)

			b, err := roleDB.ResolveKey(u.ID)
			require.NoError(t, err)
			require.Equal(t, role, b.Role())
			require.Equal(t, bucketForKey(u.ID), b.ID())

			var (
				rawID string
				got   testUser
			)
			err = roleDB.QueryRowPrehasher(t.Context(), u.ID, selectUserSQL, string(u.ID)).
				Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, u, got)
		})
	}

	t.Run("root client stays master", func(t *testing.T) {
		require.Equal(t, pgxs.RoleMaster, env.client.Role())

		_, err := env.client.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleMaster, env.client.Role())
	})
}

func TestClient_WithRole_Unavailable(t *testing.T) {
	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)
	env := newTestEnvWithConfig(t, testConfigWithRoles(dsn1, "", "", dsn2, "", ""))

	for _, role := range []pgxs.ClusterRole{pgxs.RoleSync, pgxs.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			_, err := env.client.WithRole(role)
			require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)
			require.Contains(t, err.Error(), role.String())

			// Автоматического fallback на мастер нет: PingRole возвращает
			// ошибку по каждому шарду с ErrRoleUnavailable.
			err = env.client.PingRole(t.Context(), role)
			require.Error(t, err)
			require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)

			var multi *pgxs.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 2)
			for _, shardErr := range multi.Errs {
				require.Equal(t, role, shardErr.Role)
				require.ErrorIs(t, shardErr, pgxs.ErrRoleUnavailable)
			}

			require.Empty(t, env.client.StatsForRole(role))
		})
	}

	t.Run("invalid role", func(t *testing.T) {
		_, err := env.client.WithRole(invalidRole)
		require.ErrorIs(t, err, pgxs.ErrInvalidRole)

		err = env.client.PingRole(t.Context(), invalidRole)
		require.ErrorIs(t, err, pgxs.ErrInvalidRole)

		require.Empty(t, env.client.StatsForRole(invalidRole))
	})

	t.Run("master is still available", func(t *testing.T) {
		masterDB, err := env.client.WithRole(pgxs.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleMaster, masterDB.Role())
		require.NoError(t, masterDB.Ping(t.Context()))
	})
}

func TestClient_WithRole_ReplicaRouting(t *testing.T) {
	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)

	// Реплики имитируются тем же сервером с read-only сессиями: запись через
	// реплику падает с SQLSTATE 25006, а чтение видит закоммиченные мастером строки.
	ro1 := readOnlyDSN(t, dsn1)
	ro2 := readOnlyDSN(t, dsn2)
	env := newTestEnvWithConfig(t, testConfigWithRoles(dsn1, ro1, ro1, dsn2, ro2, ro2))

	env.reset(t)
	masterUser := usersForBucket("replica-master", 0, 1)[0]
	_, err := env.client.ExecPrehasher(t.Context(), masterUser.ID, insertUserSQL,
		string(masterUser.ID), masterUser.Name, masterUser.Age)
	require.NoError(t, err)

	for _, role := range []pgxs.ClusterRole{pgxs.RoleSync, pgxs.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)

			// Чтение через реплику идёт в её пул и видит строку мастера.
			var (
				rawID string
				got   testUser
			)
			err = roleDB.QueryRowPrehasher(t.Context(), masterUser.ID, selectUserSQL,
				string(masterUser.ID)).Scan(&rawID, &got.Name, &got.Age)
			require.NoError(t, err)
			got.ID = testKey(rawID)
			require.Equal(t, masterUser, got)

			blocked := usersForBucket("replica-write-"+role.String(), 0, 1)[0]

			// Одиночная запись через реплику отклоняется PostgreSQL.
			_, err = roleDB.ExecPrehasher(t.Context(), blocked.ID, insertUserSQL,
				string(blocked.ID), blocked.Name, blocked.Age)
			require.Error(t, err)
			require.Equal(t, "25006", pgxs.SQLState(err))
			require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
			env.assertUserAbsent(t, 0, blocked.ID)

			// Массовая операция через роль оборачивает ошибку в ShardError
			// с именем шарда и ролью.
			result, err := pgxs.Exec(t.Context(), roleDB, []testUser{blocked},
				testUserPrehash, insertUserQuery)
			require.Error(t, err)
			require.NotNil(t, result)

			var multi *pgxs.MultiShardError
			require.ErrorAs(t, err, &multi)
			require.Len(t, multi.Errs, 1)
			require.Equal(t, "shard_1", multi.Errs[0].Shard)
			require.Equal(t, role, multi.Errs[0].Role)
			require.Contains(t, multi.Errs[0].Error(), "("+role.String()+")")
			require.Equal(t, "25006", pgxs.SQLState(err))
			require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
			require.Contains(t, result.BatchResults, "shard_1")
			require.Equal(t, role, result.BatchResults["shard_1"].Role)
			env.assertUserAbsent(t, 0, blocked.ID)
		})
	}
}

func TestClientWithRole_BulkQueries(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	users := append(
		usersForBucket("role-bulk-s1", 0, 2),
		usersForBucket("role-bulk-s2", 2, 2)...,
	)
	_, err := pgxs.Exec(t.Context(), env.client, users, testUserPrehash, insertUserQuery)
	require.NoError(t, err)

	roleDB, err := env.client.WithRole(pgxs.RoleAsync)
	require.NoError(t, err)

	names, err := pgxs.Query(t.Context(), roleDB, users, testUserPrehash, selectUserNameQuery, scanName)
	require.NoError(t, err)
	wantNames := make([]string, len(users))
	for i, u := range users {
		wantNames[i] = u.Name
	}
	require.ElementsMatch(t, wantNames, names)

	ids, err := pgxs.ForEachRow(t.Context(), roleDB, scanID,
		`SELECT id FROM {schema}.users WHERE age >= $1`, 0)
	require.NoError(t, err)
	wantIDs := make([]string, len(users))
	for i, u := range users {
		wantIDs[i] = string(u.ID)
	}
	require.ElementsMatch(t, wantIDs, ids)
}

func TestClient_Ping(t *testing.T) {
	env := newTestEnv(t)

	require.NoError(t, env.client.Ping(t.Context()))
	require.NoError(t, env.client.PingRole(t.Context(), pgxs.RoleMaster))
	require.NoError(t, env.client.PingRole(t.Context(), pgxs.RoleSync))
	require.NoError(t, env.client.PingRole(t.Context(), pgxs.RoleAsync))

	err := env.client.PingRole(t.Context(), invalidRole)
	require.ErrorIs(t, err, pgxs.ErrInvalidRole)
}

func TestClient_StatsForRole(t *testing.T) {
	env := newTestEnv(t)

	for _, role := range []pgxs.ClusterRole{pgxs.RoleMaster, pgxs.RoleSync, pgxs.RoleAsync} {
		t.Run(role.String(), func(t *testing.T) {
			stats := env.client.StatsForRole(role)
			require.Len(t, stats, 2)
			for _, shard := range []string{"shard_1", "shard_2"} {
				st, ok := stats[shard]
				require.True(t, ok)
				require.NotNil(t, st)
				require.GreaterOrEqual(t, st.MaxConns(), int32(1))
			}

			roleDB, err := env.client.WithRole(role)
			require.NoError(t, err)
			require.Len(t, roleDB.Stats(), 2)
			require.Len(t, roleDB.StatsForRole(role), 2)
		})
	}

	t.Run("invalid role", func(t *testing.T) {
		require.Empty(t, env.client.StatsForRole(invalidRole))
	})
}
