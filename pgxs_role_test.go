package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const testInvalidRole = pgxs.ClusterRole(99)

func roleTestConfig(shards ...pgxs.Shard) pgxs.Config {
	return pgxs.Config{
		Buckets:      4,
		SchemaPrefix: "bucket_",
		Shards:       shards,
		Mapping: []pgxs.BucketMapping{
			{Bucket: 0, Shard: "shard_1"},
			{Bucket: 1, Shard: "shard_1"},
			{Bucket: 2, Shard: "shard_2"},
			{Bucket: 3, Shard: "shard_2"},
		},
	}
}

func TestConfig_ValidateRoles(t *testing.T) {
	t.Parallel()

	t.Run("valid master with replicas", func(t *testing.T) {
		t.Parallel()
		cfg := roleTestConfig(
			pgxs.Shard{
				Name:      "shard_1",
				MasterDSN: "postgres://user:pass@localhost:5432/db",
				SyncDSN:   "postgres://user:pass@localhost:5433/db",
				AsyncDSN:  "postgres://user:pass@localhost:5434/db",
			},
			pgxs.Shard{Name: "shard_2", MasterDSN: "postgres://user:pass@localhost:5432/db2"},
		)
		require.NoError(t, cfg.Validate())
	})

	t.Run("whitespace sync DSN is invalid", func(t *testing.T) {
		t.Parallel()
		cfg := roleTestConfig(
			pgxs.Shard{Name: "shard_1", MasterDSN: "postgres://localhost/db", SyncDSN: "   "},
			pgxs.Shard{Name: "shard_2", MasterDSN: "postgres://localhost/db2"},
		)
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "sync DSN empty")
	})

	t.Run("whitespace async DSN is invalid", func(t *testing.T) {
		t.Parallel()
		cfg := roleTestConfig(
			pgxs.Shard{Name: "shard_1", MasterDSN: "postgres://localhost/db"},
			pgxs.Shard{Name: "shard_2", MasterDSN: "postgres://localhost/db2", AsyncDSN: " \t "},
		)
		err := cfg.Validate()
		require.Error(t, err)
		require.Contains(t, err.Error(), "async DSN empty")
	})

	t.Run("LoadConfig reads replica DSNs", func(t *testing.T) {
		t.Parallel()
		raw := `{
			"Buckets": 4,
			"SchemaPrefix": "bucket_",
			"Shards": [{
				"Name": "shard_1",
				"MasterDSN": "postgres://localhost/master",
				"SyncDSN": "postgres://localhost/sync",
				"AsyncDSN": "postgres://localhost/async"
			}],
			"Mapping": [
				{"Bucket": 0, "Shard": "shard_1"},
				{"Bucket": 1, "Shard": "shard_1"},
				{"Bucket": 2, "Shard": "shard_1"},
				{"Bucket": 3, "Shard": "shard_1"}
			]
		}`
		cfg, err := pgxs.LoadConfig(strings.NewReader(raw))
		require.NoError(t, err)
		require.Equal(t, "postgres://localhost/sync", cfg.Shards[0].SyncDSN)
		require.Equal(t, "postgres://localhost/async", cfg.Shards[0].AsyncDSN)

		clone := pgxs.CloneConfigForTest(cfg)
		require.Equal(t, "postgres://localhost/sync", clone.Shards[0].SyncDSN)
		require.Equal(t, "postgres://localhost/async", clone.Shards[0].AsyncDSN)
	})
}

func TestNew_InvalidReplicaDSNFailsBeforeConnecting(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		shard pgxs.Shard
		role  string
	}{
		{
			name: "sync",
			shard: pgxs.Shard{
				Name:      "shard_1",
				MasterDSN: "postgres://user:pass@localhost:5432/db",
				SyncDSN:   "invalid-dsn://%%%",
			},
			role: "sync",
		},
		{
			name: "async",
			shard: pgxs.Shard{
				Name:      "shard_1",
				MasterDSN: "postgres://user:pass@localhost:5432/db",
				AsyncDSN:  "invalid-dsn://%%%",
			},
			role: "async",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := roleTestConfig(tc.shard)
			// Вторая shard_2 нужна только для валидного маппинга; мастер-DSN
			// заведомо недоступен, но ошибка парсинга реплики должна возникнуть
			// раньше любых сетевых подключений.
			cfg.Shards = append(cfg.Shards, pgxs.Shard{
				Name:      "shard_2",
				MasterDSN: "postgres://user:pass@localhost:1/db2",
			})

			client, err := pgxs.New(context.Background(), cfg)
			require.Error(t, err)
			require.Nil(t, client)
			require.Contains(t, err.Error(), "failed to parse DSN")
			require.Contains(t, err.Error(), "("+tc.role+")")
		})
	}
}

func TestClient_WithRole(t *testing.T) {
	t.Parallel()

	t.Run("client role is master", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		require.Equal(t, pgxs.RoleMaster, cm.Role())
	})

	t.Run("invalid role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		_, err := cm.WithRole(testInvalidRole)
		require.ErrorIs(t, err, pgxs.ErrInvalidRole)
		require.Contains(t, err.Error(), testInvalidRole.String())
	})

	t.Run("sync and async roles configured", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)

		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)
		require.NotSame(t, cm.Client, syncDB)
		require.Equal(t, pgxs.RoleSync, syncDB.Role())
		// Исходный клиент сохраняет свою роль.
		require.Equal(t, pgxs.RoleMaster, cm.Role())

		asyncDB, err := cm.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleAsync, asyncDB.Role())

		masterDB, err := cm.WithRole(pgxs.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleMaster, masterDB.Role())

		// WithRole можно вызывать на представлении, роль представления не меняется.
		fromSync, err := syncDB.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleAsync, fromSync.Role())
		require.Equal(t, pgxs.RoleSync, syncDB.Role())
	})

	t.Run("role not configured for any shard", func(t *testing.T) {
		t.Parallel()
		cfg := roleTestConfig(
			pgxs.Shard{Name: "shard_1", MasterDSN: "postgres://localhost/db1"},
			pgxs.Shard{Name: "shard_2", MasterDSN: "postgres://localhost/db2"},
		)
		client := pgxs.NewTestClient(cfg, nil, nil)

		_, err := client.WithRole(pgxs.RoleSync)
		require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)
		require.Contains(t, err.Error(), "sync")

		// Для мастера WithRole не требует настроенных реплик и доступен всегда.
		master, err := client.WithRole(pgxs.RoleMaster)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleMaster, master.Role())
	})

	t.Run("nil config does not panic for replica role", func(t *testing.T) {
		t.Parallel()
		client := pgxs.NewTestClientWithReplacer(nil)
		_, err := client.WithRole(pgxs.RoleSync)
		require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)
	})
}

func TestWrapPool_Roles(t *testing.T) {
	t.Parallel()

	t.Run("returns pool per role and reports missing role", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)
		asyncPool := mocks.NewPoolMock(t)

		wp := pgxs.NewWrapPoolForRolesTest(map[pgxs.ClusterRole]map[string]pgxs.Pool{
			pgxs.RoleMaster: {"shard_1": master},
			pgxs.RoleSync:   {"shard_1": syncPool},
			pgxs.RoleAsync:  {"shard_1": asyncPool},
		})

		gotMaster, err := wp.GetPool("shard_1", pgxs.RoleMaster)
		require.NoError(t, err)
		require.Same(t, master, gotMaster)

		gotSync, err := wp.GetPool("shard_1", pgxs.RoleSync)
		require.NoError(t, err)
		require.Same(t, syncPool, gotSync)

		gotAsync, err := wp.GetPool("shard_1", pgxs.RoleAsync)
		require.NoError(t, err)
		require.Same(t, asyncPool, gotAsync)

		// Роль не настроена для этого шарда — без fallback на мастер.
		_, err = wp.GetPool("shard_2", pgxs.RoleSync)
		require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)
		require.Contains(t, err.Error(), "shard_2")
		require.Contains(t, err.Error(), "sync")

		_, err = wp.GetPool("shard_1", testInvalidRole)
		require.ErrorIs(t, err, pgxs.ErrInvalidRole)
	})

	t.Run("stats are separated by role", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)

		master.EXPECT().Stat().Return((*pgxpool.Stat)(nil)).Once()
		syncPool.EXPECT().Stat().Return((*pgxpool.Stat)(nil)).Once()

		wp := pgxs.NewWrapPoolForRolesTest(map[pgxs.ClusterRole]map[string]pgxs.Pool{
			pgxs.RoleMaster: {"shard_1": master},
			pgxs.RoleSync:   {"shard_1": syncPool},
		})

		masterStats := wp.Stats()
		require.Len(t, masterStats, 1)
		require.Contains(t, masterStats, "shard_1")

		syncStats := wp.StatsForRole(pgxs.RoleSync)
		require.Len(t, syncStats, 1)
		require.Contains(t, syncStats, "shard_1")

		require.Empty(t, wp.StatsForRole(pgxs.RoleAsync))
		require.Empty(t, wp.StatsForRole(testInvalidRole))
	})

	t.Run("close closes all role pools and rejects all roles", func(t *testing.T) {
		t.Parallel()
		master := mocks.NewPoolMock(t)
		syncPool := mocks.NewPoolMock(t)
		asyncPool := mocks.NewPoolMock(t)

		master.EXPECT().Close().Once()
		syncPool.EXPECT().Close().Once()
		asyncPool.EXPECT().Close().Once()

		wp := pgxs.NewWrapPoolForRolesTest(map[pgxs.ClusterRole]map[string]pgxs.Pool{
			pgxs.RoleMaster: {"shard_1": master},
			pgxs.RoleSync:   {"shard_1": syncPool},
			pgxs.RoleAsync:  {"shard_1": asyncPool},
		})
		wp.Close()

		for _, role := range []pgxs.ClusterRole{pgxs.RoleMaster, pgxs.RoleSync, pgxs.RoleAsync} {
			_, err := wp.GetPool("shard_1", role)
			require.ErrorIs(t, err, pgxs.ErrClientClosed)
			require.Empty(t, wp.StatsForRole(role))
		}
		require.Nil(t, pgxs.WrapPoolRolePoolsForTest(wp, pgxs.RoleSync))
	})
}

func TestClientWithRole_BucketOperations(t *testing.T) {
	t.Parallel()

	t.Run("resolve and exec use role pool and observer sees role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `INSERT INTO bucket_0.users (name) VALUES ($1)`, mock.Anything).
			Return(pgconn.NewCommandTag("INSERT 1"), nil).
			Once()

		bucket, err := syncDB.ResolveID(0)
		require.NoError(t, err)
		require.Equal(t, pgxs.RoleSync, bucket.Role())

		tag, err := bucket.Exec(t.Context(), `INSERT INTO {schema}.users (name) VALUES ($1)`, "Alice")
		require.NoError(t, err)
		require.Equal(t, "INSERT 1", tag.String())

		events := o.snapshot()
		require.Len(t, events, 1)
		require.Equal(t, pgxs.OperationInfo{
			Operation: pgxs.OpExec,
			Shard:     "shard_1",
			Bucket:    0,
			Schema:    "bucket_0",
			Role:      pgxs.RoleSync,
		}, events[0].info)
		require.NoError(t, events[0].err)
		require.Equal(t, 1, events[0].finishes)
	})

	t.Run("role convenience methods use selected role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().
			Exec(mock.Anything, `UPDATE bucket_0.users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()

		tag, err := syncDB.ExecBucket(t.Context(), 0, `UPDATE {schema}.users SET name = $1`, "Bob")
		require.NoError(t, err)
		require.Equal(t, "UPDATE 1", tag.String())
	})

	t.Run("tx and nested tx keep role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(1)).Return("shard_1", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleSync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()

		tx, err := syncDB.BeginBucket(t.Context(), 1)
		require.NoError(t, err)
		o.reset()

		cm.pgxTxMock.EXPECT().
			Exec(mock.Anything, `UPDATE bucket_1.users SET name = $1`, mock.Anything).
			Return(pgconn.NewCommandTag("UPDATE 1"), nil).
			Once()
		_, err = tx.Exec(t.Context(), `UPDATE {schema}.users SET name = $1`, "Alice")
		require.NoError(t, err)

		cm.pgxTxMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		nested, err := tx.Begin(t.Context())
		require.NoError(t, err)
		require.NotNil(t, nested)

		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()
		require.NoError(t, tx.Commit(t.Context()))

		events := o.snapshot()
		require.Len(t, events, 3)
		for _, ev := range events {
			require.Equal(t, pgxs.RoleSync, ev.info.Role)
			require.Equal(t, "shard_1", ev.info.Shard)
			require.Equal(t, pgxs.BucketID(1), ev.info.Bucket)
		}
		require.Equal(t, pgxs.OpExec, events[0].info.Operation)
		require.Equal(t, pgxs.OpBegin, events[1].info.Operation)
		require.Equal(t, pgxs.OpCommit, events[2].info.Operation)
	})

	t.Run("callback transaction uses selected role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(0)).Return("shard_1", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleAsync).
			Return(cm.poolMock, nil).
			Once()
		cm.poolMock.EXPECT().Begin(mock.Anything).Return(cm.pgxTxMock, nil).Once()
		cm.pgxTxMock.EXPECT().Commit(mock.Anything).Return(nil).Once()

		err = asyncDB.BeginBucketFunc(t.Context(), 0, func(tx pgx.Tx) error {
			require.NotNil(t, tx)
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("missing role on shard returns ErrRoleUnavailable", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		cm.mappingMock.EXPECT().GetShard(pgxs.BucketID(2)).Return("shard_2", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_2", pgxs.RoleSync).
			Return(nil, fmt.Errorf("shard %q role sync: %w", "shard_2", pgxs.ErrRoleUnavailable)).
			Once()

		_, err = syncDB.ResolveID(2)
		require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)
	})

	t.Run("nil key is rejected", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		_, err = syncDB.ResolveKey(nil)
		require.Error(t, err)
	})
}

func TestClientWithRole_BulkOperations(t *testing.T) {
	t.Parallel()

	t.Run("WithRole client implements BatchRunner and uses role pool", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		item := testPrehasher("sync-bulk-item")
		bucket := pgxs.BucketIdFromHash(item.Prehash(), cm.config.Buckets)

		cm.mappingMock.EXPECT().GetShard(bucket).Return("shard_1", nil).Once()
		cm.wrapPoolMock.EXPECT().
			GetPool("shard_1", pgxs.RoleSync).
			Return(nil, assert.AnError).
			Once()

		result, err := pgxs.Exec(
			t.Context(),
			syncDB,
			[]testPrehasher{item},
			func(p testPrehasher) []byte { return p.Prehash() },
			func(pgxs.BucketID, testPrehasher) (string, []any) {
				return `INSERT INTO {schema}.users (name) VALUES ($1)`, []any{"Alice"}
			},
		)
		require.Error(t, err)
		require.NotNil(t, result)
		require.ErrorIs(t, err, assert.AnError)
		require.Equal(t, pgxs.RoleSync, result.BatchResults["shard_1"].Role)
		require.ErrorIs(t, result.BatchResults["shard_1"].Err, assert.AnError)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Errs, 1)
		require.Equal(t, pgxs.RoleSync, multi.Errs[0].Role)
		require.Contains(t, multi.Errs[0].Error(), "shard shard_1 (sync):")

		// Master-пул не должен вызываться для представления WithRole.
		cm.wrapPoolMock.AssertNotCalled(t, "GetPool", "shard_1", pgxs.RoleMaster)
	})

	t.Run("batch and query errors carry role", func(t *testing.T) {
		t.Parallel()

		mapping := map[pgxs.BucketID]string{
			0: "shard_1",
			1: "shard_1",
			2: "shard_1",
			3: "shard_1",
		}

		t.Run("Exec", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(mapping), role: pgxs.RoleSync}
			db.run = func(context.Context, string, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			items := []shardErrorTestItem{{ID: "1"}, {ID: "2"}}
			result, err := pgxs.Exec(
				t.Context(),
				db,
				items,
				func(item shardErrorTestItem) []byte { return []byte(item.ID) },
				func(pgxs.BucketID, shardErrorTestItem) (string, []any) { return "SELECT 1", nil },
			)
			require.Error(t, err)
			require.NotNil(t, result)
			require.Equal(t, pgxs.RoleSync, result.BatchResults["shard_1"].Role)

			var shardErr *pgxs.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxs.RoleSync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard_1 (sync):")
			require.ErrorIs(t, err, assert.AnError)
		})

		t.Run("Query", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(mapping), role: pgxs.RoleAsync}
			db.run = func(context.Context, string, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			_, err := pgxs.Query(
				t.Context(),
				db,
				[]shardErrorTestItem{{ID: "1"}},
				func(item shardErrorTestItem) []byte { return []byte(item.ID) },
				func(pgxs.BucketID, shardErrorTestItem) (string, []any) { return "SELECT 1", nil },
				func(pgx.Rows) (string, error) { return "", nil },
			)
			require.Error(t, err)

			var shardErr *pgxs.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxs.RoleAsync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard_1 (async):")
		})

		t.Run("ForEachRow", func(t *testing.T) {
			t.Parallel()
			db := &roleFakeRunner{fakeRunner: newFakeRunner(mapping), role: pgxs.RoleAsync}
			db.run = func(context.Context, string, []queuedQuery, func(pgx.BatchResults, int) error) error {
				return assert.AnError
			}

			_, err := pgxs.ForEachRow(
				t.Context(),
				db,
				func(pgx.Rows) (string, error) { return "", nil },
				"SELECT 1",
			)
			require.Error(t, err)

			var shardErr *pgxs.ShardError
			require.ErrorAs(t, err, &shardErr)
			require.Equal(t, pgxs.RoleAsync, shardErr.Role)
			require.Contains(t, err.Error(), "shard shard_1 (async):")
		})
	})
}

type roleFakeRunner struct {
	*fakeRunner
	role pgxs.ClusterRole
}

func (r *roleFakeRunner) Role() pgxs.ClusterRole { return r.role }

func TestClient_PingRole(t *testing.T) {
	t.Parallel()

	t.Run("invalid role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		err := cm.PingRole(t.Context(), testInvalidRole)
		require.ErrorIs(t, err, pgxs.ErrInvalidRole)
	})

	t.Run("success observes role per shard", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		o := &testObserver{}
		pgxs.WithObserver(o)(cm.Client)

		pool2 := mocks.NewPoolMock(t)
		cm.wrapPoolMock.EXPECT().GetPool("shard_1", pgxs.RoleSync).Return(cm.poolMock, nil).Once()
		cm.wrapPoolMock.EXPECT().GetPool("shard_2", pgxs.RoleSync).Return(pool2, nil).Once()
		cm.poolMock.EXPECT().Ping(mock.Anything).Return(nil).Once()
		pool2.EXPECT().Ping(mock.Anything).Return(nil).Once()

		require.NoError(t, cm.PingRole(t.Context(), pgxs.RoleSync))

		events := o.snapshot()
		require.Len(t, events, 2)
		for _, ev := range events {
			require.Equal(t, pgxs.OpPing, ev.info.Operation)
			require.Equal(t, pgxs.RoleSync, ev.info.Role)
			require.NoError(t, ev.err)
			require.Equal(t, 1, ev.finishes)
		}
	})

	t.Run("WithRole client Ping reports unconfigured shard with role", func(t *testing.T) {
		t.Parallel()
		pool := mocks.NewPoolMock(t)
		pool.EXPECT().Ping(mock.Anything).Return(nil).Once()

		wp := pgxs.NewWrapPoolForRolesTest(map[pgxs.ClusterRole]map[string]pgxs.Pool{
			pgxs.RoleSync: {"shard_1": pool},
		})
		cfg := roleTestConfig(
			pgxs.Shard{Name: "shard_1", MasterDSN: "postgres://localhost/db1", SyncDSN: "postgres://localhost/db1s"},
			pgxs.Shard{Name: "shard_2", MasterDSN: "postgres://localhost/db2", SyncDSN: "postgres://localhost/db2s"},
		)
		client := pgxs.NewTestClient(cfg, mocks.NewMappingMock(t), wp)
		syncDB, err := client.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		err = syncDB.Ping(t.Context())
		require.Error(t, err)
		require.ErrorIs(t, err, pgxs.ErrRoleUnavailable)

		var multi *pgxs.MultiShardError
		require.ErrorAs(t, err, &multi)
		require.Len(t, multi.Shards(), 1)
		require.ErrorIs(t, multi.Shards()["shard_2"], pgxs.ErrRoleUnavailable)

		var shardErr *pgxs.ShardError
		require.ErrorAs(t, err, &shardErr)
		require.Equal(t, "shard_2", shardErr.Shard)
		require.Equal(t, pgxs.RoleSync, shardErr.Role)
		require.Contains(t, shardErr.Error(), "shard shard_2 (sync):")
	})
}

func TestClient_StatsForRole(t *testing.T) {
	t.Parallel()

	t.Run("client delegates role stats to pool manager", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		wantMaster := map[string]*pgxpool.Stat{"shard_1": nil}
		wantSync := map[string]*pgxpool.Stat{"shard_2": nil}

		cm.wrapPoolMock.EXPECT().StatsForRole(pgxs.RoleMaster).Return(wantMaster).Once()
		require.Equal(t, wantMaster, cm.Stats())

		cm.wrapPoolMock.EXPECT().StatsForRole(pgxs.RoleSync).Return(wantSync).Once()
		require.Equal(t, wantSync, cm.StatsForRole(pgxs.RoleSync))

		require.Empty(t, cm.StatsForRole(testInvalidRole))
	})

	t.Run("WithRole client Stats returns stats of its role", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)

		want := map[string]*pgxpool.Stat{"shard_1": nil}
		cm.wrapPoolMock.EXPECT().StatsForRole(pgxs.RoleAsync).Return(want).Once()
		require.Equal(t, want, asyncDB.Stats())
	})
}

func TestClientWithRole_SharedLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("shutdown root closes role views", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		syncDB, err := cm.WithRole(pgxs.RoleSync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, cm.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, cm.State())
		require.Equal(t, pgxs.StateClosed, syncDB.State())
		require.Equal(t, 0, syncDB.InFlight())

		_, err = syncDB.ResolveID(0)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		err = syncDB.Ping(t.Context())
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		_, err = syncDB.ResolveKey(testPrehasher("key"))
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
	})

	t.Run("shutdown role view closes shared client", func(t *testing.T) {
		t.Parallel()
		cm := clientMocks(t)
		asyncDB, err := cm.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)

		cm.wrapPoolMock.EXPECT().Close().Once()
		require.NoError(t, asyncDB.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, cm.State())

		_, err = cm.ResolveID(0)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		err = asyncDB.Ping(t.Context())
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
	})
}

func TestClusterRole_String(t *testing.T) {
	t.Parallel()

	require.Equal(t, "master", pgxs.RoleMaster.String())
	require.Equal(t, "sync", pgxs.RoleSync.String())
	require.Equal(t, "async", pgxs.RoleAsync.String())
	require.Equal(t, "ClusterRole(99)", testInvalidRole.String())
	require.Equal(t, pgxs.RoleMaster, pgxs.ClusterRole(0))
}

func TestShardError_RoleFormatting(t *testing.T) {
	t.Parallel()

	root := errors.New("boom")
	require.Equal(t, "shard shard_1 (sync): boom", (&pgxs.ShardError{
		Shard: "shard_1",
		Role:  pgxs.RoleSync,
		Err:   root,
	}).Error())
	require.Equal(t, "shard shard_1 (async): boom", (&pgxs.ShardError{
		Shard: "shard_1",
		Role:  pgxs.RoleAsync,
		Err:   root,
	}).Error())
	require.Equal(t, "shard shard_1: boom", (&pgxs.ShardError{
		Shard: "shard_1",
		Role:  pgxs.RoleMaster,
		Err:   root,
	}).Error())
}
