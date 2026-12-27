//go:build pgxs_integration

package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

const (
	envShard1DSN      = "PG_SHARD_1_DSN"
	envShard2DSN      = "PG_SHARD_2_DSN"
	envShard1SyncDSN  = "PG_SHARD_1_SYNC_DSN"
	envShard1AsyncDSN = "PG_SHARD_1_ASYNC_DSN"
	envShard2SyncDSN  = "PG_SHARD_2_SYNC_DSN"
	envShard2AsyncDSN = "PG_SHARD_2_ASYNC_DSN"

	testBuckets      = pgxs.MaxBucketID(4)
	testSchemaPrefix = "bucket_"
)

const (
	insertUserSQL     = `INSERT INTO {schema}.users (id, name, age) VALUES ($1, $2, $3)`
	selectUserSQL     = `SELECT id, name, age FROM {schema}.users WHERE id = $1`
	selectAllUsersSQL = `SELECT id, name, age FROM {schema}.users ORDER BY id`
)

var (
	errTestCallback = errors.New("test callback error")
	errTestScan     = errors.New("test scan error")
)

// testKey — тестовый ключ, реализующий pgxs.Prehasher.
type testKey string

func (k testKey) Prehash() []byte { return []byte(k) }

// testUser — модель строки таблицы users.
type testUser struct {
	ID   testKey
	Name string
	Age  int
}

// testEnv — интеграционное окружение: клиент pgxs и отдельные пулы для
// проверки данных напрямую в PostgreSQL.
//
// ВАЖНО: интеграционные тесты не используют t.Parallel(), потому что работают
// с общими таблицами bucket_*.users и очищают их через TRUNCATE.
type testEnv struct {
	client  *pgxs.Client
	buckets map[pgxs.BucketID]*pgxpool.Pool
	pools   map[string]*pgxpool.Pool
}

func newTestEnv(t *testing.T, opts ...pgxs.ClientOption) *testEnv {
	t.Helper()

	dsn1 := requireEnv(t, envShard1DSN)
	dsn2 := requireEnv(t, envShard2DSN)

	return newTestEnvWithConfig(t, testConfig(dsn1, dsn2), opts...)
}

func newTestEnvWithConfig(t *testing.T, cfg pgxs.Config, opts ...pgxs.ClientOption) *testEnv {
	t.Helper()

	for _, shard := range cfg.Shards {
		switch shard.Name {
		case "shard_1":
			ensureMigrations(t, shard.MasterDSN, "pg_shard_1.sql")
		case "shard_2":
			ensureMigrations(t, shard.MasterDSN, "pg_shard_2.sql")
		}
	}

	ctx := t.Context()
	clientOpts := append([]pgxs.ClientOption{
		pgxs.WithConcurrency(4),
		pgxs.WithBatchTx(true),
	}, opts...)

	client, err := pgxs.New(ctx, cfg, clientOpts...)
	require.NoError(t, err)

	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := client.Shutdown(shutdownCtx); err != nil {
			t.Errorf("pgxs shutdown: %v", err)
		}
	})

	pools := make(map[string]*pgxpool.Pool, len(cfg.Shards))
	for _, shard := range cfg.Shards {
		pool, err := pgxpool.New(ctx, shard.MasterDSN)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		require.NoError(t, pool.Ping(ctx))
		pools[shard.Name] = pool
	}

	buckets := make(map[pgxs.BucketID]*pgxpool.Pool, cfg.Buckets)
	for _, m := range cfg.Mapping {
		buckets[m.Bucket] = pools[m.Shard]
	}

	return &testEnv{
		client:  client,
		buckets: buckets,
		pools:   pools,
	}
}

// testConfig собирает конфигурацию из двух шардов и четырёх бакетов.
// DSN реплик берутся из окружения, а если не заданы — совпадают с мастером:
// это проверяет создание пулов ролей и маршрутизацию без отдельного standby.
func testConfig(dsn1, dsn2 string) pgxs.Config {
	return testConfigWithRoles(
		dsn1,
		envOrDefault(envShard1SyncDSN, dsn1),
		envOrDefault(envShard1AsyncDSN, dsn1),
		dsn2,
		envOrDefault(envShard2SyncDSN, dsn2),
		envOrDefault(envShard2AsyncDSN, dsn2),
	)
}

func testConfigWithRoles(master1, sync1, async1, master2, sync2, async2 string) pgxs.Config {
	return pgxs.Config{
		Buckets:      testBuckets,
		SchemaPrefix: testSchemaPrefix,
		Shards: []pgxs.Shard{
			{Name: "shard_1", MasterDSN: master1, SyncDSN: sync1, AsyncDSN: async1},
			{Name: "shard_2", MasterDSN: master2, SyncDSN: sync2, AsyncDSN: async2},
		},
		Mapping: []pgxs.BucketMapping{
			{Bucket: 0, Shard: "shard_1"},
			{Bucket: 1, Shard: "shard_1"},
			{Bucket: 2, Shard: "shard_2"},
			{Bucket: 3, Shard: "shard_2"},
		},
	}
}

func requireEnv(t *testing.T, key string) string {
	t.Helper()

	dsn := os.Getenv(key)
	require.NotEmptyf(t, dsn, "environment variable %s is required for integration tests", key)
	return dsn
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// readOnlyDSN возвращает DSN, в котором все сессии по умолчанию открываются
// в режиме read-only. Так в интеграционных тестах имитируется реплика:
// запись через такой DSN падает с SQLSTATE 25006, а чтение работает.
func readOnlyDSN(t *testing.T, dsn string) string {
	t.Helper()

	u, err := url.Parse(dsn)
	require.NoError(t, err)
	require.NotEmpty(t, u.Scheme, "DSN must be a URL")

	q := u.Query()
	q.Set("options", "-c default_transaction_read_only=on")
	u.RawQuery = q.Encode()
	return u.String()
}

func schemaName(bucket pgxs.BucketID) string {
	return testSchemaPrefix + bucket.String()
}

func bucketForKey(key testKey) pgxs.BucketID {
	return pgxs.BucketIdFromHash(key.Prehash(), testBuckets)
}

// keysForBucket подбирает n ключей, попадающих в указанный бакет.
func keysForBucket(prefix string, bucket pgxs.BucketID, n int) []testKey {
	keys := make([]testKey, 0, n)
	for i := 0; len(keys) < n; i++ {
		key := testKey(fmt.Sprintf("%s-%d", prefix, i))
		if bucketForKey(key) == bucket {
			keys = append(keys, key)
		}
	}
	return keys
}

// usersForBucket создаёт n пользователей, попадающих в указанный бакет.
func usersForBucket(prefix string, bucket pgxs.BucketID, n int) []testUser {
	keys := keysForBucket(prefix, bucket, n)
	users := make([]testUser, len(keys))
	for i, key := range keys {
		users[i] = testUser{
			ID:   key,
			Name: "name-" + string(key),
			Age:  i + 20,
		}
	}
	return users
}

var (
	migrateMu sync.Mutex
	migrated  = map[string]bool{}
)

// ensureMigrations применяет SQL-файл миграции один раз на DSN в рамках
// тестового процесса. Файлы идемпотентны (IF NOT EXISTS).
func ensureMigrations(t *testing.T, dsn, file string) {
	t.Helper()

	migrateMu.Lock()
	defer migrateMu.Unlock()

	key := dsn + "|" + file
	if migrated[key] {
		return
	}

	ctx := t.Context()
	cfg, err := pgx.ParseConfig(dsn)
	require.NoError(t, err)
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol

	conn, err := pgx.ConnectConfig(ctx, cfg)
	require.NoError(t, err)
	defer func() { _ = conn.Close(ctx) }()

	sqlBytes, err := os.ReadFile(filepath.Join("migrations", file))
	require.NoError(t, err)
	_, err = conn.Exec(ctx, string(sqlBytes))
	require.NoError(t, err)

	migrated[key] = true
}

// reset очищает таблицы перед сабтестом и повторно после него.
func (e *testEnv) reset(t *testing.T) {
	t.Helper()

	e.truncateAll(t)
	t.Cleanup(func() { e.truncateAll(t) })
}

func (e *testEnv) truncateAll(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for bucket, pool := range e.buckets {
		query := fmt.Sprintf("TRUNCATE TABLE %s.users CASCADE", schemaName(bucket))
		_, err := pool.Exec(ctx, query)
		require.NoError(t, err)
	}
}

func (e *testEnv) insert(t *testing.T, bucket pgxs.BucketID, users ...testUser) {
	t.Helper()

	pool, ok := e.buckets[bucket]
	require.Truef(t, ok, "no verification pool for bucket %d", bucket)

	query := fmt.Sprintf("INSERT INTO %s.users (id, name, age) VALUES ($1, $2, $3)", schemaName(bucket))
	for _, u := range users {
		_, err := pool.Exec(t.Context(), query, string(u.ID), u.Name, u.Age)
		require.NoError(t, err)
	}
}

// count возвращает число строк в бакете: всех, если ids не переданы,
// или только с указанными id.
func (e *testEnv) count(t *testing.T, bucket pgxs.BucketID, ids ...testKey) int {
	t.Helper()

	pool, ok := e.buckets[bucket]
	require.Truef(t, ok, "no verification pool for bucket %d", bucket)

	query := fmt.Sprintf("SELECT COUNT(*) FROM %s.users", schemaName(bucket))
	var (
		count int
		err   error
	)
	if len(ids) == 0 {
		err = pool.QueryRow(t.Context(), query).Scan(&count)
	} else {
		raw := make([]string, len(ids))
		for i, id := range ids {
			raw[i] = string(id)
		}
		err = pool.QueryRow(t.Context(), query+" WHERE id::text = ANY($1)", raw).Scan(&count)
	}
	require.NoError(t, err)
	return count
}

func (e *testEnv) totalUsers(t *testing.T) int {
	t.Helper()

	total := 0
	for bucket := range e.buckets {
		total += e.count(t, bucket)
	}
	return total
}

func (e *testEnv) getUser(t *testing.T, bucket pgxs.BucketID, id testKey) (testUser, error) {
	t.Helper()

	pool, ok := e.buckets[bucket]
	require.Truef(t, ok, "no verification pool for bucket %d", bucket)

	var (
		rawID string
		u     testUser
	)
	query := fmt.Sprintf("SELECT id, name, age FROM %s.users WHERE id = $1", schemaName(bucket))
	err := pool.QueryRow(t.Context(), query, string(id)).Scan(&rawID, &u.Name, &u.Age)
	if err != nil {
		return testUser{}, err
	}
	u.ID = testKey(rawID)
	return u, nil
}

func (e *testEnv) mustGetUser(t *testing.T, bucket pgxs.BucketID, id testKey) testUser {
	t.Helper()

	u, err := e.getUser(t, bucket, id)
	require.NoError(t, err)
	return u
}

func (e *testEnv) assertUserAbsent(t *testing.T, bucket pgxs.BucketID, id testKey) {
	t.Helper()

	_, err := e.getUser(t, bucket, id)
	require.ErrorIs(t, err, pgx.ErrNoRows)
}

// scanTestUsers вычитывает строки users из результата запроса.
func scanTestUsers(t *testing.T, rows pgx.Rows) []testUser {
	t.Helper()
	defer rows.Close()

	var users []testUser
	for rows.Next() {
		var (
			rawID string
			u     testUser
		)
		require.NoError(t, rows.Scan(&rawID, &u.Name, &u.Age))
		u.ID = testKey(rawID)
		users = append(users, u)
	}
	require.NoError(t, rows.Err())
	return users
}
