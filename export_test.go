package pgxs

import (
	"strconv"

	"github.com/jackc/pgx/v5"
)

// Файл содержит только тестовые хелперы (компилируется лишь при go test).
// Они позволяют внешним тестам package pgxs_test работать с внутренними
// деталями клиента без импорта пакета pgxs из пакета mocks.

// NewTestClient создаёт Client без реальных пулов для тестов.
func NewTestClient(cfg Config, mapping Mapping, wrapPool WrapPool) *Client {
	schemaNames := make([]string, cfg.Buckets)
	for i := range int(cfg.Buckets) {
		schemaNames[i] = cfg.SchemaPrefix + strconv.Itoa(i)
	}
	return &Client{
		config:      &cfg,
		mapping:     mapping,
		wrapPool:    wrapPool,
		concurrency: 2,
		schemaNames: schemaNames,
		lifecycle:   &clientLifecycle{},
	}
}

// NewTestClientWithReplacer создаёт Client с кастомной заменой схемы для тестов.
func NewTestClientWithReplacer(replacer func(sql, schema string) string) *Client {
	return &Client{schemaReplacer: replacer, lifecycle: &clientLifecycle{}}
}

// SetBatchTxForTest устанавливает batchTx для тестов.
func SetBatchTxForTest(c *Client, enabled bool) {
	c.batchTx = enabled
}

// GetPoolByBucketForTest вызывает внутренний getPoolByBucket.
func GetPoolByBucketForTest(c *Client, bucketID BucketID) (Pool, string, error) {
	return c.getPoolByBucket(bucketID)
}

// NewWrapTxForTest создаёт wrapTx для тестов.
func NewWrapTxForTest(tx pgx.Tx, schema string, client *Client) pgx.Tx {
	return &wrapTx{tx: tx, schema: schema, client: client, role: RoleMaster}
}

// UnwrapTxForTest возвращает внутреннюю транзакцию и схему wrapTx.
func UnwrapTxForTest(tx pgx.Tx) (pgx.Tx, string, bool) {
	w, ok := tx.(*wrapTx)
	if !ok {
		return nil, "", false
	}
	return w.tx, w.schema, true
}

// NewWrapPoolForTest создаёт wrapPool с заданными мастер-пулами для тестов.
func NewWrapPoolForTest(pools map[string]Pool) WrapPool {
	return &wrapPool{pools: masterPoolMap(pools)}
}

// NewWrapPoolForRolesTest создаёт wrapPool с пулами для нескольких ролей.
func NewWrapPoolForRolesTest(pools map[ClusterRole]map[string]Pool) WrapPool {
	all := make(map[poolKey]Pool)
	for role, byShard := range pools {
		for shard, pool := range byShard {
			all[poolKey{shard: shard, role: role}] = pool
		}
	}
	return &wrapPool{pools: all}
}

func masterPoolMap(pools map[string]Pool) map[poolKey]Pool {
	out := make(map[poolKey]Pool, len(pools))
	for shard, pool := range pools {
		out[poolKey{shard: shard, role: RoleMaster}] = pool
	}
	return out
}

// WrapPoolPoolsForTest возвращает карту мастер-пулов wrapPool для тестов.
func WrapPoolPoolsForTest(wp WrapPool) map[string]Pool {
	p, ok := wp.(*wrapPool)
	if !ok || p.pools == nil {
		return nil
	}
	out := make(map[string]Pool)
	for key, pool := range p.pools {
		if key.role == RoleMaster {
			out[key.shard] = pool
		}
	}
	return out
}

// WrapPoolRolePoolsForTest возвращает карту пулов роли wrapPool для тестов.
func WrapPoolRolePoolsForTest(wp WrapPool, role ClusterRole) map[string]Pool {
	p, ok := wp.(*wrapPool)
	if !ok || p.pools == nil {
		return nil
	}
	out := make(map[string]Pool)
	for key, pool := range p.pools {
		if key.role == role {
			out[key.shard] = pool
		}
	}
	return out
}

// NewMappingForTest создаёт Mapping для тестов.
func NewMappingForTest(cfg *Config) (Mapping, error) {
	return newMapping(cfg)
}

// CloneConfigForTest возвращает глубокую копию конфига для тестов.
func CloneConfigForTest(cfg Config) Config {
	return cfg.clone()
}

// NewErrorRowForTest создаёт pgx.Row с заданной ошибкой для тестов.
func NewErrorRowForTest(err error) pgx.Row {
	return &errorRow{err: err}
}

// BatchTxForTest возвращает значение batchTx для тестов.
func BatchTxForTest(c *Client) bool {
	return c.batchTx
}

// PoolOptionsForTest возвращает применённые PoolOption для тестов.
func PoolOptionsForTest(c *Client) []PoolOption {
	return c.poolOpts
}
