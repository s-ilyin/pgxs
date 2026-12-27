package pgxs

import (
	"context"
	"runtime"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Убеждаемся на этапе компиляции, что *Client реализует публичные интерфейсы.
var (
	_ BatchRunner = (*Client)(nil)
	_ Sharder     = (*Client)(nil)
	_ pgx.Tx      = (*wrapTx)(nil)
)

// Client — основной маршрутизатор запросов по шардам.
type Client struct {
	config         *Config
	mapping        Mapping
	wrapPool       WrapPool
	schemaReplacer func(string, string) string
	poolOpts       []PoolOption
	concurrency    int
	batchTx        bool
	schemaNames    []string
	observer       Observer
	role           ClusterRole

	// lifecycle хранит состояние open/draining/closed, счётчик in-flight
	// операций и каналы синхронизации Shutdown.
	// Указатель разделяется всеми role-bound представлениями *Client,
	// созданными через WithRole: они используют общие пулы и lifecycle.
	lifecycle *clientLifecycle
}

// ClientOption — функциональная опция для клиента.
type ClientOption func(*Client)

// WithConcurrency устанавливает максимальное число одновременно обрабатываемых
// шардов в массовых операциях. Значения <= 0 игнорируются.
func WithConcurrency(n int) ClientOption {
	return func(c *Client) {
		if n > 0 {
			c.concurrency = n
		}
	}
}

// WithBatchTx включает выполнение батча в транзакции на каждом шарде.
func WithBatchTx(enabled bool) ClientOption {
	return func(c *Client) {
		c.batchTx = enabled
	}
}

// WithSchemaReplacer позволяет задать кастомную функцию замены {schema} в SQL.
func WithSchemaReplacer(fn func(sql, schema string) string) ClientOption {
	return func(c *Client) {
		c.schemaReplacer = fn
	}
}

// WithPoolOptions передаёт настройки пула в клиент.
func WithPoolOptions(opts ...PoolOption) ClientOption {
	return func(c *Client) {
		c.poolOpts = append(c.poolOpts, opts...)
	}
}

// DefaultConcurrency возвращает число одновременных шардов по умолчанию.
func DefaultConcurrency(shards int) int {
	gmp := runtime.GOMAXPROCS(0) // учитывает cgroup limits
	want := min(max(gmp*2, 4), 8)
	if shards < want {
		return shards
	}
	return want
}

// New создаёт новый клиент с заданным конфигом и опциями.
// Конфиг передаётся по значению и глубоко копируется (включая срезы Shards и
// Mapping), поэтому последующие изменения исходной структуры не влияют на клиент.
func New(ctx context.Context, cfg Config, opts ...ClientOption) (*Client, error) {
	cfg = cfg.clone()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	mapping, err := newMapping(&cfg)
	if err != nil {
		return nil, err
	}

	c := &Client{
		config:      &cfg,
		mapping:     mapping,
		concurrency: DefaultConcurrency(len(cfg.Shards)),
		batchTx:     true,
		poolOpts:    []PoolOption{},
		lifecycle:   &clientLifecycle{},
	}
	for _, opt := range opts {
		opt(c)
	}
	wrapPool, err := newPool(ctx, &cfg, c.poolOpts...)
	if err != nil {
		return nil, err
	}
	c.wrapPool = wrapPool

	c.schemaNames = make([]string, cfg.Buckets)
	for i := range int(cfg.Buckets) {
		c.schemaNames[i] = cfg.SchemaPrefix + strconv.Itoa(i)
	}

	return c, nil
}

// Stats возвращает статистику пулов роли этого представления *Client по шардам.
// Для корневого клиента это RoleMaster; для представления из WithRole —
// выбранная роль. Для статистики конкретной роли используйте StatsForRole.
func (c *Client) Stats() map[string]*pgxpool.Stat {
	return c.StatsForRole(c.role)
}

// StatsForRole возвращает статистику пулов указанной роли по шардам.
// Для неизвестной роли или при отсутствии пулов возвращает пустую map.
func (c *Client) StatsForRole(role ClusterRole) map[string]*pgxpool.Stat {
	if c.wrapPool == nil || !role.valid() {
		return map[string]*pgxpool.Stat{}
	}
	return c.wrapPool.StatsForRole(role)
}

// ---- Вспомогательные методы ----

// resolve возвращает имя шарда и имя схемы для бакета.
func (c *Client) resolve(bucketID BucketID) (shardName, schemaName string, err error) {
	shard, err := c.ShardFor(bucketID)
	if err != nil {
		return "", "", err
	}
	return shard, c.SchemaFor(bucketID), nil
}

// replaceSchema подставляет имя схемы в SQL: через кастомный replacer или
// заменой BucketPattern по умолчанию.
func (c *Client) replaceSchema(sql, schema string) string {
	if c.schemaReplacer != nil {
		return c.schemaReplacer(sql, schema)
	}
	return strings.ReplaceAll(sql, BucketPattern, schema)
}

// bucketTargetForRole возвращает шард, схему и пул указанной роли для бакета.
func (c *Client) bucketTargetForRole(
	bucketID BucketID,
	role ClusterRole,
) (shard, schema string, pool Pool, err error) {
	// Во время draining/closed клиента не создаём новые объекты Bucket:
	// вызывающий должен получить ErrClientClosed, а не ошибку пула/маппинга.
	if err := c.ensureOpen(); err != nil {
		return "", "", nil, err
	}
	shard, schema, err = c.resolve(bucketID)
	if err != nil {
		return "", "", nil, err
	}
	pool, err = c.wrapPool.GetPool(shard, role)
	if err != nil {
		return "", "", nil, err
	}
	return shard, schema, pool, nil
}

// bucketTarget возвращает шард, схему и пул роли этого клиента для бакета.
func (c *Client) bucketTarget(bucketID BucketID) (shard, schema string, pool Pool, err error) {
	return c.bucketTargetForRole(bucketID, c.role)
}

// getPoolByBucket возвращает пул и имя схемы для бакета на роли этого клиента.
func (c *Client) getPoolByBucket(bucketID BucketID) (Pool, string, error) {
	_, schema, pool, err := c.bucketTarget(bucketID)
	if err != nil {
		return nil, "", err
	}
	return pool, schema, nil
}
