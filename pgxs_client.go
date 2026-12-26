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

// Client – основной маршрутизатор запросов по шардам.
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

	// lifecycle хранит состояние open/draining/closed, счётчик in-flight
	// операций и каналы синхронизации Shutdown.
	// Нулевое значение = StateOpen, поэтому тестовые клиенты не требуют init.
	lifecycle clientLifecycle
}

// ClientOption – функциональная опция для клиента.
type ClientOption func(*Client)

// WithConcurrency устанавливает максимальное число одновременных запросов при параллельных запросах.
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

// Stats возвращает статистику по пулам всех шардов.
func (c *Client) Stats() map[string]*pgxpool.Stat {
	return c.wrapPool.Stats()
}

// ---- Вспомогательные методы ----

func (c *Client) resolve(bucketID BucketID) (shardName, schemaName string, err error) {
	shard, err := c.ShardFor(bucketID)
	if err != nil {
		return "", "", err
	}
	return shard, c.SchemaFor(bucketID), nil
}

func (c *Client) replaceSchema(sql, schema string) string {
	if c.schemaReplacer != nil {
		return c.schemaReplacer(sql, schema)
	}
	return strings.ReplaceAll(sql, BucketPattern, schema)
}

func (c *Client) bucketTarget(bucketID BucketID) (shard, schema string, pool Pool, err error) {
	// Во время draining/closed клиента не резолвим новые ручки: вызывающий
	// должен получить ErrClientClosed, а не ошибку пула/маппинга.
	if err := c.ensureOpen(); err != nil {
		return "", "", nil, err
	}
	shard, schema, err = c.resolve(bucketID)
	if err != nil {
		return "", "", nil, err
	}
	pool, err = c.wrapPool.GetPool(shard)
	if err != nil {
		return "", "", nil, err
	}
	return shard, schema, pool, nil
}

func (c *Client) getPoolByBucket(bucketID BucketID) (Pool, string, error) {
	_, schema, pool, err := c.bucketTarget(bucketID)
	if err != nil {
		return nil, "", err
	}
	return pool, schema, nil
}
