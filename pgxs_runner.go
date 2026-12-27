package pgxs

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Sharder — метаданные шардирования, необходимые массовым операциям.
type Sharder interface {
	// Buckets возвращает количество бакетов (схем).
	Buckets() MaxBucketID
	// ShardFor возвращает имя шарда для бакета.
	ShardFor(bucket BucketID) (string, error)
	// SchemaFor возвращает имя схемы для бакета.
	SchemaFor(bucket BucketID) string
	// ReplaceSchema подставляет имя схемы в SQL.
	ReplaceSchema(sql, schema string) string
}

// BatchRunner — исполнитель батчей по шардам.
// Его реализует *Client; репозитории могут принимать этот интерфейс
// (или собственный интерфейс с таким же набором методов), не завися от *Client.
type BatchRunner interface {
	Sharder
	// Concurrency возвращает максимальное число одновременно обрабатываемых шардов.
	Concurrency() int
	// RunBatch выполняет батч на одном шарде: получает соединение, при необходимости
	// открывает транзакцию, отправляет батч и передаёт результаты в consume.
	// build и consume вызываются один раз за запуск.
	RunBatch(
		ctx context.Context,
		shard string,
		build func(*pgx.Batch),
		consume func(br pgx.BatchResults, batchLen int) error,
	) error
}

// RunBatch реализует BatchRunner и выполняет батч на роли этого клиента.
// Для корневого *Client это RoleMaster; для представления из WithRole — его роль.
func (c *Client) RunBatch(
	ctx context.Context,
	shard string,
	build func(*pgx.Batch),
	consume func(br pgx.BatchResults, batchLen int) error,
) error {
	return c.runBatch(ctx, shard, c.role, build, consume)
}

// runBatch выполняет батч на указанном шарде и роли: при необходимости
// открывает транзакцию, отправляет батч и передаёт результаты в consume.
func (c *Client) runBatch(
	ctx context.Context,
	shard string,
	role ClusterRole,
	build func(*pgx.Batch),
	consume func(br pgx.BatchResults, batchLen int) error,
) (retErr error) {
	if build == nil {
		return errors.New("build func is nil")
	}
	if consume == nil {
		return errors.New("consume func is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Lease берётся до build: батч считается in-flight с момента начала
	// построения и до возврата из RunBatch. Это не даёт Shutdown пропустить
	// батч, который уже принят клиентом, но ещё не дошёл до пула.
	// Defer освободит lease и при ошибке, и при панике в build/consume.
	lease, err := c.acquireLease()
	if err != nil {
		return err
	}
	defer lease.Release()

	batch := &pgx.Batch{}
	build(batch)

	ctx, finish := c.startOperation(ctx, OperationInfo{
		Operation: OpBatch,
		Shard:     shard,
		Role:      role,
		BatchSize: batch.Len(),
	})
	defer func() {
		if p := recover(); p != nil {
			finish(fmt.Errorf("panic in batch on shard %s: %v", shard, p))
			panic(p)
		}
		finish(retErr)
	}()

	pool, err := c.wrapPool.GetPool(shard, role)
	if err != nil {
		return fmt.Errorf("get pool for shard %s: %w", shard, err)
	}

	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection for shard %s: %w", shard, err)
	}
	defer conn.Release()

	var tx pgx.Tx
	if c.batchTx {
		tx, err = conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin tx on shard %s: %w", shard, err)
		}
		defer func() {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}()
	}

	var br pgx.BatchResults
	if tx != nil {
		br = tx.SendBatch(ctx, batch)
	} else {
		br = conn.SendBatch(ctx, batch)
	}
	closed := false
	defer func() {
		if !closed {
			_ = br.Close()
		}
	}()

	if err := consume(br, batch.Len()); err != nil {
		return err
	}
	closed = true
	if err := br.Close(); err != nil {
		return fmt.Errorf("batch close on shard %s: %w", shard, err)
	}
	if tx != nil {
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("commit on shard %s: %w", shard, err)
		}
	}
	return nil
}

// Buckets возвращает количество бакетов.
func (c *Client) Buckets() MaxBucketID {
	return c.config.Buckets
}

// ShardFor возвращает имя шарда для бакета.
func (c *Client) ShardFor(bucket BucketID) (string, error) {
	if err := bucket.Validate(c.config.Buckets); err != nil {
		return "", fmt.Errorf("resolve bucket: %w", err)
	}
	return c.mapping.GetShard(bucket)
}

// SchemaFor возвращает имя схемы для бакета.
func (c *Client) SchemaFor(bucket BucketID) string {
	if uint(bucket) < uint(len(c.schemaNames)) {
		return c.schemaNames[bucket]
	}
	return c.config.SchemaPrefix + bucket.String()
}

// ReplaceSchema подставляет имя схемы в SQL.
func (c *Client) ReplaceSchema(sql, schema string) string {
	return c.replaceSchema(sql, schema)
}

// Concurrency возвращает максимальное число одновременно обрабатываемых шардов.
func (c *Client) Concurrency() int {
	return c.concurrency
}
