package pgxs

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Bucket — ручка для работы с конкретным бакетом (схемой).
// Схема уже привязана к ручке и подставляется во все SQL автоматически.
// Реализует pgx-подобные методы Exec/Query/QueryRow/SendBatch/Begin/BeginTx,
// поэтому репозитории могут зависеть от собственного узкого интерфейса
// и не импортировать pgxs.Client.
type Bucket struct {
	client *Client
	id     BucketID
	shard  string
	schema string
	pool   Pool
}

// ResolveID возвращает ручку для бакета с указанным ID.
func (c *Client) ResolveID(id BucketID) (*Bucket, error) {
	shard, schema, pool, err := c.bucketTarget(id)
	if err != nil {
		return nil, err
	}
	return &Bucket{
		client: c,
		id:     id,
		shard:  shard,
		schema: schema,
		pool:   pool,
	}, nil
}

// ResolveKey возвращает ручку для бакета, вычисленного по ключу.
func (c *Client) ResolveKey(key Prehasher) (*Bucket, error) {
	if err := c.ensureOpen(); err != nil {
		return nil, err
	}
	if key == nil {
		return nil, errors.New("prehasher key is nil")
	}
	bucketID := BucketIdFromHash(key.Prehash(), c.config.Buckets)
	return c.ResolveID(bucketID)
}

// ID возвращает идентификатор бакета.
func (b *Bucket) ID() BucketID {
	return b.id
}

// Schema возвращает имя схемы бакета.
func (b *Bucket) Schema() string {
	return b.schema
}

func (b *Bucket) operationInfo(op Operation) OperationInfo {
	return OperationInfo{
		Operation: op,
		Shard:     b.shard,
		Bucket:    b.id,
		Schema:    b.schema,
	}
}

func (b *Bucket) startOperation(ctx context.Context, op Operation) (context.Context, func(error)) {
	return b.client.startOperation(ctx, b.operationInfo(op))
}

// Exec выполняет запрос в бакете с подстановкой схемы.
func (b *Bucket) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	lease, err := b.client.acquireLease()
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	defer lease.Release()

	sql = b.client.replaceSchema(sql, b.schema)
	if !b.client.hasObserver() {
		return b.pool.Exec(ctx, sql, args...)
	}

	ctx, finish := b.startOperation(ctx, OpExec)
	tag, err := b.pool.Exec(ctx, sql, args...)
	finish(err)
	return tag, err
}

// Query выполняет запрос в бакете с подстановкой схемы.
//
// Lease удерживается не до возврата метода, а до Close/исчерпания строк:
// возвращённый pgx.Rows оборачивается в leasedRows, чтобы Shutdown ждал
// фактического освобождения соединения.
func (b *Bucket) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	lease, err := b.client.acquireLease()
	if err != nil {
		return nil, err
	}
	// Если строки не были переданы владельцу (ошибка, nil или паника),
	// lease освобождается автоматически.
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	sql = b.client.replaceSchema(sql, b.schema)
	if !b.client.hasObserver() {
		rows, err := b.pool.Query(ctx, sql, args...)
		if err != nil || rows == nil {
			return rows, err
		}
		handedOff = true
		return &leasedRows{Rows: rows, lease: lease}, nil
	}

	ctx, finish := b.startOperation(ctx, OpQuery)
	rows, err := b.pool.Query(ctx, sql, args...)
	finish(err)
	if err != nil || rows == nil {
		return rows, err
	}
	handedOff = true
	return &leasedRows{Rows: rows, lease: lease}, nil
}

// QueryRow выполняет запрос одной строки в бакете с подстановкой схемы.
// Lease удерживается до Scan результата, а при включённом Observer операция
// также завершается при вызове Scan. Если клиент закрывается, возвращается
// pgx.Row, который вернёт ErrClientClosed при Scan.
func (b *Bucket) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	lease, err := b.client.acquireLease()
	if err != nil {
		return &errorRow{err: err}
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	sql = b.client.replaceSchema(sql, b.schema)
	ctx, finish := b.client.startOperation(ctx, b.operationInfo(OpQueryRow))
	row := b.pool.QueryRow(ctx, sql, args...)
	if row == nil {
		finish(nil)
		return nil
	}
	handedOff = true
	return &leasedRow{row: row, finish: finish, lease: lease}
}

// SendBatch отправляет батч в бакет. Входной батч не модифицируется.
// Lease удерживается до Close у результата; при включённом Observer операция
// также завершается при вызове Close. При закрытом клиенте возвращается
// результат, который вернёт ErrClientClosed.
func (b *Bucket) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	lease, err := b.client.acquireLease()
	if err != nil {
		return &batchResultsWithError{err: err}
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	if batch == nil {
		if b.client.hasObserver() {
			_, finish := b.startOperation(ctx, OpSendBatch)
			finish(errNilBatch)
		}
		return &batchResultsWithError{err: errNilBatch}
	}

	clone := cloneBatchWithSchema(batch, b.client, b.schema)
	if !b.client.hasObserver() {
		// Без Observer оборачиваем результат только ради lifecycle:
		// finish — noop, lease освободится на Close.
		br := b.pool.SendBatch(ctx, clone)
		handedOff = true
		return observeBatchResults(br, noopFinish, lease)
	}

	ctx, finish := b.startOperation(ctx, OpSendBatch)
	br := b.pool.SendBatch(ctx, clone)
	handedOff = true
	return observeBatchResults(br, finish, lease)
}

// Begin начинает транзакцию в бакете. Схема подставляется во все запросы транзакции.
//
// Lease, полученный здесь, передаётся в wrapTx и удерживается до Commit или
// Rollback: так Shutdown ждёт завершения всей транзакции, а не только BEGIN.
func (b *Bucket) Begin(ctx context.Context) (pgx.Tx, error) {
	lease, err := b.client.acquireLease()
	if err != nil {
		return nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	ctx, finish := b.startOperation(ctx, OpBegin)
	tx, err := b.pool.Begin(ctx)
	finish(err)
	if err != nil {
		return nil, err
	}
	handedOff = true
	return b.wrapTx(tx, lease), nil
}

// BeginTx начинает транзакцию с опциями в бакете.
// Lease удерживается до Commit или Rollback аналогично Begin.
func (b *Bucket) BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error) {
	lease, err := b.client.acquireLease()
	if err != nil {
		return nil, err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			lease.Release()
		}
	}()

	ctx, finish := b.startOperation(ctx, OpBeginTx)
	tx, err := b.pool.BeginTx(ctx, txOptions)
	finish(err)
	if err != nil {
		return nil, err
	}
	handedOff = true
	return b.wrapTx(tx, lease), nil
}

func (b *Bucket) wrapTx(tx pgx.Tx, lease *clientLease) pgx.Tx {
	return &wrapTx{
		tx:     tx,
		schema: b.schema,
		client: b.client,
		shard:  b.shard,
		bucket: b.id,
		lease:  lease,
	}
}

// cloneBatchWithSchema создаёт копию батча с подставленной схемой.
// Исходный батч не изменяется, поэтому его можно безопасно переиспользовать
// и отправлять в разные бакеты.
func cloneBatchWithSchema(batch *pgx.Batch, client *Client, schema string) *pgx.Batch {
	clone := &pgx.Batch{
		QueuedQueries: make([]*pgx.QueuedQuery, len(batch.QueuedQueries)),
	}
	for i, q := range batch.QueuedQueries {
		if q == nil {
			continue
		}
		cp := *q
		cp.SQL = client.replaceSchema(q.SQL, schema)
		clone.QueuedQueries[i] = &cp
	}
	return clone
}
