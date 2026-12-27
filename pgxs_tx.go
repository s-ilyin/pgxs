package pgxs

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// wrapTx — внутренняя реализация pgx.Tx с подстановкой схемы и наблюдаемостью.
//
// lease — lifecycle-lease внешней транзакции, полученный в Bucket.Begin/BeginTx.
// Он удерживается до Commit или Rollback и освобождается ровно один раз.
// У вложенной транзакции (savepoint) lease == nil: соединение и так удерживается
// внешней транзакцией, поэтому отдельный in-flight счётчик не нужен.
type wrapTx struct {
	tx     pgx.Tx
	schema string
	client *Client
	shard  string
	bucket BucketID
	role   ClusterRole
	lease  *clientLease
}

// operationInfo собирает метаданные операции транзакции для Observer.
func (t *wrapTx) operationInfo(op Operation) OperationInfo {
	return OperationInfo{
		Operation: op,
		Shard:     t.shard,
		Bucket:    t.bucket,
		Schema:    t.schema,
		Role:      t.role,
	}
}

// startOperation запускает наблюдение операции транзакции через Observer клиента.
func (t *wrapTx) startOperation(ctx context.Context, op Operation) (context.Context, func(error)) {
	return t.client.startOperation(ctx, t.operationInfo(op))
}

// Exec выполняет запрос в транзакции с подстановкой схемы.
func (t *wrapTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	ctx, finish := t.startOperation(ctx, OpExec)
	tag, err := t.tx.Exec(ctx, sql, args...)
	finish(err)
	return tag, err
}

// Query выполняет запрос с чтением строк в транзакции с подстановкой схемы.
func (t *wrapTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	ctx, finish := t.startOperation(ctx, OpQuery)
	rows, err := t.tx.Query(ctx, sql, args...)
	finish(err)
	return rows, err
}

// QueryRow выполняет запрос одной строки в транзакции с подстановкой схемы.
// Операция в Observer завершается при вызове Scan у результата.
func (t *wrapTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	sql = t.client.replaceSchema(sql, t.schema)
	return t.client.observedQueryRow(ctx, t.operationInfo(OpQueryRow), func(ctx context.Context) pgx.Row {
		return t.tx.QueryRow(ctx, sql, args...)
	})
}

// Begin начинает вложенную транзакцию (savepoint) с той же подстановкой схемы.
func (t *wrapTx) Begin(ctx context.Context) (pgx.Tx, error) {
	ctx, finish := t.startOperation(ctx, OpBegin)
	sub, err := t.tx.Begin(ctx)
	finish(err)
	if err != nil {
		return nil, err
	}
	// Вложенная транзакция не получает собственный lease: внешняя
	// транзакция уже учитывается в InFlight и будет освобождена при
	// Commit/Rollback внешней транзакции.
	return &wrapTx{
		tx:     sub,
		schema: t.schema,
		client: t.client,
		shard:  t.shard,
		bucket: t.bucket,
		role:   t.role,
	}, nil
}

// Commit завершает транзакцию и освобождает её lifecycle-lease.
// Defer гарантирует освобождение даже при ошибке или панике внутри pgx.
func (t *wrapTx) Commit(ctx context.Context) error {
	defer t.lease.Release()
	ctx, finish := t.startOperation(ctx, OpCommit)
	err := t.tx.Commit(ctx)
	finish(err)
	return err
}

// Rollback откатывает транзакцию и освобождает её lifecycle-lease.
func (t *wrapTx) Rollback(ctx context.Context) error {
	defer t.lease.Release()
	ctx, finish := t.startOperation(ctx, OpRollback)
	err := t.tx.Rollback(ctx)
	finish(err)
	return err
}

// Conn возвращает нижележащее соединение pgx.
func (t *wrapTx) Conn() *pgx.Conn {
	return t.tx.Conn()
}

// CopyFrom копирует данные в таблицу с подстановкой {schema} в имени таблицы.
func (t *wrapTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	if len(tableName) > 0 {
		replaced := make(pgx.Identifier, len(tableName))
		for i, part := range tableName {
			replaced[i] = strings.ReplaceAll(part, BucketPattern, t.schema)
		}
		tableName = replaced
	}

	ctx, finish := t.startOperation(ctx, OpCopyFrom)
	n, err := t.tx.CopyFrom(ctx, tableName, columnNames, rowSrc)
	finish(err)
	return n, err
}

// LargeObjects возвращает интерфейс больших объектов нижележащей транзакции.
func (t *wrapTx) LargeObjects() pgx.LargeObjects {
	return t.tx.LargeObjects()
}

// Prepare готовит запрос с подстановкой схемы.
func (t *wrapTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	ctx, finish := t.startOperation(ctx, OpPrepare)
	sd, err := t.tx.Prepare(ctx, name, sql)
	finish(err)
	return sd, err
}

// SendBatch отправляет батч с подстановкой схемы. Входной батч не модифицируется.
// При включённом Observer операция завершается при вызове Close у результата,
// а для nil-батча — сразу с errNilBatch.
func (t *wrapTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if b == nil {
		if t.client.hasObserver() {
			_, finish := t.startOperation(ctx, OpSendBatch)
			finish(errNilBatch)
		}
		return &batchResultsWithError{err: errNilBatch}
	}

	clone := cloneBatchWithSchema(b, t.client, t.schema)
	if !t.client.hasObserver() {
		return t.tx.SendBatch(ctx, clone)
	}

	ctx, finish := t.startOperation(ctx, OpSendBatch)
	// Lease транзакции уже удерживается до Commit/Rollback, отдельный lease
	// для результата батча не нужен.
	return observeBatchResults(t.tx.SendBatch(ctx, clone), finish, nil)
}
