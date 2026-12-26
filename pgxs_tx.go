package pgxs

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// wrapTx внутренняя реализация pgx.Tx с подстановкой схемы.
type wrapTx struct {
	tx     pgx.Tx
	schema string
	client *Client
}

func (t *wrapTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	return t.tx.Exec(ctx, sql, args...)
}

func (t *wrapTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	return t.tx.Query(ctx, sql, args...)
}

func (t *wrapTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	sql = t.client.replaceSchema(sql, t.schema)
	return t.tx.QueryRow(ctx, sql, args...)
}

// Begin начинает вложенную транзакцию (savepoint) с той же подстановкой схемы.
func (t *wrapTx) Begin(ctx context.Context) (pgx.Tx, error) {
	sub, err := t.tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &wrapTx{tx: sub, schema: t.schema, client: t.client}, nil
}

func (t *wrapTx) Commit(ctx context.Context) error {
	return t.tx.Commit(ctx)
}

func (t *wrapTx) Rollback(ctx context.Context) error {
	return t.tx.Rollback(ctx)
}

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
	return t.tx.CopyFrom(ctx, tableName, columnNames, rowSrc)
}

func (t *wrapTx) LargeObjects() pgx.LargeObjects {
	return t.tx.LargeObjects()
}

// Prepare готовит запрос с подстановкой схемы.
func (t *wrapTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	sql = t.client.replaceSchema(sql, t.schema)
	return t.tx.Prepare(ctx, name, sql)
}

// SendBatch отправляет батч с подстановкой схемы. Входной батч не модифицируется.
func (t *wrapTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	if b == nil {
		return &batchResultsWithError{err: errNilBatch}
	}
	return t.tx.SendBatch(ctx, cloneBatchWithSchema(b, t.client, t.schema))
}
