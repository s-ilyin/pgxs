package pgxs

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Pool — минимальный интерфейс пула соединений одного шарда для конкретной роли.
// Реализуется адаптером над *pgxpool.Pool; интерфейс нужен для тестируемости.
type Pool interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	Begin(ctx context.Context) (pgx.Tx, error)
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Acquire(ctx context.Context) (Conn, error)
	Ping(ctx context.Context) error
	Close()
	Stat() *pgxpool.Stat
}

// Conn — соединение, взятое из пула шарда для конкретной роли.
type Conn interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults
	Begin(ctx context.Context) (pgx.Tx, error)
	BeginTx(ctx context.Context, txOptions pgx.TxOptions) (pgx.Tx, error)
	Release()
}

// pgxPool адаптирует *pgxpool.Pool к интерфейсу Pool:
// Acquire у pgxpool возвращает конкретный *pgxpool.Conn, а нам нужен Conn.
type pgxPool struct {
	*pgxpool.Pool
}

// Acquire берёт соединение из пула, возвращая его как интерфейс Conn.
func (p *pgxPool) Acquire(ctx context.Context) (Conn, error) {
	return p.Pool.Acquire(ctx)
}
