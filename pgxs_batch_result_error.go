package pgxs

import (
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// batchResultsWithError — реализация pgx.BatchResults, всегда возвращающая одну ошибку.
type batchResultsWithError struct {
	err error
}

// Exec возвращает нулевой CommandTag и сохранённую ошибку.
func (b *batchResultsWithError) Exec() (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, b.err
}

// Query возвращает nil и сохранённую ошибку.
func (b *batchResultsWithError) Query() (pgx.Rows, error) {
	return nil, b.err
}

// QueryRow возвращает pgx.Row, который вернёт сохранённую ошибку при Scan.
func (b *batchResultsWithError) QueryRow() pgx.Row {
	return &errorRow{err: b.err}
}

// Close возвращает сохранённую ошибку.
func (b *batchResultsWithError) Close() error {
	return b.err
}
