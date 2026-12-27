package pgxs

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// errNilTxFunc возвращается, если в callback-транзакцию передан nil вместо fn.
var errNilTxFunc = errors.New("func tx is nil")

// runInTx запускает begin, выполняет fn и завершает транзакцию:
// commit при успехе, rollback при ошибке или панике.
// Если rollback после ошибки fn тоже вернул ошибку, обе ошибки объединяются
// через errors.Join. Паника пробрасывается дальше после rollback.
func runInTx(
	ctx context.Context,
	begin func(context.Context) (pgx.Tx, error),
	fn func(pgx.Tx) error,
) error {
	if fn == nil {
		return errNilTxFunc
	}

	tx, err := begin(ctx)
	if err != nil {
		return err
	}

	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
	}()

	if err := fn(tx); err != nil {
		if rbErr := tx.Rollback(context.WithoutCancel(ctx)); rbErr != nil {
			return errors.Join(err, rbErr)
		}
		return err
	}

	return tx.Commit(ctx)
}

// BeginFunc выполняет fn в транзакции бакета.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (b *Bucket) BeginFunc(ctx context.Context, fn func(pgx.Tx) error) error {
	return runInTx(ctx, b.Begin, fn)
}

// BeginTxFunc выполняет fn в транзакции бакета с указанными опциями.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (b *Bucket) BeginTxFunc(ctx context.Context, txOptions pgx.TxOptions, fn func(pgx.Tx) error) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return b.BeginTx(ctx, txOptions)
	}, fn)
}

// beginBucketFunc выполняет fn в транзакции бакета с указанным ID.
func beginBucketFunc(
	ctx context.Context,
	r bucketResolver,
	bucketID BucketID,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginBucket(ctx, r, bucketID)
	}, fn)
}

// BeginBucketFunc выполняет fn в транзакции бакета с указанным ID на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginBucketFunc(ctx context.Context, bucketID BucketID, fn func(pgx.Tx) error) error {
	return beginBucketFunc(ctx, c, bucketID, fn)
}

// beginTxBucketFunc выполняет fn в транзакции бакета с указанным ID и опциями.
func beginTxBucketFunc(
	ctx context.Context,
	r bucketResolver,
	bucketID BucketID,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginTxBucket(ctx, r, bucketID, txOptions)
	}, fn)
}

// BeginTxBucketFunc выполняет fn в транзакции бакета с указанным ID и опциями на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginTxBucketFunc(
	ctx context.Context,
	bucketID BucketID,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return beginTxBucketFunc(ctx, c, bucketID, txOptions, fn)
}

// beginPrehasherFunc выполняет fn в транзакции бакета, вычисленного по ключу.
func beginPrehasherFunc(
	ctx context.Context,
	r bucketResolver,
	key Prehasher,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginPrehasher(ctx, r, key)
	}, fn)
}

// BeginPrehasherFunc выполняет fn в транзакции бакета, вычисленного по ключу, на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginPrehasherFunc(ctx context.Context, key Prehasher, fn func(pgx.Tx) error) error {
	return beginPrehasherFunc(ctx, c, key, fn)
}

// beginTxPrehasherFunc выполняет fn в транзакции бакета, вычисленного по ключу, с опциями.
func beginTxPrehasherFunc(
	ctx context.Context,
	r bucketResolver,
	key Prehasher,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return runInTx(ctx, func(ctx context.Context) (pgx.Tx, error) {
		return beginTxPrehasher(ctx, r, key, txOptions)
	}, fn)
}

// BeginTxPrehasherFunc выполняет fn в транзакции бакета, вычисленного по ключу, с опциями на роли клиента.
// Транзакция коммитится, если fn вернула nil, и откатывается при ошибке или панике.
func (c *Client) BeginTxPrehasherFunc(
	ctx context.Context,
	key Prehasher,
	txOptions pgx.TxOptions,
	fn func(pgx.Tx) error,
) error {
	return beginTxPrehasherFunc(ctx, c, key, txOptions, fn)
}
