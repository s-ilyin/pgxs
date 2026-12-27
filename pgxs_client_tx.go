package pgxs

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// beginPrehasher резолвит бакет по ключу и открывает транзакцию на роли,
// привязанной к r.
func beginPrehasher(ctx context.Context, r bucketResolver, key Prehasher) (pgx.Tx, error) {
	bucket, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return bucket.Begin(ctx)
}

// BeginPrehasher начинает транзакцию в бакете, вычисленном по ключу, на роли клиента.
func (c *Client) BeginPrehasher(ctx context.Context, key Prehasher) (pgx.Tx, error) {
	return beginPrehasher(ctx, c, key)
}

// beginTxPrehasher резолвит бакет по ключу и открывает транзакцию с опциями
// на роли, привязанной к r.
func beginTxPrehasher(ctx context.Context, r bucketResolver, key Prehasher, txOptions pgx.TxOptions) (pgx.Tx, error) {
	bucket, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return bucket.BeginTx(ctx, txOptions)
}

// BeginTxPrehasher начинает транзакцию с опциями в бакете, вычисленном по ключу, на роли клиента.
func (c *Client) BeginTxPrehasher(ctx context.Context, key Prehasher, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return beginTxPrehasher(ctx, c, key, txOptions)
}

// beginBucket резолвит бакет по ID и открывает транзакцию на роли, привязанной к r.
func beginBucket(ctx context.Context, r bucketResolver, bucketID BucketID) (pgx.Tx, error) {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.Begin(ctx)
}

// BeginBucket начинает транзакцию в бакете с указанным ID на роли клиента.
func (c *Client) BeginBucket(ctx context.Context, bucketID BucketID) (pgx.Tx, error) {
	return beginBucket(ctx, c, bucketID)
}

// beginTxBucket резолвит бакет по ID и открывает транзакцию с опциями
// на роли, привязанной к r.
func beginTxBucket(ctx context.Context, r bucketResolver, bucketID BucketID, txOptions pgx.TxOptions) (pgx.Tx, error) {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.BeginTx(ctx, txOptions)
}

// BeginTxBucket начинает транзакцию с опциями в бакете с указанным ID на роли клиента.
func (c *Client) BeginTxBucket(ctx context.Context, bucketID BucketID, txOptions pgx.TxOptions) (pgx.Tx, error) {
	return beginTxBucket(ctx, c, bucketID, txOptions)
}
