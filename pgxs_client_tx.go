package pgxs

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// BeginPrehasher начинает транзакцию в бакете, вычисленном по ключу.
func (c *Client) BeginPrehasher(ctx context.Context, key Prehasher) (pgx.Tx, error) {
	bucketID := BucketIdFromHash(key.Prehash(), c.config.Buckets)
	return c.BeginBucket(ctx, bucketID)
}

// BeginTxPrehasher начинает транзакцию с опциями в бакете, вычисленном по ключу.
func (c *Client) BeginTxPrehasher(ctx context.Context, key Prehasher, txOptions pgx.TxOptions) (pgx.Tx, error) {
	bucketID := BucketIdFromHash(key.Prehash(), c.config.Buckets)
	return c.BeginTxBucket(ctx, bucketID, txOptions)
}

func (c *Client) BeginBucket(ctx context.Context, bucketID BucketID) (pgx.Tx, error) {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.Begin(ctx)
}

func (c *Client) BeginTxBucket(ctx context.Context, bucketID BucketID, txOptions pgx.TxOptions) (pgx.Tx, error) {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.BeginTx(ctx, txOptions)
}
