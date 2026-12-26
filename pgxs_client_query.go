package pgxs

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var errNilBatch = errors.New("batch is nil")

func (c *Client) ExecBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) (pgconn.CommandTag, error) {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return bucket.Exec(ctx, sql, args...)
}

func (c *Client) QueryBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) (pgx.Rows, error) {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.Query(ctx, sql, args...)
}

func (c *Client) QueryRowBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) pgx.Row {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return &errorRow{err: err}
	}
	return bucket.QueryRow(ctx, sql, args...)
}

// ExecPrehasher выполняет запрос в бакете, вычисленном по ключу.
func (c *Client) ExecPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgconn.CommandTag, error) {
	bucket, err := c.ResolveKey(key)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return bucket.Exec(ctx, sql, args...)
}

// QueryPrehasher выполняет запрос в бакете, вычисленном по ключу.
func (c *Client) QueryPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgx.Rows, error) {
	bucket, err := c.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return bucket.Query(ctx, sql, args...)
}

// QueryRowPrehasher выполняет запрос одной строки в бакете, вычисленном по ключу.
func (c *Client) QueryRowPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) pgx.Row {
	bucket, err := c.ResolveKey(key)
	if err != nil {
		return &errorRow{err: err}
	}
	return bucket.QueryRow(ctx, sql, args...)
}

func (c *Client) SendBatchBucket(ctx context.Context, bucketID BucketID, b *pgx.Batch) pgx.BatchResults {
	bucket, err := c.ResolveID(bucketID)
	if err != nil {
		return &batchResultsWithError{err: err}
	}
	return bucket.SendBatch(ctx, b)
}
