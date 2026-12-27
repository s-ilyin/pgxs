package pgxs

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// errNilBatch возвращается при попытке отправить nil-батч.
var errNilBatch = errors.New("batch is nil")

// bucketResolver — общий интерфейс для *Client и его role-bound представлений,
// позволяющий не дублировать обёртки одиночных операций.
type bucketResolver interface {
	ResolveID(id BucketID) (*Bucket, error)
	ResolveKey(key Prehasher) (*Bucket, error)
}

// execBucket резолвит бакет по ID и выполняет Exec на роли, привязанной к r.
func execBucket(
	ctx context.Context,
	r bucketResolver,
	bucketID BucketID,
	sql string,
	args ...any,
) (pgconn.CommandTag, error) {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return bucket.Exec(ctx, sql, args...)
}

// ExecBucket выполняет запрос в бакете с указанным ID на роли клиента.
func (c *Client) ExecBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) (pgconn.CommandTag, error) {
	return execBucket(ctx, c, bucketID, sql, args...)
}

// queryBucket резолвит бакет по ID и выполняет Query на роли, привязанной к r.
func queryBucket(ctx context.Context, r bucketResolver, bucketID BucketID, sql string, args ...any) (pgx.Rows, error) {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return nil, err
	}
	return bucket.Query(ctx, sql, args...)
}

// QueryBucket выполняет запрос с чтением строк в бакете с указанным ID на роли клиента.
func (c *Client) QueryBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) (pgx.Rows, error) {
	return queryBucket(ctx, c, bucketID, sql, args...)
}

// queryRowBucket резолвит бакет по ID и выполняет QueryRow на роли, привязанной к r.
func queryRowBucket(ctx context.Context, r bucketResolver, bucketID BucketID, sql string, args ...any) pgx.Row {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return &errorRow{err: err}
	}
	return bucket.QueryRow(ctx, sql, args...)
}

// QueryRowBucket выполняет запрос одной строки в бакете с указанным ID на роли клиента.
func (c *Client) QueryRowBucket(ctx context.Context, bucketID BucketID, sql string, args ...any) pgx.Row {
	return queryRowBucket(ctx, c, bucketID, sql, args...)
}

// execPrehasher резолвит бакет по ключу и выполняет Exec на роли, привязанной к r.
func execPrehasher(
	ctx context.Context,
	r bucketResolver,
	key Prehasher,
	sql string,
	args ...any,
) (pgconn.CommandTag, error) {
	bucket, err := r.ResolveKey(key)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	return bucket.Exec(ctx, sql, args...)
}

// ExecPrehasher выполняет запрос в бакете, вычисленном по ключу, на роли клиента.
func (c *Client) ExecPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgconn.CommandTag, error) {
	return execPrehasher(ctx, c, key, sql, args...)
}

// queryPrehasher резолвит бакет по ключу и выполняет Query на роли, привязанной к r.
func queryPrehasher(ctx context.Context, r bucketResolver, key Prehasher, sql string, args ...any) (pgx.Rows, error) {
	bucket, err := r.ResolveKey(key)
	if err != nil {
		return nil, err
	}
	return bucket.Query(ctx, sql, args...)
}

// QueryPrehasher выполняет запрос в бакете, вычисленном по ключу, на роли клиента.
func (c *Client) QueryPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) (pgx.Rows, error) {
	return queryPrehasher(ctx, c, key, sql, args...)
}

// queryRowPrehasher резолвит бакет по ключу и выполняет QueryRow на роли, привязанной к r.
func queryRowPrehasher(ctx context.Context, r bucketResolver, key Prehasher, sql string, args ...any) pgx.Row {
	bucket, err := r.ResolveKey(key)
	if err != nil {
		return &errorRow{err: err}
	}
	return bucket.QueryRow(ctx, sql, args...)
}

// QueryRowPrehasher выполняет запрос одной строки в бакете, вычисленном по ключу, на роли клиента.
func (c *Client) QueryRowPrehasher(ctx context.Context, key Prehasher, sql string, args ...any) pgx.Row {
	return queryRowPrehasher(ctx, c, key, sql, args...)
}

// sendBatchBucket резолвит бакет по ID и отправляет батч на роли, привязанной к r.
func sendBatchBucket(ctx context.Context, r bucketResolver, bucketID BucketID, b *pgx.Batch) pgx.BatchResults {
	bucket, err := r.ResolveID(bucketID)
	if err != nil {
		return &batchResultsWithError{err: err}
	}
	return bucket.SendBatch(ctx, b)
}

// SendBatchBucket отправляет батч в бакет с указанным ID на роли клиента.
// Входной батч не модифицируется; при nil-батче результат вернёт ошибку "batch is nil".
func (c *Client) SendBatchBucket(ctx context.Context, bucketID BucketID, b *pgx.Batch) pgx.BatchResults {
	return sendBatchBucket(ctx, c, bucketID, b)
}
