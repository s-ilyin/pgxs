package pgxs

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// batchEntry — элемент массовой операции вместе с вычисленным бакетом.
type batchEntry[T any] struct {
	row      T
	bucketID BucketID
}

// groupRowsByShard вычисляет бакеты и группирует элементы по шардам.
func groupRowsByShard[T any](
	db BatchRunner,
	rows []T,
	prehasher func(T) []byte,
) (map[string][]batchEntry[T], error) {
	groups := make(map[string][]batchEntry[T])
	for _, row := range rows {
		bucketID := BucketIdFromHash(prehasher(row), db.Buckets())
		shard, err := db.ShardFor(bucketID)
		if err != nil {
			return nil, fmt.Errorf("mapping error for bucket %d: %w", bucketID, err)
		}
		groups[shard] = append(groups[shard], batchEntry[T]{row: row, bucketID: bucketID})
	}
	return groups, nil
}

// groupBucketsByShard группирует все бакеты по шардам.
func groupBucketsByShard(db BatchRunner) (map[string][]BucketID, error) {
	groups := make(map[string][]BucketID)
	for b := range db.Buckets() {
		bucketID := BucketID(b)
		shard, err := db.ShardFor(bucketID)
		if err != nil {
			return nil, fmt.Errorf("get shard for bucket %d: %w", b, err)
		}
		groups[shard] = append(groups[shard], bucketID)
	}
	return groups, nil
}

// scanQueryRows читает строки результата и отличает ошибку scanRows от
// ошибки итерации, чтобы вызывающий код сохранил исходную диагностику.
func scanQueryRows[R any](
	rows pgx.Rows,
	scanRows func(pgx.Rows) (R, error),
	out *[]R,
) (bool, error) {
	for rows.Next() {
		res, err := scanRows(rows)
		if err != nil {
			rows.Close()
			return true, err
		}
		*out = append(*out, res)
	}
	rows.Close()
	return false, rows.Err()
}

// runExecBatch выполняет батч Exec на одном шарде.
func runExecBatch[T any](
	ctx context.Context,
	db BatchRunner,
	shard string,
	entries []batchEntry[T],
	query func(BucketID, T) (sql string, args []any),
) ([]pgconn.CommandTag, error) {
	var tags []pgconn.CommandTag

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			for _, entry := range entries {
				sql, args := query(entry.bucketID, entry.row)
				sql = db.ReplaceSchema(sql, db.SchemaFor(entry.bucketID))
				batch.Queue(sql, args...)
			}
		},
		func(br pgx.BatchResults, batchLen int) error {
			tags = make([]pgconn.CommandTag, 0, batchLen)
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				tag, err := br.Exec()
				if err != nil {
					return fmt.Errorf("query %d: %w", i, err)
				}
				tags = append(tags, tag)
			}
			return nil
		},
	)
	if err != nil {
		return tags, err
	}
	return tags, nil
}

// runQueryBatch выполняет батч Query на одном шарде.
func runQueryBatch[T, R any](
	ctx context.Context,
	db BatchRunner,
	shard string,
	entries []batchEntry[T],
	query func(BucketID, T) (sql string, args []any),
	scanRows func(pgx.Rows) (R, error),
) ([]R, error) {
	var shardResult []R

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			for _, entry := range entries {
				sql, args := query(entry.bucketID, entry.row)
				sql = db.ReplaceSchema(sql, db.SchemaFor(entry.bucketID))
				batch.Queue(sql, args...)
			}
		},
		func(br pgx.BatchResults, batchLen int) error {
			shardResult = shardResult[:0]
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				rows, err := br.Query()
				if err != nil {
					return fmt.Errorf("query %d: %w", i, err)
				}
				scanFailed, err := scanQueryRows(rows, scanRows, &shardResult)
				if scanFailed {
					return fmt.Errorf("scanRows on query %d: %w", i, err)
				}
				if err != nil {
					return fmt.Errorf("rows iteration error on query %d: %w", i, err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return shardResult, nil
}

// runForEachRowBatch выполняет ForEachRow-батч на одном шарде.
func runForEachRowBatch[R any](
	ctx context.Context,
	db BatchRunner,
	shard string,
	buckets []BucketID,
	scanRows func(pgx.Rows) (R, error),
	sql string,
	args []any,
) ([]R, error) {
	var shardResult []R

	err := db.RunBatch(ctx, shard,
		func(batch *pgx.Batch) {
			for _, bucket := range buckets {
				sqlWithSchema := db.ReplaceSchema(sql, db.SchemaFor(bucket))
				batch.Queue(sqlWithSchema, args...)
			}
		},
		func(br pgx.BatchResults, batchLen int) error {
			shardResult = shardResult[:0]
			for i := range batchLen {
				if err := ctx.Err(); err != nil {
					return err
				}
				rows, err := br.Query()
				if err != nil {
					return fmt.Errorf("bucket %d: %w", buckets[i], err)
				}
				scanFailed, err := scanQueryRows(rows, scanRows, &shardResult)
				if scanFailed {
					return fmt.Errorf("scan rows error on bucket %d: %w", buckets[i], err)
				}
				if err != nil {
					return fmt.Errorf("bucket %d: %w", buckets[i], err)
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return shardResult, nil
}
