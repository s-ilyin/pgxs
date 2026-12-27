package pgxs

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// ForEachRow выполняет один и тот же SQL-запрос на всех бакетах (схемах) и вызывает
// scanRows для каждой строки результата. Все собранные значения возвращаются в одном слайсе.
//
// Все шарды обрабатываются параллельно с ограничением через db.Concurrency().
// При ошибке хотя бы одного шарда возвращает nil и *MultiShardError с
// *ShardError для каждого упавшего шарда; errors.Is/As работают по всем
// шардам, а Shards() позволяет разобрать ошибки пошардово для retry.
// Батчи выполняются через BatchRunner.RunBatch, поэтому учитывают настройку batchTx.
//
// Повторные попытки (retry) библиотека не выполняет — это ответственность вызывающей стороны.
func ForEachRow[R any](
	ctx context.Context,
	db BatchRunner,
	scanRows func(pgx.Rows) (R, error),
	sql string,
	args ...any,
) ([]R, error) {
	if db == nil {
		return nil, errors.New("batch runner is nil")
	}
	if scanRows == nil {
		return nil, errors.New("func scanRows is nil")
	}

	dbRole := roleOf(db)

	// Группируем бакеты по шардам
	groups := make(map[string][]BucketID) // shard -> []bucketID
	for b := range db.Buckets() {
		bucketID := BucketID(b)
		shard, err := db.ShardFor(bucketID)
		if err != nil {
			return nil, fmt.Errorf("get shard for bucket %d: %w", b, err)
		}
		groups[shard] = append(groups[shard], bucketID)
	}
	if len(groups) == 0 {
		return nil, fmt.Errorf("no shards found")
	}

	eg, ctx := errgroup.WithContext(ctx)
	limit := max(min(db.Concurrency(), len(groups)), 1)
	eg.SetLimit(limit)

	var (
		mu     sync.Mutex
		errs   []*ShardError
		result []R
	)

	for shard, buckets := range groups {
		eg.Go(func() error {
			var shardResult []R

			shardErr := db.RunBatch(ctx, shard,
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

						for rows.Next() {
							res, err := scanRows(rows)
							if err != nil {
								rows.Close()
								return fmt.Errorf("scan rows error on bucket %d: %w", buckets[i], err)
							}
							shardResult = append(shardResult, res)
						}
						rows.Close()
						if err := rows.Err(); err != nil {
							return fmt.Errorf("bucket %d: %w", buckets[i], err)
						}
					}
					return nil
				},
			)

			if shardErr != nil {
				mu.Lock()
				errs = append(errs, newShardErrorForRole(shard, dbRole, shardErr))
				mu.Unlock()
				return nil // не прерываем errgroup — другие шарды продолжают работу
			}

			mu.Lock()
			result = append(result, shardResult...)
			mu.Unlock()
			return nil
		})
	}

	_ = eg.Wait()

	if len(errs) > 0 {
		return nil, newMultiShardError(errs)
	}
	return result, nil
}
