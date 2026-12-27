package pgxs

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"
)

// Query выполняет массовые запросы с чтением данных (например, SELECT или UPDATE ... RETURNING).
// Для каждого элемента вызывается query, который должен вернуть SQL и аргументы.
// Для каждой строки результата вызывается scanRows, возвращающая значение типа R.
// Все собранные значения возвращаются в одном слайсе.
//
// Все шарды обрабатываются параллельно с ограничением через db.Concurrency().
// При ошибке хотя бы одного шарда возвращает nil и *MultiShardError с
// *ShardError для каждого упавшего шарда; errors.Is/As работают по всем
// шардам, а Shards() позволяет разобрать ошибки пошардово для retry.
// Транзакции используются атомарно на уровне шарда, если у BatchRunner включён batchTx.
//
// Повторные попытки (retry) библиотека не выполняет — это ответственность вызывающей стороны.
func Query[T any, R any](
	ctx context.Context,
	db BatchRunner,
	src []T,
	prehasher func(T) []byte,
	query func(BucketID, T) (sql string, args []any),
	scanRows func(pgx.Rows) (R, error),
) ([]R, error) {
	if db == nil {
		return nil, errors.New("batch runner is nil")
	}
	if scanRows == nil {
		return nil, errors.New("func scanRows is nil")
	}
	if query == nil {
		return nil, errors.New("func query is nil")
	}
	if prehasher == nil {
		return nil, errors.New("func prehasher is nil")
	}

	dbRole := roleOf(db)

	type rowWithBucket struct {
		row      T
		bucketID BucketID
	}
	groups := make(map[string][]rowWithBucket)

	for _, row := range src {
		prehash := prehasher(row)
		bucketID := BucketIdFromHash(prehash, db.Buckets())
		shard, err := db.ShardFor(bucketID)
		if err != nil {
			return nil, fmt.Errorf("mapping error for bucket %d: %w", bucketID, err)
		}
		groups[shard] = append(groups[shard], rowWithBucket{row: row, bucketID: bucketID})
	}

	if len(groups) == 0 {
		return nil, nil
	}

	eg, egctx := errgroup.WithContext(ctx)
	limit := max(min(db.Concurrency(), len(groups)), 1)
	eg.SetLimit(limit)

	var (
		mu     sync.Mutex
		errs   []*ShardError
		result []R
	)

	for shard, entries := range groups {
		eg.Go(func() error {
			var shardResult []R

			shardErr := db.RunBatch(egctx, shard,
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
						if err := egctx.Err(); err != nil {
							return err
						}

						rows, err := br.Query()
						if err != nil {
							return fmt.Errorf("query %d: %w", i, err)
						}

						for rows.Next() {
							res, err := scanRows(rows)
							if err != nil {
								rows.Close()
								return fmt.Errorf("scanRows on query %d: %w", i, err)
							}
							shardResult = append(shardResult, res)
						}
						rows.Close()
						if err := rows.Err(); err != nil {
							return fmt.Errorf("rows iteration error on query %d: %w", i, err)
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
