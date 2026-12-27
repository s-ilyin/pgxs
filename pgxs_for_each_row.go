package pgxs

import (
	"context"
	"errors"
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
	groups, err := groupBucketsByShard(db)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, errors.New("no shards found")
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
			shardResult, shardErr := runForEachRowBatch(ctx, db, shard, buckets, scanRows, sql, args)
			mu.Lock()
			defer mu.Unlock()
			if shardErr != nil {
				errs = append(errs, newShardErrorForRole(shard, dbRole, shardErr))
				return nil // не прерываем errgroup — другие шарды продолжают работу
			}
			result = append(result, shardResult...)
			return nil
		})
	}

	_ = eg.Wait()

	if len(errs) > 0 {
		return nil, newMultiShardError(errs)
	}
	return result, nil
}
