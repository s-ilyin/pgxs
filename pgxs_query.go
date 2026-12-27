package pgxs

import (
	"context"
	"errors"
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

	groups, err := groupRowsByShard(db, src, prehasher)
	if err != nil {
		return nil, err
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
			shardResult, shardErr := runQueryBatch(egctx, db, shard, entries, query, scanRows)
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
