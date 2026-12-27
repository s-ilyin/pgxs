package pgxs

import (
	"context"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/errgroup"
)

// ExecResult — результат массовой операции.
type ExecResult struct {
	BatchResults BatchResults // имя шарда -> результат
	RowsAffected int64        // суммарное количество затронутых строк (только успешные шарды)
	Total        int          // общее количество выполненных запросов (только успешные шарды)
}

// Err возвращает агрегированную ошибку по результатам всех шардов.
func (e ExecResult) Err() error {
	return e.BatchResults.Err()
}

// BatchResults — карта результатов по шардам с методом Err().
type BatchResults map[string]BatchResult

// Err возвращает *MultiShardError с ошибками всех упавших шардов.
// Ошибки отсортированы по имени шарда (при совпадении имени — по роли и
// тексту ошибки); errors.Is и errors.As работают по каждому шарду, а
// MultiShardError.Shards() позволяет получить map "имя шарда -> ошибка"
// для пошардового разбора и retry.
func (br BatchResults) Err() error {
	if len(br) == 0 {
		return nil
	}

	errs := make([]*ShardError, 0, len(br))
	for shard, result := range br {
		if result.Err != nil {
			errs = append(errs, newShardErrorForRole(shard, result.Role, result.Err))
		}
	}
	return newMultiShardError(errs)
}

// BatchResult — результат батча на одном шарде.
type BatchResult struct {
	CommandTags []pgconn.CommandTag // теги в порядке добавления запросов
	Err         error               // ошибка выполнения батча на шарде
	Role        ClusterRole         // роль кластера, на которой выполнялся батч
}

// Exec выполняет массовую операцию для произвольных элементов.
// Каждый элемент преобразуется в SQL-запрос через query.
// Запросы группируются по шардам и отправляются пакетами (batch).
// Автоматически подставляется {schema} на основе bucketID элемента.
// Все шарды обрабатываются параллельно с ограничением через db.Concurrency().
// Возвращает результат и ошибку по всем шардам: *MultiShardError с *ShardError
// для каждого упавшего шарда (или nil, если ошибок нет). Даже при ошибке
// result содержит частичные данные успешных шардов и ошибки по неуспешным в
// BatchResults.
//
// Повторные попытки (retry) библиотека не выполняет — это ответственность вызывающей стороны.
func Exec[T any](
	ctx context.Context,
	db BatchRunner,
	rows []T,
	prehasher func(T) []byte,
	query func(BucketID, T) (sql string, args []any),
) (*ExecResult, error) {
	if db == nil {
		return nil, errors.New("batch runner is nil")
	}
	if prehasher == nil {
		return nil, errors.New("func prehasher is nil")
	}
	if query == nil {
		return nil, errors.New("func query is nil")
	}

	dbRole := roleOf(db)

	groups, err := groupRowsByShard(db, rows, prehasher)
	if err != nil {
		return nil, err
	}

	result := &ExecResult{
		BatchResults: make(BatchResults, len(groups)),
	}
	if len(groups) == 0 {
		return result, nil
	}

	eg, ctx := errgroup.WithContext(ctx)
	limit := max(min(db.Concurrency(), len(groups)), 1)
	eg.SetLimit(limit)

	var mu sync.Mutex

	for shard, entries := range groups {
		eg.Go(func() error {
			tags, shardErr := runExecBatch(ctx, db, shard, entries, query)

			mu.Lock()
			defer mu.Unlock()

			batchResult := BatchResult{CommandTags: tags, Err: shardErr, Role: dbRole}
			result.BatchResults[shard] = batchResult
			if shardErr == nil {
				result.Total += len(tags)
				for _, tag := range tags {
					result.RowsAffected += tag.RowsAffected()
				}
			}
			return nil // не прерываем errgroup — ошибки собираются в BatchResults
		})
	}

	_ = eg.Wait()
	return result, result.Err()
}
