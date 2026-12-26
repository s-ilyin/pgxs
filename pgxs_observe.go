package pgxs

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Operation — тип операции pgxs для наблюдаемости.
type Operation string

const (
	OpExec      Operation = "exec"
	OpQuery     Operation = "query"
	OpQueryRow  Operation = "query_row"
	OpSendBatch Operation = "send_batch"
	OpBegin     Operation = "begin"
	OpBeginTx   Operation = "begin_tx"
	OpCommit    Operation = "commit"
	OpRollback  Operation = "rollback"
	OpPrepare   Operation = "prepare"
	OpCopyFrom  Operation = "copy_from"
	OpBatch     Operation = "batch"
	OpPing      Operation = "ping"
)

// OperationInfo описывает операцию, передаваемую в Observer.
// Для операций на уровне бакета и его транзакций заполнены Shard, Bucket и Schema.
// Для RunBatch заполнены Shard и BatchSize; Bucket/Schema не заполняются,
// так как один батч может содержать запросы к нескольким бакетам одного шарда.
// Для Ping заполнен Shard.
type OperationInfo struct {
	Operation Operation
	Shard     string
	Bucket    BucketID
	Schema    string
	BatchSize int
}

// Observer — хук для наблюдаемости операций pgxs.
//
// Реализация должна быть безопасна для одновременного вызова из нескольких
// горутин. StartOperation вызывается перед операцией и возвращает контекст
// для неё (например, со span) и функцию завершения. Функция завершения
// вызывается один раз после операции с ошибкой операции (nil при успехе).
//
// Для QueryRow и SendBatch завершение происходит при Scan и Close
// соответственно, так как результат этих операций доступен только там.
type Observer interface {
	StartOperation(ctx context.Context, info OperationInfo) (context.Context, func(err error))
}

// ObserverFunc — адаптер функции под Observer.
type ObserverFunc func(ctx context.Context, info OperationInfo) (context.Context, func(err error))

// StartOperation реализует Observer.
func (f ObserverFunc) StartOperation(ctx context.Context, info OperationInfo) (context.Context, func(err error)) {
	return f(ctx, info)
}

// WithObserver подключает хук наблюдаемости операций клиента.
func WithObserver(observer Observer) ClientOption {
	return func(c *Client) {
		c.observer = observer
	}
}

func noopFinish(error) {}

func (c *Client) hasObserver() bool {
	return c != nil && c.observer != nil
}

func (c *Client) startOperation(ctx context.Context, info OperationInfo) (context.Context, func(error)) {
	if !c.hasObserver() {
		return ctx, noopFinish
	}

	observedCtx, finish := c.observer.StartOperation(ctx, info)
	if observedCtx == nil {
		observedCtx = ctx
	}
	if finish == nil {
		return observedCtx, noopFinish
	}
	return observedCtx, finish
}

// observedQueryRow оборачивает pgx.Row, чтобы зафиксировать результат Scan.
// Если observer не задан, возвращает исходный Row без обёртки.
//
// Используется для QueryRow внутри транзакции: lifecycle-lease там не нужен,
// потому что транзакция уже удерживает свой lease до Commit/Rollback.
func (c *Client) observedQueryRow(
	ctx context.Context,
	info OperationInfo,
	query func(context.Context) pgx.Row,
) pgx.Row {
	if !c.hasObserver() {
		return query(ctx)
	}

	ctx, finish := c.startOperation(ctx, info)
	row := query(ctx)
	if row == nil {
		finish(nil)
		return nil
	}
	// lease == nil: освобождать нечего, finish сработает на Scan.
	return &leasedRow{row: row, finish: finish}
}

// observeBatchResults оборачивает pgx.BatchResults, чтобы:
//   - завершить операцию SendBatch при Close и передать в Observer первую
//     возникшую ошибку;
//   - освободить lifecycle-lease (если он передан) ровно один раз при Close
//     или сразу, если пул вернул nil.
//
// lease может быть nil (например, для SendBatch внутри транзакции, где
// lifecycle уже покрыт lease транзакции).
func observeBatchResults(br pgx.BatchResults, finish func(error), lease *clientLease) pgx.BatchResults {
	if br == nil {
		finish(nil)
		lease.Release()
		return nil
	}
	return &observedBatchResults{br: br, finish: finish, lease: lease}
}

type observedBatchResults struct {
	br     pgx.BatchResults
	finish func(error)
	lease  *clientLease

	once sync.Once
	mu   sync.Mutex
	err  error
}

func (r *observedBatchResults) record(err error) {
	if err == nil {
		return
	}
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
}

func (r *observedBatchResults) Exec() (pgconn.CommandTag, error) {
	tag, err := r.br.Exec()
	r.record(err)
	return tag, err
}

func (r *observedBatchResults) Query() (pgx.Rows, error) {
	rows, err := r.br.Query()
	r.record(err)
	return rows, err
}

func (r *observedBatchResults) QueryRow() pgx.Row {
	row := r.br.QueryRow()
	if row == nil {
		return nil
	}
	return &observedBatchRow{row: row, results: r}
}

func (r *observedBatchResults) Close() (err error) {
	// Defer гарантирует завершение Observer и освобождение lease даже при
	// панике во внутреннем Close; повторные вызовы Close безопасны
	// благодаря sync.Once.
	defer func() {
		r.record(err)

		r.mu.Lock()
		finalErr := r.err
		r.mu.Unlock()

		r.once.Do(func() {
			r.finish(finalErr)
			r.lease.Release()
		})
	}()
	return r.br.Close()
}

type observedBatchRow struct {
	row     pgx.Row
	results *observedBatchResults
}

func (r *observedBatchRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	r.results.record(err)
	return err
}

// Ping проверяет доступность всех шардов параллельно.
// Возвращает nil, если все шарды ответили, иначе *MultiShardError с
// *ShardError для каждого недоступного шарда.
// Для каждого шарда создаётся операция OpPing в Observer.
func (c *Client) Ping(ctx context.Context) error {
	// Ping — единая in-flight операция на всё время параллельной проверки
	// шардов. Если клиент уже закрывается, проверка не запускается.
	lease, err := c.acquireLease()
	if err != nil {
		return err
	}
	defer lease.Release()

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []*ShardError
	)

	for _, shard := range c.config.Shards {
		wg.Add(1)
		go func(shard Shard) {
			defer wg.Done()

			sctx, finish := c.startOperation(ctx, OperationInfo{
				Operation: OpPing,
				Shard:     shard.Name,
			})

			var shardErr *ShardError
			pool, getErr := c.wrapPool.GetPool(shard.Name)
			if getErr != nil {
				shardErr = newShardError(shard.Name, fmt.Errorf("get pool: %w", getErr))
			} else if pingErr := pool.Ping(sctx); pingErr != nil {
				shardErr = newShardError(shard.Name, fmt.Errorf("ping: %w", pingErr))
			}

			if shardErr == nil {
				finish(nil)
				return
			}

			finish(shardErr)
			mu.Lock()
			errs = append(errs, shardErr)
			mu.Unlock()
		}(shard)
	}

	wg.Wait()
	return newMultiShardError(errs)
}
