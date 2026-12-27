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
	// OpExec — выполнение запроса без возврата строк.
	OpExec Operation = "exec"
	// OpQuery — выполнение запроса с возвратом строк.
	OpQuery Operation = "query"
	// OpQueryRow — выполнение запроса одной строки.
	OpQueryRow Operation = "query_row"
	// OpSendBatch — отправка батча через SendBatch.
	OpSendBatch Operation = "send_batch"
	// OpBegin — начало транзакции.
	OpBegin Operation = "begin"
	// OpBeginTx — начало транзакции с опциями.
	OpBeginTx Operation = "begin_tx"
	// OpCommit — фиксация транзакции.
	OpCommit Operation = "commit"
	// OpRollback — откат транзакции.
	OpRollback Operation = "rollback"
	// OpPrepare — подготовка запроса.
	OpPrepare Operation = "prepare"
	// OpCopyFrom — копирование данных через CopyFrom.
	OpCopyFrom Operation = "copy_from"
	// OpBatch — выполнение батча на шарде через RunBatch.
	OpBatch Operation = "batch"
	// OpPing — проверка доступности шарда.
	OpPing Operation = "ping"
)

// OperationInfo описывает операцию, передаваемую в Observer.
// Role заполнен всегда: RoleMaster для корневого *Client и выбранная роль
// для представления, полученного через WithRole.
// Для операций на уровне бакета и его транзакций заполнены Shard, Bucket, Schema и Role.
// Для RunBatch заполнены Shard, Role и BatchSize; Bucket/Schema не заполняются,
// так как один батч может содержать запросы к нескольким бакетам одного шарда.
// Для Ping заполнены Shard и Role.
type OperationInfo struct {
	Operation Operation   // тип операции pgxs
	Shard     string      // имя шарда
	Bucket    BucketID    // номер бакета
	Schema    string      // имя схемы бакета
	Role      ClusterRole // роль кластера
	BatchSize int         // размер батча для OpBatch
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

// noopFinish — функция завершения по умолчанию, когда Observer не задан.
func noopFinish(error) {}

// hasObserver сообщает, задан ли Observer у клиента.
func (c *Client) hasObserver() bool {
	return c != nil && c.observer != nil
}

// startOperation запускает наблюдение операции через Observer, если он задан.
// Nil-контекст или nil-функция завершения от Observer заменяются безопасными
// значениями, чтобы вызывающий код мог не проверять их отдельно.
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
//   - завершить операцию SendBatch при Close (или сразу, если пул вернул nil)
//     и передать в Observer первую возникшую ошибку;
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

// observedBatchResults оборачивает pgx.BatchResults для наблюдаемости
// и освобождения lifecycle-lease.
type observedBatchResults struct {
	br     pgx.BatchResults
	finish func(error)
	lease  *clientLease

	once sync.Once
	mu   sync.Mutex
	err  error
}

// record запоминает первую ошибку операции; последующие ошибки игнорируются.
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

// Exec выполняет запрос батча и запоминает его ошибку.
func (r *observedBatchResults) Exec() (pgconn.CommandTag, error) {
	tag, err := r.br.Exec()
	r.record(err)
	return tag, err
}

// Query выполняет запрос батча с возвратом строк и запоминает его ошибку.
func (r *observedBatchResults) Query() (pgx.Rows, error) {
	rows, err := r.br.Query()
	r.record(err)
	return rows, err
}

// QueryRow возвращает строку батча, ошибка Scan которой также запоминается.
func (r *observedBatchResults) QueryRow() pgx.Row {
	row := r.br.QueryRow()
	if row == nil {
		return nil
	}
	return &observedBatchRow{row: row, results: r}
}

// Close закрывает результаты батча и ровно один раз завершает операцию и lease.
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

// observedBatchRow оборачивает строку результата батча для записи ошибки Scan.
type observedBatchRow struct {
	row     pgx.Row
	results *observedBatchResults
}

// Scan выполняет Scan и передаёт ошибку в observedBatchResults.record.
func (r *observedBatchRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	r.results.record(err)
	return err
}

// Ping проверяет доступность пулов роли этого клиента на всех шардах параллельно.
// Для корневого *Client это RoleMaster; для представления из WithRole — его роль.
// Возвращает nil, если все шарды ответили, иначе *MultiShardError с
// *ShardError для каждого недоступного шарда.
// Для каждого шарда создаётся операция OpPing в Observer с Role этой роли.
// Для проверки конкретной роли независимо от представления используйте PingRole.
func (c *Client) Ping(ctx context.Context) error {
	return c.pingRole(ctx, c.role)
}

// PingRole проверяет доступность указанной роли на всех шардах параллельно.
// Если роль не настроена для шарда, этот шард попадает в *MultiShardError
// с ошибкой, оборачивающей ErrRoleUnavailable. Автоматического fallback нет.
// Для каждого шарда создаётся операция OpPing в Observer с указанной ролью.
func (c *Client) PingRole(ctx context.Context, role ClusterRole) error {
	return c.pingRole(ctx, role)
}

// pingRole проверяет доступность указанной роли на всех шардах параллельно
// и агрегирует ошибки в *MultiShardError.
func (c *Client) pingRole(ctx context.Context, role ClusterRole) error {
	if !role.valid() {
		return fmt.Errorf("%w: %q", ErrInvalidRole, role)
	}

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
				Role:      role,
			})

			var shardErr *ShardError
			pool, getErr := c.wrapPool.GetPool(shard.Name, role)
			if getErr != nil {
				shardErr = newShardErrorForRole(shard.Name, role, fmt.Errorf("get pool: %w", getErr))
			} else if pingErr := pool.Ping(sctx); pingErr != nil {
				shardErr = newShardErrorForRole(shard.Name, role, fmt.Errorf("ping: %w", pingErr))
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
