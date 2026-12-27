package pgxs

import (
	"context"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5"
)

// ErrClientClosed возвращается для новых операций, если клиент уже начал
// завершение работы (StateDraining) или полностью закрыт (StateClosed).
//
// Важно отличать эту ошибку от ошибок БД и ошибок конфигурации: она означает,
// что запрос даже не был отправлен в пул, потому что жизненный цикл клиента
// завершается. Ошибку можно проверять через errors.Is(err, pgxs.ErrClientClosed).
var ErrClientClosed = errors.New("pgxs: client is closed")

// ClientState описывает состояние жизненного цикла клиента.
//
// Переходы состояний:
//
//	StateOpen ──Shutdown()──▶ StateDraining ──пулы закрыты──▶ StateClosed
//
// В состоянии StateOpen клиент принимает новые операции.
// В состоянии StateDraining новые операции отклоняются с ErrClientClosed,
// а уже начатые (in-flight) операции могут продолжить работу и завершиться.
// В состоянии StateClosed все пулы закрыты, новых операций нет.
type ClientState int

const (
	// StateOpen — обычная работа: клиент принимает новые операции.
	StateOpen ClientState = iota
	// StateDraining — идёт остановка: новые операции отклоняются,
	// уже начатые операции дорабатывают.
	StateDraining
	// StateClosed — пулы закрыты, клиент полностью остановлен.
	StateClosed
)

// String возвращает строковое представление состояния для логов и метрик.
func (s ClientState) String() string {
	switch s {
	case StateOpen:
		return "open"
	case StateDraining:
		return "draining"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// clientLifecycle хранит синхронизацию и счётчики жизненного цикла клиента.
// Нулевое значение соответствует открытому клиенту (StateOpen).
// Указатель на clientLifecycle разделяется корневым клиентом и его
// role-bound представлениями из WithRole.
type clientLifecycle struct {
	// mu защищает state, inFlight, drainedCh и closedCh.
	// Важно: под этим мьютексом никогда не выполняются блокирующие операции
	// (закрытие пулов, ожидание), чтобы State()/InFlight()/acquireLease()
	// всегда отвечали быстро.
	mu sync.Mutex
	// state — текущее состояние клиента; ноль = StateOpen.
	state ClientState
	// inFlight — число активных операций, удерживающих lease.
	inFlight int
	// drainedCh закрывается, когда клиент перешёл в StateDraining и inFlight == 0.
	// Создаётся при переходе в StateDraining (при первом Shutdown).
	drainedCh chan struct{}
	// closedCh создаётся при старте закрытия и закрывается после завершения
	// wrapPool.Close(). Все конкурентные вызовы Shutdown ждут один и тот же канал.
	closedCh chan struct{}
	// closeOnce гарантирует, что wrapPool.Close() будет вызван ровно один раз.
	closeOnce sync.Once
}

// clientLease — токен одной in-flight операции.
//
// Lease выдаётся при старте операции и должен быть освобождён ровно один раз:
// после возврата Exec/Ping/RunBatch, на Scan у QueryRow, на Close у BatchResults
// или на исчерпании/Close у Rows, а для транзакции — на Commit/Rollback.
//
// sync.Once внутри lease защищает от двойного освобождения (например, если
// пользователь дважды вызвал Close у результата или Commit и Rollback у tx).
// nil-lease допустим: Release для nil — no-op. Это используется для вложенных
// транзакций и для wrapTx, созданных в тестах без клиента.
type clientLease struct {
	client *Client
	once   sync.Once
}

// Release освобождает lease. Повторные вызовы безопасны и игнорируются.
func (l *clientLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.client != nil {
			l.client.releaseLease()
		}
	})
}

// acquireLease пытается начать новую операцию.
//
// Возвращает ErrClientClosed, если клиент уже находится в StateDraining или
// StateClosed. Иначе атомарно увеличивает inFlight и возвращает lease, который
// обязан быть освобождён через Release().
func (c *Client) acquireLease() (*clientLease, error) {
	c.lifecycle.mu.Lock()
	defer c.lifecycle.mu.Unlock()

	// Проверяем состояние и увеличиваем счётчик под одним мьютексом:
	// это исключает гонку, когда Shutdown переводит клиент в draining
	// одновременно с началом новой операции.
	if c.lifecycle.state != StateOpen {
		return nil, ErrClientClosed
	}
	c.lifecycle.inFlight++
	return &clientLease{client: c}, nil
}

// releaseLease уменьшает счётчик in-flight операций.
// Если клиент уже в StateDraining и это была последняя операция, закрывает
// drainedCh, тем самым пробуждая Shutdown.
func (c *Client) releaseLease() {
	c.lifecycle.mu.Lock()
	defer c.lifecycle.mu.Unlock()

	if c.lifecycle.inFlight > 0 {
		c.lifecycle.inFlight--
	}
	if c.lifecycle.inFlight == 0 &&
		c.lifecycle.state == StateDraining &&
		c.lifecycle.drainedCh != nil {
		// select защищает от повторного закрытия канала; на практике
		// drainedCh закрывается ровно один раз — при переходе inFlight к нулю.
		select {
		case <-c.lifecycle.drainedCh:
		default:
			close(c.lifecycle.drainedCh)
		}
	}
}

// markDrainingLocked переводит клиент из StateOpen в StateDraining.
// Вызывать только с захваченным c.lifecycle.mu.
//
// Если активных операций нет, drainedCh закрывается сразу, чтобы Shutdown
// мог продолжить без дополнительного ожидания. Если операции есть, Shutdown
// будет ждать, пока releaseLease не закроет drainedCh при inFlight == 0.
func (c *Client) markDrainingLocked() {
	if c.lifecycle.state != StateOpen {
		return
	}
	c.lifecycle.state = StateDraining
	c.lifecycle.drainedCh = make(chan struct{})
	if c.lifecycle.inFlight == 0 {
		close(c.lifecycle.drainedCh)
	}
}

// startClose запускает (один раз) закрытие пулов в фоновой горутине и
// возвращает канал, который закроется после полного завершения закрытия.
//
// Фоновая горутина нужна, чтобы Shutdown(ctx) мог вернуть ctx.Err() по
// таймауту, не прерывая само закрытие пулов: pgxpool.Close() не поддерживает
// контекст и может блокироваться, пока соединения не будут возвращены в пул.
// После запуска закрытия клиент уже не принимает новые операции, даже если
// закрытие пулов ещё не завершилось.
func (c *Client) startClose() chan struct{} {
	c.lifecycle.mu.Lock()
	if c.lifecycle.state == StateOpen {
		c.markDrainingLocked()
	}
	if c.lifecycle.closedCh == nil {
		c.lifecycle.closedCh = make(chan struct{})
	}
	closedCh := c.lifecycle.closedCh
	c.lifecycle.mu.Unlock()

	c.lifecycle.closeOnce.Do(func() {
		go func() {
			// wrapPool может быть nil у тестовых клиентов, созданных
			// только с schemaReplacer; в продакшене New всегда задаёт wrapPool.
			if c.wrapPool != nil {
				c.wrapPool.Close()
			}

			c.lifecycle.mu.Lock()
			c.lifecycle.state = StateClosed
			c.lifecycle.mu.Unlock()

			close(closedCh)
		}()
	})

	return closedCh
}

// Shutdown выполняет управляемое (graceful) завершение работы клиента.
//
// Алгоритм:
//  1. Если клиент уже закрыт — возвращает nil.
//  2. Переводит клиент в StateDraining: новые операции сразу получают
//     ErrClientClosed, уже начатые операции продолжают работу.
//  3. Ждёт завершения всех in-flight операций (leases) или отмены ctx.
//  4. После завершения in-flight операций запускает закрытие пулов всех шардов
//     и ролей (параллельно) и ждёт его завершения или отмены ctx.
//
// Если ctx истёк на этапе ожидания in-flight операций, Shutdown запускает
// закрытие пулов в фоновом режиме и возвращает ctx.Err(). Пулы при этом
// перестают принимать новые соединения, а уже начатые операции не обрываются
// принудительно: pgxpool.Close() дождётся возврата занятых соединений.
// Если ctx истёк на этапе закрытия пулов, Shutdown также возвращает ctx.Err(),
// а закрытие продолжается в фоне.
//
// Shutdown идемпотентен и безопасен для конкурентных вызовов: все вызовы
// разделяют одни и те же каналы drainedCh/closedCh и один вызов wrapPool.Close().
// Вызов на представлении из WithRole останавливает общий базовый клиент.
//
//nolint:contextcheck // nil context здесь явно трактуется как context.Background().
func (c *Client) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.lifecycle.mu.Lock()
	if c.lifecycle.state == StateClosed {
		c.lifecycle.mu.Unlock()
		return nil
	}
	c.markDrainingLocked()
	drainedCh := c.lifecycle.drainedCh
	c.lifecycle.mu.Unlock()

	// Если контекст уже отменён, не ждём in-flight: запускаем закрытие пулов
	// в фоне и сразу сообщаем вызывающему об отмене.
	if err := ctx.Err(); err != nil {
		c.startClose()
		return err
	}

	// Ожидание завершения in-flight операций.
	select {
	case <-drainedCh:
	case <-ctx.Done():
		// Таймаут draining: закрываем пулы в фоне. pgxpool.Close() сам
		// дождётся возврата занятых соединений, поэтому уже начатые операции
		// смогут корректно завершиться, а новые получат ErrClientClosed.
		c.startClose()
		return ctx.Err()
	}

	// Все активные операции завершены — закрываем пулы.
	closedCh := c.startClose()
	select {
	case <-closedCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// State возвращает текущее состояние жизненного цикла клиента.
// Метод безопасен для конкурентного вызова и подходит для readiness
// probe и метрик (например, pgxs_client_state{state="draining"}).
func (c *Client) State() ClientState {
	c.lifecycle.mu.Lock()
	defer c.lifecycle.mu.Unlock()
	return c.lifecycle.state
}

// InFlight возвращает число операций, которые сейчас удерживают lease.
//
// Учитываются не только вызовы методов, но и время удержания результата:
// открытые Rows (до Close/исчерпания), QueryRow (до Scan), SendBatch (до Close),
// транзакции (до Commit/Rollback), а также RunBatch и Ping на всё время работы.
// Значение полезно для диагностики зависшего Shutdown и метрик.
func (c *Client) InFlight() int {
	c.lifecycle.mu.Lock()
	defer c.lifecycle.mu.Unlock()
	return c.lifecycle.inFlight
}

// ensureOpen быстро проверяет, что клиент принимает новые операции.
// Используется при резолве бакета/пула (bucketTargetForRole, resolveKeyForRole),
// когда сам запрос ещё не выполняется.
func (c *Client) ensureOpen() error {
	c.lifecycle.mu.Lock()
	defer c.lifecycle.mu.Unlock()
	if c.lifecycle.state != StateOpen {
		return ErrClientClosed
	}
	return nil
}

// leasedRows оборачивает pgx.Rows и удерживает lease до Close() или до
// исчерпания строк (Next вернул false). Без этого Shutdown мог бы решить,
// что операция Query завершена сразу после возврата метода, хотя соединение
// всё ещё занято чтением строк.
//
// Встраивание pgx.Rows сохраняет все методы интерфейса; переопределены только
// Next и Close, которые управляют освобождением lease.
type leasedRows struct {
	pgx.Rows
	lease *clientLease
}

// Next возвращает следующую строку. Когда строки закончились (Next вернул
// false, в том числе из-за ошибки), lease освобождается: pgx в этот момент
// уже закрывает набор строк.
func (r *leasedRows) Next() bool {
	var ok bool
	// Defer освобождает lease не только при обычном окончании строк,
	// но и при панике нижележащего Next.
	defer func() {
		if !ok {
			r.lease.Release()
		}
	}()
	ok = r.Rows.Next()
	return ok
}

// Close закрывает строки и освобождает lease. Повторный вызов безопасен:
// lease защищён sync.Once, а Close у нижележащих строк вызывается как обычно.
func (r *leasedRows) Close() {
	// Defer гарантирует освобождение lease даже при панике в нижележащем Close.
	defer r.lease.Release()
	r.Rows.Close()
}

// leasedRow оборачивает pgx.Row и удерживает lease до Scan. Также используется
// для наблюдаемости (finish вызывается один раз на Scan) и для QueryRow в
// транзакции (lease == nil, потому что транзакция уже удерживает свой lease).
//
// Важно: если пользователь получил QueryRow, но не вызвал Scan, lease остаётся
// активным — Shutdown будет ждать (или вернёт таймаут). Это соответствует
// реальному удержанию операции и помогает выявлять утечки.
type leasedRow struct {
	row    pgx.Row
	finish func(error)
	lease  *clientLease
	once   sync.Once
}

// Scan выполняет сканирование строки и ровно один раз завершает наблюдаемую
// операцию и освобождает lease. Defer гарантирует освобождение lease даже при
// панике в нижележащем Scan; в этом случае finish получает nil-ошибку.
func (r *leasedRow) Scan(dest ...any) (err error) {
	defer func() {
		r.once.Do(func() {
			if r.finish != nil {
				r.finish(err)
			}
			r.lease.Release()
		})
	}()
	return r.row.Scan(dest...)
}
