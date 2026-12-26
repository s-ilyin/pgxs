package pgxs

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type WrapPool interface {
	GetPool(shardName string) (Pool, error)
	Stats() map[string]*pgxpool.Stat
	Close()
}

// wrapPool управляет пулами соединений для всех шардов.
//
// Жизненный цикл менеджера:
//   - до Close() поля pools содержат пулы всех шардов, closed == false;
//   - Close() под мьютексом помечает менеджер закрытым, забирает карту пулов
//     и обнуляет её, затем отпускает мьютекс и закрывает пулы параллельно.
//
// Мьютекс никогда не удерживается во время pool.Close(): это позволяет
// GetPool/Stats быстро возвращать закрытое состояние и не блокировать
// вызывающих на время остановки медленного шарда.
type wrapPool struct {
	mu     sync.RWMutex
	pools  map[string]Pool // имя шарда -> пул
	config *Config
	opts   []PoolOption // опции, применённые при создании
	closed bool         // менеджер закрыт (защищается mu)
	// closeOnce гарантирует однократное закрытие пулов и ожидание
	// завершения Close() всеми конкурентными вызовами.
	closeOnce sync.Once
}

// PoolOption определяет функцию настройки конфигурации пула.
type PoolOption func(*pgxpool.Config)

// WithPoolMaxConns устанавливает максимальное количество соединений в пуле.
func WithPoolMaxConns(max int) PoolOption {
	return func(cfg *pgxpool.Config) {
		if max > 0 {
			cfg.MaxConns = int32(max)
		}
	}
}

// WithPoolMinConns устанавливает минимальное количество соединений в пуле.
func WithPoolMinConns(min int) PoolOption {
	return func(cfg *pgxpool.Config) {
		if min >= 0 {
			cfg.MinConns = int32(min)
		}
	}
}

// WithPoolMaxConnIdleTime устанавливает время, после которого неактивное соединение закрывается.
func WithPoolMaxConnIdleTime(d time.Duration) PoolOption {
	return func(cfg *pgxpool.Config) {
		if d > 0 {
			cfg.MaxConnIdleTime = d
		}
	}
}

// WithPoolHealthCheckPeriod устанавливает интервал проверки здоровья соединений.
func WithPoolHealthCheckPeriod(d time.Duration) PoolOption {
	return func(cfg *pgxpool.Config) {
		if d > 0 {
			cfg.HealthCheckPeriod = d
		}
	}
}

// WithPoolMaxConnLifetime устанавливает максимальное время жизни соединения.
func WithPoolMaxConnLifetime(d time.Duration) PoolOption {
	return func(cfg *pgxpool.Config) {
		if d > 0 {
			cfg.MaxConnLifetime = d
		}
	}
}

// WithPoolConnConfig позволяет передать дополнительные настройки pgx.ConnConfig.
// Это расширенная опция для тонкой настройки (например, TLS, пользовательские параметры).
func WithPoolConnConfig(fn func(*pgxpool.Config)) PoolOption {
	return fn
}

// WithPoolTracer устанавливает pgx-трассировщик запросов и батчей (pgx.QueryTracer;
// при поддержке pgx.BatchTracer он используется и для батчей).
// Это низкоуровневая наблюдаемость на уровне SQL/соединения; для операций pgxs
// используйте WithObserver.
func WithPoolTracer(tracer pgx.QueryTracer) PoolOption {
	return func(cfg *pgxpool.Config) {
		cfg.ConnConfig.Tracer = tracer
	}
}

// NewPoolManager создаёт менеджер пулов с заданными опциями.
// Если какой-либо шард недоступен, возвращается ошибка, а все уже созданные пулы закрываются.
func newPool(ctx context.Context, cfg *Config, opts ...PoolOption) (*wrapPool, error) {
	pm := &wrapPool{
		pools:  make(map[string]Pool, len(cfg.Shards)),
		config: cfg,
		opts:   opts,
	}

	for _, shard := range cfg.Shards {
		// Сначала парсим DSN в базовую конфигурацию
		poolConfig, err := pgxpool.ParseConfig(shard.DSN)
		if err != nil {
			pm.Close()
			return nil, fmt.Errorf("failed to parse DSN for shard %s: %w", shard.Name, err)
		}

		// Применяем все опции
		for _, opt := range opts {
			opt(poolConfig)
		}

		// Создаём пул с готовой конфигурацией
		pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			pm.Close()
			return nil, fmt.Errorf("failed to create pool for shard %s: %w", shard.Name, err)
		}

		// Проверяем доступность
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			pm.Close()
			return nil, fmt.Errorf("shard %s is not reachable: %w", shard.Name, err)
		}

		pm.pools[shard.Name] = &pgxPool{Pool: pool}
	}

	return pm, nil
}

// GetPool возвращает пул для указанного шарда.
// Если менеджер закрыт, возвращает ErrClientClosed; если шард не найден —
// ошибку с именем шарда.
func (wp *wrapPool) GetPool(shardName string) (Pool, error) {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	if wp.closed {
		return nil, ErrClientClosed
	}
	pool, ok := wp.pools[shardName]
	if !ok {
		return nil, fmt.Errorf("shard %q not found", shardName)
	}
	return pool, nil
}

// Stats возвращает статистику по всем пулам (имя шарда -> pgxpool.Stat).
// После начала закрытия возвращает пустую map, не дожидаясь завершения Close.
func (wp *wrapPool) Stats() map[string]*pgxpool.Stat {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	if wp.closed {
		return map[string]*pgxpool.Stat{}
	}
	stats := make(map[string]*pgxpool.Stat, len(wp.pools))
	for name, pool := range wp.pools {
		stats[name] = pool.Stat()
	}
	return stats
}

// Close закрывает все пулы параллельно и очищает карту.
//
// Порядок действий важен:
//  1. Под write-lock помечаем менеджер закрытым и забираем карту пулов,
//     сразу обнуляя wp.pools. После этого GetPool/Stats видят закрытое
//     состояние и не ждут завершения закрытия.
//  2. Отпускаем lock.
//  3. Закрываем все пулы в отдельных горутинах и ждём завершения через
//     WaitGroup. Медленный шард больше не задерживает закрытие остальных.
//
// sync.Once делает Close идемпотентным: повторные и конкурентные вызовы
// дожидаются завершения первого вызова и не закрывают пулы повторно.
func (wp *wrapPool) Close() {
	wp.closeOnce.Do(func() {
		wp.mu.Lock()
		wp.closed = true
		pools := wp.pools
		wp.pools = nil
		wp.mu.Unlock()

		var wg sync.WaitGroup
		for _, pool := range pools {
			wg.Go(func() {
				pool.Close()
			})
		}
		wg.Wait()
	})
}
