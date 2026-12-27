package pgxs

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WrapPool — менеджер пулов соединений по шардам и ролям кластера.
type WrapPool interface {
	// GetPool возвращает пул шарда для указанной роли кластера.
	// Если менеджер закрыт, возвращается ErrClientClosed; если роль
	// неизвестна — ErrInvalidRole; если роль для шарда не настроена —
	// ошибка с ErrRoleUnavailable.
	GetPool(shardName string, role ClusterRole) (Pool, error)
	// Stats возвращает статистику мастер-пулов (RoleMaster) по шардам.
	Stats() map[string]*pgxpool.Stat
	// StatsForRole возвращает статистику пулов указанной роли по шардам.
	StatsForRole(role ClusterRole) map[string]*pgxpool.Stat
	// Close закрывает все пулы и очищает менеджер.
	Close()
}

// poolKey — ключ пула в менеджере: один шард может иметь несколько ролей.
type poolKey struct {
	shard string
	role  ClusterRole
}

// wrapPool управляет пулами соединений для всех шардов.
//
// Жизненный цикл менеджера:
//   - до Close() поле pools содержит пулы всех настроенных шардов и ролей,
//     closed == false;
//   - Close() под мьютексом помечает менеджер закрытым, забирает карту пулов
//     и обнуляет её, затем отпускает мьютекс и закрывает пулы параллельно.
//
// Мьютекс никогда не удерживается во время pool.Close(): это позволяет
// GetPool/Stats быстро возвращать закрытое состояние и не блокировать
// вызывающих на время остановки медленного шарда.
type wrapPool struct {
	mu     sync.RWMutex
	pools  map[poolKey]Pool // (имя шарда, роль) -> пул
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
func WithPoolMaxConns(maxConns int) PoolOption {
	return func(cfg *pgxpool.Config) {
		if maxConns > 0 {
			cfg.MaxConns = clampPoolConns(maxConns)
		}
	}
}

// WithPoolMinConns устанавливает минимальное количество соединений в пуле.
func WithPoolMinConns(minConns int) PoolOption {
	return func(cfg *pgxpool.Config) {
		if minConns >= 0 {
			cfg.MinConns = clampPoolConns(minConns)
		}
	}
}

// clampPoolConns приводит размер пула к int32 без переполнения.
func clampPoolConns(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	//nolint:gosec // n неотрицателен и проверен на верхнюю границу int32.
	return int32(n)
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

// WithPoolConnConfig позволяет передать произвольную функцию настройки *pgxpool.Config.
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

// newPool создаёт менеджер пулов с заданными опциями.
// Пулы создаются для мастера и для каждой настроенной реплики (SyncDSN/AsyncDSN).
// Сначала разбираются и валидируются все DSN, затем создаются и проверяются пулы:
// ошибка в конфигурации реплики обнаруживается до сетевых подключений.
// Если какой-либо пул недоступен, возвращается ошибка, а все уже созданные пулы закрываются.
func newPool(ctx context.Context, cfg *Config, opts ...PoolOption) (*wrapPool, error) {
	pm := &wrapPool{
		pools:  make(map[poolKey]Pool, len(cfg.Shards)),
		config: cfg,
		opts:   opts,
	}

	type poolSpec struct {
		key poolKey
		cfg *pgxpool.Config
	}
	specs := make([]poolSpec, 0, len(cfg.Shards)*3)
	for _, shard := range cfg.Shards {
		for _, role := range []ClusterRole{RoleMaster, RoleSync, RoleAsync} {
			dsn := shard.dsnResolve(role)
			if dsn == "" {
				continue
			}

			poolConfig, err := pgxpool.ParseConfig(dsn)
			if err != nil {
				return nil, fmt.Errorf("failed to parse DSN for shard %s (%s): %w", shard.Name, role, err)
			}
			for _, opt := range opts {
				opt(poolConfig)
			}
			specs = append(specs, poolSpec{
				key: poolKey{shard: shard.Name, role: role},
				cfg: poolConfig,
			})
		}
	}

	for _, spec := range specs {
		pool, err := pgxpool.NewWithConfig(ctx, spec.cfg)
		if err != nil {
			pm.Close()
			return nil, fmt.Errorf("failed to create pool for shard %s (%s): %w", spec.key.shard, spec.key.role, err)
		}

		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			pm.Close()
			return nil, fmt.Errorf("shard %s (%s) is not reachable: %w", spec.key.shard, spec.key.role, err)
		}

		pm.pools[spec.key] = &pgxPool{Pool: pool}
	}

	return pm, nil
}

// GetPool возвращает пул для указанного шарда и роли.
// Если менеджер закрыт, возвращает ErrClientClosed; если роль неизвестна —
// ErrInvalidRole; если шард не найден — ошибку с именем шарда; если роль
// для шарда не настроена — ErrRoleUnavailable.
func (wp *wrapPool) GetPool(shardName string, role ClusterRole) (Pool, error) {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	if wp.closed {
		return nil, ErrClientClosed
	}
	if !role.valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRole, role)
	}
	pool, ok := wp.pools[poolKey{shard: shardName, role: role}]
	if !ok {
		if role == RoleMaster {
			return nil, fmt.Errorf("shard %q not found", shardName)
		}
		return nil, fmt.Errorf("shard %q role %s: %w", shardName, role, ErrRoleUnavailable)
	}
	return pool, nil
}

// Stats возвращает статистику мастер-пулов (RoleMaster): имя шарда -> pgxpool.Stat.
// После начала закрытия возвращает пустую map, не дожидаясь завершения Close.
func (wp *wrapPool) Stats() map[string]*pgxpool.Stat {
	return wp.StatsForRole(RoleMaster)
}

// StatsForRole возвращает статистику пулов указанной роли: имя шарда -> pgxpool.Stat.
// После начала закрытия или для неизвестной роли возвращает пустую map.
func (wp *wrapPool) StatsForRole(role ClusterRole) map[string]*pgxpool.Stat {
	wp.mu.RLock()
	defer wp.mu.RUnlock()

	if wp.closed || !role.valid() {
		return map[string]*pgxpool.Stat{}
	}
	stats := make(map[string]*pgxpool.Stat)
	for key, pool := range wp.pools {
		if key.role == role {
			stats[key.shard] = pool.Stat()
		}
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
