//go:build pgxs_integration && pgxs_load

package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

const (
	loadDurationEnv        = "PGXS_LOAD_DURATION"
	loadWorkersEnv         = "PGXS_LOAD_WORKERS"
	loadBatchSizeEnv       = "PGXS_LOAD_BATCH_SIZE"
	loadConcurrencyEnv     = "PGXS_LOAD_CONCURRENCY"
	loadReadRatioEnv       = "PGXS_LOAD_READ_RATIO"
	loadUpdateRatioEnv     = "PGXS_LOAD_UPDATE_RATIO"
	loadTxRatioEnv         = "PGXS_LOAD_TX_RATIO"
	loadTxRollbackRatioEnv = "PGXS_LOAD_TX_ROLLBACK_RATIO"
	loadBatchTxEnv         = "PGXS_LOAD_BATCH_TX"
	loadSeedEnv            = "PGXS_LOAD_SEED"

	defaultLoadDuration        = 10 * time.Second
	defaultLoadWorkers         = 8
	defaultLoadBatchSize       = 100
	defaultLoadConcurrency     = 4
	defaultLoadReadRatio       = 30
	defaultLoadUpdateRatio     = 10
	defaultLoadTxRatio         = 10
	defaultLoadTxRollbackRatio = 25
	loadTxRows                 = 5
)

var errLoadRollback = errors.New("load transaction rollback")

type loadConfig struct {
	duration        time.Duration
	workers         int
	batchSize       int
	concurrency     int
	readRatio       int
	updateRatio     int
	txRatio         int
	txRollbackRatio int
	batchTx         bool
	seed            uint64
}

type loadOpMetrics struct {
	ops       int64
	rows      int64
	latencies []time.Duration
}

type loadWorkerResult struct {
	stats          map[string]*loadOpMetrics
	errors         map[string]int64
	insertedRows   int64
	rolledBackTxs  int64
	rolledBackRows int64
}

//nolint:gocognit,gocyclo // линейный сценарий нагрузочного теста: подготовка, воркеры, проверки и метрики.
func TestLoad(t *testing.T) {
	cfg := loadConfigFromEnv(t)
	env := newTestEnv(t,
		pgxs.WithConcurrency(cfg.concurrency),
		pgxs.WithBatchTx(cfg.batchTx),
	)
	env.reset(t)

	syncClient, err := env.client.WithRole(pgxs.RoleSync)
	require.NoError(t, err)
	asyncClient, err := env.client.WithRole(pgxs.RoleAsync)
	require.NoError(t, err)
	readClients := []*pgxs.Client{env.client, syncClient, asyncClient}

	seedUsers, seedPerBucket := loadSeedUsers(t, env, cfg.batchSize)
	seedNames := make(map[string]string, len(seedUsers))
	for _, u := range seedUsers {
		seedNames[string(u.ID)] = u.Name
	}

	t.Logf("load config duration=%s workers=%d batch_size=%d concurrency=%d "+
		"read_ratio=%d update_ratio=%d tx_ratio=%d tx_rollback_ratio=%d "+
		"batch_tx=%t seed=%d",
		cfg.duration, cfg.workers, cfg.batchSize, cfg.concurrency,
		cfg.readRatio, cfg.updateRatio, cfg.txRatio, cfg.txRollbackRatio,
		cfg.batchTx, cfg.seed,
	)

	results := make([]loadWorkerResult, cfg.workers)
	errCh := make(chan error, cfg.workers)

	var wg sync.WaitGroup
	startedAt := time.Now()
	deadline := startedAt.Add(cfg.duration)

	for worker := range cfg.workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			res := loadWorkerResult{
				stats:  make(map[string]*loadOpMetrics),
				errors: make(map[string]int64),
			}
			state := newLoadRandom(cfg.seed, worker)
			rowSeq := 0
			opSeq := 0

			for time.Now().Before(deadline) && t.Context().Err() == nil {
				roll := int(nextLoadUint64(&state) % 100)
				operationStarted := time.Now()

				var (
					key   string
					rows  int64
					opErr error
				)

				switch {
				case roll < cfg.readRatio:
					opSeq++
					roleClient := readClients[opSeq%len(readClients)]
					if opSeq%2 == 0 {
						key = "query:" + roleClient.Role().String()
						batch := pickSeedBatch(seedUsers, &state, cfg.batchSize)
						var users []testUser
						users, opErr = pgxs.Query(t.Context(), roleClient, batch,
							testUserPrehash,
							func(_ pgxs.BucketID, u testUser) (string, []any) {
								return selectUserSQL, []any{string(u.ID)}
							},
							scanLoadUser,
						)
						if opErr == nil {
							opErr = validateLoadRead(users, cfg.batchSize, seedNames)
							rows = int64(len(users))
						}
					} else {
						key = "foreach:" + roleClient.Role().String()
						var counts []int
						counts, opErr = pgxs.ForEachRow(t.Context(), roleClient,
							scanLoadCount,
							`SELECT COUNT(*) FROM {schema}.users`,
						)
						if opErr == nil {
							if len(counts) != int(testBuckets) {
								opErr = fmt.Errorf("foreach returned %d buckets, want %d",
									len(counts), testBuckets)
							} else {
								for _, count := range counts {
									if count < seedPerBucket {
										opErr = fmt.Errorf("foreach count = %d, want >= %d",
											count, seedPerBucket)
										break
									}
								}
							}
							rows = int64(len(counts))
						}
					}

				case roll < cfg.readRatio+cfg.updateRatio:
					key = "update"
					batch := pickSeedBatch(seedUsers, &state, cfg.batchSize)
					// Единый порядок блокировок по id исключает взаимные
					// deadlock'и между батчевыми транзакциями разных воркеров.
					sort.Slice(batch, func(i, j int) bool {
						return batch[i].ID < batch[j].ID
					})
					var result *pgxs.ExecResult
					result, opErr = pgxs.Exec(t.Context(), env.client, batch,
						testUserPrehash,
						func(_ pgxs.BucketID, u testUser) (string, []any) {
							return `UPDATE {schema}.users SET age = age + 1 WHERE id = $1`,
								[]any{string(u.ID)}
						},
					)
					if opErr == nil {
						rows, opErr = validateLoadExecResult("update", result, len(batch))
					}

				case roll < cfg.readRatio+cfg.updateRatio+cfg.txRatio:
					key = "tx"
					rollback := int(nextLoadUint64(&state)%100) < cfg.txRollbackRatio
					if rollback {
						key = "tx_rollback"
					}
					txRowCount := min(cfg.batchSize, loadTxRows)
					users := newLoadUsersForBucket(worker, &rowSeq, txRowCount)
					opErr = env.client.BeginPrehasherFunc(t.Context(), users[0].ID, func(tx pgx.Tx) error {
						for _, u := range users {
							tag, err := tx.Exec(t.Context(), insertUserSQL,
								string(u.ID), u.Name, u.Age)
							if err != nil {
								return err
							}
							if tag.RowsAffected() != 1 {
								return fmt.Errorf("tx insert %s: rows affected = %d, want 1",
									u.ID, tag.RowsAffected())
							}
						}
						if rollback {
							return errLoadRollback
						}
						return nil
					})
					if rollback {
						if errors.Is(opErr, errLoadRollback) {
							opErr = nil
							res.rolledBackTxs++
							res.rolledBackRows += int64(len(users))
						} else if opErr == nil {
							opErr = errors.New("rollback transaction unexpectedly committed")
						}
					} else if opErr == nil {
						res.insertedRows += int64(len(users))
						rows = int64(len(users))
					}

				default:
					key = "insert"
					batch := newLoadUsers(worker, &rowSeq, cfg.batchSize)
					var result *pgxs.ExecResult
					result, opErr = pgxs.Exec(t.Context(), env.client, batch,
						testUserPrehash, insertUserQuery)
					if opErr == nil {
						rows, opErr = validateLoadExecResult("insert", result, len(batch))
						if opErr == nil {
							res.insertedRows += rows
						}
					}
				}

				latency := time.Since(operationStarted)
				if opErr != nil {
					res.errors[key]++
					errCh <- fmt.Errorf("worker %d: %s: %w", worker, key, opErr)
					results[worker] = res
					return
				}

				stat := res.stats[key]
				if stat == nil {
					stat = &loadOpMetrics{}
					res.stats[key] = stat
				}
				stat.ops++
				stat.rows += rows
				stat.latencies = append(stat.latencies, latency)
			}

			results[worker] = res
		}(worker)
	}

	wg.Wait()
	close(errCh)
	elapsed := time.Since(startedAt)

	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}

	var (
		totalStats          = make(map[string]*loadOpMetrics)
		totalErrors         = make(map[string]int64)
		totalInsertedRows   int64
		totalRolledBackTxs  int64
		totalRolledBackRows int64
	)
	for _, res := range results {
		totalInsertedRows += res.insertedRows
		totalRolledBackTxs += res.rolledBackTxs
		totalRolledBackRows += res.rolledBackRows
		for key, stat := range res.stats {
			total := totalStats[key]
			if total == nil {
				total = &loadOpMetrics{}
				totalStats[key] = total
			}
			total.ops += stat.ops
			total.rows += stat.rows
			total.latencies = append(total.latencies, stat.latencies...)
		}
		for key, count := range res.errors {
			totalErrors[key] += count
		}
	}

	if len(totalErrors) > 0 {
		errorKeys := make([]string, 0, len(totalErrors))
		for key := range totalErrors {
			errorKeys = append(errorKeys, key)
		}
		sort.Strings(errorKeys)
		for _, key := range errorKeys {
			t.Logf("load errors op=%s count=%d", key, totalErrors[key])
		}
	}
	require.NoError(t, errors.Join(errs...))

	var totalOps int64
	for _, stat := range totalStats {
		totalOps += stat.ops
	}
	require.Positive(t, totalOps, "load test must complete at least one operation")

	expectedRows := int64(len(seedUsers)) + totalInsertedRows
	require.Equal(t, expectedRows, int64(env.totalUsers(t)),
		"all inserted rows must be present in the buckets")
	require.Equal(t, expectedRows, int64(loadDistinctUsers(t, env)),
		"all inserted row ids must be unique")

	// Инвариант: после завершения нагрузки не осталось in-flight операций.
	require.Equal(t, 0, env.client.InFlight())

	for _, role := range []pgxs.ClusterRole{pgxs.RoleMaster, pgxs.RoleSync, pgxs.RoleAsync} {
		stats := env.client.StatsForRole(role)
		require.Len(t, stats, 2, "missing pool stats for role %s", role)
		for _, shard := range []string{"shard_1", "shard_2"} {
			st, ok := stats[shard]
			require.True(t, ok, "missing pool stats for %s/%s", role, shard)
			t.Logf("pool role=%s shard=%s max_conns=%d total_conns=%d acquired_conns=%d idle_conns=%d "+
				"acquire_count=%d empty_acquire_count=%d acquire_duration_ms=%.3f empty_acquire_wait_ms=%.3f",
				role,
				shard,
				st.MaxConns(),
				st.TotalConns(),
				st.AcquiredConns(),
				st.IdleConns(),
				st.AcquireCount(),
				st.EmptyAcquireCount(),
				float64(st.AcquireDuration().Microseconds())/1000,
				float64(st.EmptyAcquireWaitTime().Microseconds())/1000,
			)
		}
	}

	seconds := elapsed.Seconds()
	opKeys := make([]string, 0, len(totalStats))
	for key := range totalStats {
		opKeys = append(opKeys, key)
	}
	sort.Strings(opKeys)
	for _, key := range opKeys {
		stat := totalStats[key]
		slices.Sort(stat.latencies)
		p50 := latencyPercentile(stat.latencies, 0.50)
		p95 := latencyPercentile(stat.latencies, 0.95)
		p99 := latencyPercentile(stat.latencies, 0.99)
		maxLatency := time.Duration(0)
		if len(stat.latencies) > 0 {
			maxLatency = stat.latencies[len(stat.latencies)-1]
		}
		t.Logf("load op=%s ops=%d rows=%d ops_per_sec=%.1f rows_per_sec=%.1f "+
			"latency_ms p50=%.3f p95=%.3f p99=%.3f max=%.3f",
			key, stat.ops, stat.rows,
			float64(stat.ops)/seconds,
			float64(stat.rows)/seconds,
			durationMs(p50), durationMs(p95), durationMs(p99), durationMs(maxLatency),
		)
	}

	t.Logf("load metrics elapsed=%s requested_duration=%s workers=%d batch_size=%d concurrency=%d "+
		"total_ops=%d inserted_rows=%d rolled_back_txs=%d rolled_back_rows=%d total_rows=%d "+
		"ops_per_sec=%.1f inserted_rows_per_sec=%.1f",
		elapsed, cfg.duration, cfg.workers, cfg.batchSize, cfg.concurrency,
		totalOps, totalInsertedRows, totalRolledBackTxs, totalRolledBackRows, expectedRows,
		float64(totalOps)/seconds, float64(totalInsertedRows)/seconds,
	)

	// Инвариант: клиент корректно закрывается после нагрузки, а role-bound
	// представления разделяют с ним lifecycle.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, env.client.Shutdown(shutdownCtx))
	require.Equal(t, pgxs.StateClosed, env.client.State())
	require.Equal(t, 0, env.client.InFlight())
	require.ErrorIs(t, env.client.Ping(context.Background()), pgxs.ErrClientClosed)
	require.ErrorIs(t, syncClient.Ping(context.Background()), pgxs.ErrClientClosed)
	require.ErrorIs(t, asyncClient.Ping(context.Background()), pgxs.ErrClientClosed)

	t.Run("context cancellation releases lease", func(t *testing.T) {
		subEnv := newTestEnv(t,
			pgxs.WithConcurrency(cfg.concurrency),
			pgxs.WithBatchTx(cfg.batchTx),
		)
		subEnv.reset(t)

		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		_, err := pgxs.ForEachRow(ctx, subEnv.client, scanLoadCount,
			`SELECT 1 FROM pg_sleep(0.25)`)
		require.Error(t, err)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 0, subEnv.client.InFlight())

		_, err = pgxs.ForEachRow(t.Context(), subEnv.client, scanLoadCount,
			`SELECT COUNT(*) FROM {schema}.users`)
		require.NoError(t, err)
		require.Equal(t, 0, subEnv.client.InFlight())
	})

	t.Run("shutdown drains active operations", func(t *testing.T) {
		subEnv := newTestEnv(t)
		subEnv.reset(t)

		const workers = 4
		var wg sync.WaitGroup
		workerErrCh := make(chan error, workers)
		for worker := range workers {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for {
					_, err := pgxs.ForEachRow(t.Context(), subEnv.client, scanLoadCount,
						`SELECT 1 FROM pg_sleep(0.1)`)
					if err == nil {
						continue
					}
					if errors.Is(err, pgxs.ErrClientClosed) {
						return
					}
					workerErrCh <- fmt.Errorf("worker %d: %w", worker, err)
					return
				}
			}(worker)
		}

		deadline := time.Now().Add(5 * time.Second)
		for subEnv.client.InFlight() == 0 {
			require.True(t, time.Now().Before(deadline),
				"load workers did not start any operation")
			time.Sleep(5 * time.Millisecond)
		}

		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, subEnv.client.Shutdown(shutdownCtx))
		require.Equal(t, pgxs.StateClosed, subEnv.client.State())
		require.Equal(t, 0, subEnv.client.InFlight())

		wg.Wait()
		close(workerErrCh)
		var workerErrs []error
		for err := range workerErrCh {
			workerErrs = append(workerErrs, err)
		}
		require.NoError(t, errors.Join(workerErrs...))

		_, err := pgxs.ForEachRow(context.Background(), subEnv.client, scanLoadCount,
			`SELECT COUNT(*) FROM {schema}.users`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		require.Equal(t, 0, subEnv.client.InFlight())
	})
}

func loadConfigFromEnv(t *testing.T) loadConfig {
	t.Helper()

	cfg := loadConfig{
		duration:        loadDurationFromEnv(t),
		workers:         loadPositiveIntFromEnv(t, loadWorkersEnv, defaultLoadWorkers),
		batchSize:       loadPositiveIntFromEnv(t, loadBatchSizeEnv, defaultLoadBatchSize),
		concurrency:     loadPositiveIntFromEnv(t, loadConcurrencyEnv, defaultLoadConcurrency),
		readRatio:       loadRatioFromEnv(t, loadReadRatioEnv, defaultLoadReadRatio),
		updateRatio:     loadRatioFromEnv(t, loadUpdateRatioEnv, defaultLoadUpdateRatio),
		txRatio:         loadRatioFromEnv(t, loadTxRatioEnv, defaultLoadTxRatio),
		txRollbackRatio: loadRatioFromEnv(t, loadTxRollbackRatioEnv, defaultLoadTxRollbackRatio),
		batchTx:         loadBoolFromEnv(t, loadBatchTxEnv, true),
		seed:            loadSeedFromEnv(t),
	}
	require.LessOrEqual(t, cfg.readRatio+cfg.updateRatio+cfg.txRatio, 100,
		"sum of %s, %s and %s must be <= 100",
		loadReadRatioEnv, loadUpdateRatioEnv, loadTxRatioEnv)
	return cfg
}

func loadDurationFromEnv(t *testing.T) time.Duration {
	t.Helper()

	raw := os.Getenv(loadDurationEnv)
	if raw == "" {
		return defaultLoadDuration
	}
	d, err := time.ParseDuration(raw)
	require.NoErrorf(t, err, "invalid %s=%q", loadDurationEnv, raw)
	require.Positivef(t, d, "%s must be positive", loadDurationEnv)
	return d
}

func loadPositiveIntFromEnv(t *testing.T, key string, fallback int) int {
	t.Helper()

	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	require.NoErrorf(t, err, "invalid %s=%q", key, raw)
	require.Positivef(t, n, "%s must be positive", key)
	return n
}

func loadRatioFromEnv(t *testing.T, key string, fallback int) int {
	t.Helper()

	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	require.NoErrorf(t, err, "invalid %s=%q", key, raw)
	require.GreaterOrEqualf(t, n, 0, "%s must be >= 0", key)
	require.LessOrEqualf(t, n, 100, "%s must be <= 100", key)
	return n
}

func loadBoolFromEnv(t *testing.T, key string, fallback bool) bool {
	t.Helper()

	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseBool(raw)
	require.NoErrorf(t, err, "invalid %s=%q", key, raw)
	return value
}

func loadSeedFromEnv(t *testing.T) uint64 {
	t.Helper()

	raw := os.Getenv(loadSeedEnv)
	if raw == "" {
		return uint64(time.Now().UnixNano())
	}
	seed, err := strconv.ParseUint(raw, 10, 64)
	require.NoErrorf(t, err, "invalid %s=%q", loadSeedEnv, raw)
	return seed
}

func loadSeedUsers(t *testing.T, env *testEnv, batchSize int) ([]testUser, int) {
	t.Helper()

	perBucket := max(batchSize/2, 16)
	seedUsers := make([]testUser, 0, perBucket*int(testBuckets))
	for bucket := range pgxs.BucketID(testBuckets) {
		users := usersForBucket(fmt.Sprintf("load-seed-%d", bucket), bucket, perBucket)
		env.insert(t, bucket, users...)
		seedUsers = append(seedUsers, users...)
	}
	return seedUsers, perBucket
}

func newLoadUsers(worker int, seq *int, n int) []testUser {
	batch := make([]testUser, n)
	for i := range batch {
		batch[i] = newLoadUser(worker, seq)
	}
	return batch
}

// newLoadUsersForBucket создаёт n пользователей, все из которых попадают в
// один бакет: транзакция выполняется в схеме одного бакета, поэтому строки
// должны принадлежать именно ему.
func newLoadUsersForBucket(worker int, seq *int, n int) []testUser {
	users := make([]testUser, 0, n)
	var bucket pgxs.BucketID
	for len(users) < n {
		u := newLoadUser(worker, seq)
		uBucket := bucketForKey(u.ID)
		if len(users) == 0 {
			bucket = uBucket
		}
		if uBucket == bucket {
			users = append(users, u)
		}
	}
	return users
}

func newLoadUser(worker int, seq *int) testUser {
	*seq++
	value := *seq
	return testUser{
		ID:   testKey(fmt.Sprintf("load-%d-%d", worker, value)),
		Name: "load-user",
		Age:  value % 100,
	}
}

func validateLoadExecResult(kind string, result *pgxs.ExecResult, want int) (int64, error) {
	if result == nil {
		return 0, fmt.Errorf("%s returned nil result", kind)
	}
	if result.Total != want {
		return 0, fmt.Errorf("%s total = %d, want %d", kind, result.Total, want)
	}
	if result.RowsAffected != int64(want) {
		return 0, fmt.Errorf("%s rows affected = %d, want %d",
			kind, result.RowsAffected, want)
	}
	return result.RowsAffected, nil
}

func pickSeedBatch(seedUsers []testUser, state *uint64, n int) []testUser {
	batch := make([]testUser, n)
	for i := range batch {
		batch[i] = seedUsers[nextLoadUint64(state)%uint64(len(seedUsers))]
	}
	return batch
}

func scanLoadUser(rows pgx.Rows) (testUser, error) {
	var (
		rawID string
		u     testUser
	)
	if err := rows.Scan(&rawID, &u.Name, &u.Age); err != nil {
		return testUser{}, err
	}
	u.ID = testKey(rawID)
	return u, nil
}

func scanLoadCount(rows pgx.Rows) (int, error) {
	var count int
	err := rows.Scan(&count)
	return count, err
}

func validateLoadRead(users []testUser, want int, seedNames map[string]string) error {
	if len(users) != want {
		return fmt.Errorf("query returned %d rows, want %d", len(users), want)
	}
	for _, u := range users {
		wantName, ok := seedNames[string(u.ID)]
		if !ok {
			return fmt.Errorf("query returned unknown id %q", u.ID)
		}
		if u.Name != wantName {
			return fmt.Errorf("query returned name %q for id %q, want %q",
				u.Name, u.ID, wantName)
		}
	}
	return nil
}

func loadDistinctUsers(t *testing.T, env *testEnv) int {
	t.Helper()

	total := 0
	for bucket, pool := range env.buckets {
		query := fmt.Sprintf("SELECT COUNT(DISTINCT id) FROM %s.users", schemaName(bucket))
		var count int
		require.NoError(t, pool.QueryRow(t.Context(), query).Scan(&count))
		total += count
	}
	return total
}

//nolint:gosec // worker — неотрицательный счётчик воркеров (0..cfg.workers-1).
func newLoadRandom(seed uint64, worker int) uint64 {
	state := seed ^ (uint64(worker+1) * 0x9e3779b97f4a7c15)
	if state == 0 {
		state = uint64(worker + 1)
	}
	return state
}

func nextLoadUint64(state *uint64) uint64 {
	x := *state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	*state = x
	return x
}

func latencyPercentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := max(int(math.Ceil(p*float64(len(sorted))))-1, 0)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func durationMs(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
