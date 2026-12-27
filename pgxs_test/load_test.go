//go:build pgxs_integration && pgxs_load

package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

const (
	loadDurationEnv = "PGXS_LOAD_DURATION"
	loadWorkersEnv  = "PGXS_LOAD_WORKERS"
	loadBatchSize   = 100

	defaultLoadDuration = 10 * time.Second
	defaultLoadWorkers  = 8
)

func TestLoad(t *testing.T) {
	env := newTestEnv(t)
	env.reset(t)

	duration := loadDurationFromEnv(t)
	workers := loadWorkersFromEnv(t)

	type workerResult struct {
		rows      int64
		batches   int64
		latencies []time.Duration
	}

	results := make([]workerResult, workers)
	errCh := make(chan error, workers)

	var wg sync.WaitGroup
	startedAt := time.Now()
	deadline := startedAt.Add(duration)

	for worker := range workers {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			var (
				seq int
				res workerResult
			)
			for time.Now().Before(deadline) && t.Context().Err() == nil {
				batch := make([]testUser, loadBatchSize)
				for i := range batch {
					seq++
					batch[i] = testUser{
						ID:   testKey(fmt.Sprintf("load-%d-%d", worker, seq)),
						Name: "load-user",
						Age:  seq % 100,
					}
				}

				batchStarted := time.Now()
				execResult, err := pgxs.Exec(t.Context(), env.client, batch,
					testUserPrehash, insertUserQuery)
				latency := time.Since(batchStarted)
				if err != nil {
					errCh <- fmt.Errorf("worker %d: %w", worker, err)
					return
				}
				if execResult.Total != len(batch) {
					errCh <- fmt.Errorf("worker %d: total = %d, want %d",
						worker, execResult.Total, len(batch))
					return
				}
				if execResult.RowsAffected != int64(len(batch)) {
					errCh <- fmt.Errorf("worker %d: rows affected = %d, want %d",
						worker, execResult.RowsAffected, len(batch))
					return
				}

				res.rows += execResult.RowsAffected
				res.batches++
				res.latencies = append(res.latencies, latency)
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
	require.NoError(t, errors.Join(errs...))

	var (
		totalRows    int64
		totalBatches int64
		latencies    []time.Duration
	)
	for _, res := range results {
		totalRows += res.rows
		totalBatches += res.batches
		latencies = append(latencies, res.latencies...)
	}
	require.Greater(t, totalBatches, int64(0), "load test must complete at least one batch")
	require.Equal(t, int64(env.totalUsers(t)), totalRows,
		"all inserted rows must be present in the buckets")

	// Инвариант: после завершения нагрузки не осталось in-flight операций.
	require.Equal(t, 0, env.client.InFlight())

	stats := env.client.Stats()
	require.Len(t, stats, 2)
	for _, shard := range []string{"shard_1", "shard_2"} {
		st, ok := stats[shard]
		require.True(t, ok, "missing pool stats for %s", shard)
		t.Logf("pool shard=%s max_conns=%d total_conns=%d acquired_conns=%d idle_conns=%d "+
			"acquire_count=%d empty_acquire_count=%d acquire_duration_ms=%.3f empty_acquire_wait_ms=%.3f",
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

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := latencyPercentile(latencies, 0.50)
	p95 := latencyPercentile(latencies, 0.95)
	p99 := latencyPercentile(latencies, 0.99)
	seconds := elapsed.Seconds()
	t.Logf("load metrics duration=%s workers=%d batch_size=%d batches=%d rows=%d "+
		"rows_per_sec=%.1f batches_per_sec=%.1f",
		duration, workers, loadBatchSize, totalBatches, totalRows,
		float64(totalRows)/seconds, float64(totalBatches)/seconds,
	)
	t.Logf("load latency_ms p50=%.3f p95=%.3f p99=%.3f max=%.3f",
		durationMs(p50), durationMs(p95), durationMs(p99), durationMs(latencies[len(latencies)-1]),
	)

	// Инвариант: клиент корректно закрывается после нагрузки.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, env.client.Shutdown(shutdownCtx))
	require.Equal(t, pgxs.StateClosed, env.client.State())
	require.Equal(t, 0, env.client.InFlight())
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

func loadWorkersFromEnv(t *testing.T) int {
	t.Helper()

	raw := os.Getenv(loadWorkersEnv)
	if raw == "" {
		return defaultLoadWorkers
	}
	n, err := strconv.Atoi(raw)
	require.NoErrorf(t, err, "invalid %s=%q", loadWorkersEnv, raw)
	require.Positivef(t, n, "%s must be positive", loadWorkersEnv)
	return n
}

func latencyPercentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func durationMs(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
