//go:build pgxs_integration

package pgxs_test

import (
	"context"
	"testing"
	"time"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestClient_Shutdown(t *testing.T) {
	t.Run("drains in-flight operation and rejects new ones", func(t *testing.T) {
		env := newTestEnv(t)

		opDone := make(chan error, 1)
		go func() {
			_, err := env.client.ExecBucket(context.Background(), 0, `SELECT pg_sleep(0.5)`)
			opDone <- err
		}()
		require.Eventually(t, func() bool {
			return env.client.InFlight() == 1
		}, 2*time.Second, 5*time.Millisecond)

		shutdownDone := make(chan error, 1)
		go func() {
			shutdownDone <- env.client.Shutdown(context.Background())
		}()
		require.Eventually(t, func() bool {
			return env.client.State() == pgxs.StateDraining
		}, 2*time.Second, 5*time.Millisecond)

		// Новые операции во время draining отклоняются без отправки в БД.
		_, err := env.client.ExecBucket(t.Context(), 0, `SELECT 1`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		_, err = env.client.ResolveID(0)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		require.ErrorIs(t, env.client.Ping(t.Context()), pgxs.ErrClientClosed)

		// Уже начатая операция завершается успешно, Shutdown ждёт её.
		require.NoError(t, <-opDone)
		require.NoError(t, <-shutdownDone)
		require.Equal(t, pgxs.StateClosed, env.client.State())
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("timeout while draining", func(t *testing.T) {
		env := newTestEnv(t)

		opDone := make(chan error, 1)
		go func() {
			_, err := env.client.ExecBucket(context.Background(), 0, `SELECT pg_sleep(1.0)`)
			opDone <- err
		}()
		require.Eventually(t, func() bool {
			return env.client.InFlight() == 1
		}, 2*time.Second, 5*time.Millisecond)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err := env.client.Shutdown(ctx)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, pgxs.StateDraining, env.client.State())

		// Закрытие пулов продолжается в фоне и завершается после in-flight операции.
		require.NoError(t, <-opDone)
		require.Eventually(t, func() bool {
			return env.client.State() == pgxs.StateClosed
		}, 3*time.Second, 10*time.Millisecond)
		require.Equal(t, 0, env.client.InFlight())
	})

	t.Run("canceled context starts close", func(t *testing.T) {
		env := newTestEnv(t)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := env.client.Shutdown(ctx)
		require.ErrorIs(t, err, context.Canceled)
		require.Eventually(t, func() bool {
			return env.client.State() == pgxs.StateClosed
		}, 2*time.Second, 5*time.Millisecond)

		_, err = env.client.ExecBucket(t.Context(), 0, `SELECT 1`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
	})

	t.Run("idempotent and concurrent", func(t *testing.T) {
		env := newTestEnv(t)

		const goroutines = 5
		errs := make(chan error, goroutines)
		for range goroutines {
			go func() {
				errs <- env.client.Shutdown(context.Background())
			}()
		}
		for range goroutines {
			require.NoError(t, <-errs)
		}

		require.Equal(t, pgxs.StateClosed, env.client.State())
		require.NoError(t, env.client.Shutdown(context.Background()))
		require.Empty(t, env.client.Stats())
	})

	t.Run("rejects operations after shutdown", func(t *testing.T) {
		env := newTestEnv(t)
		require.Equal(t, pgxs.StateOpen, env.client.State())
		require.Equal(t, 0, env.client.InFlight())

		require.NoError(t, env.client.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, env.client.State())

		ctx := t.Context()

		_, err := env.client.ExecBucket(ctx, 0, `SELECT 1`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))

		rows, err := env.client.QueryBucket(ctx, 0, selectAllUsersSQL)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		require.Nil(t, rows)
		if rows != nil {
			rows.Close()
		}

		var id string
		err = env.client.QueryRowBucket(ctx, 0, selectUserSQL, "missing").Scan(&id)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		_, err = env.client.ResolveKey(testKey("after-shutdown"))
		require.ErrorIs(t, err, pgxs.ErrClientClosed)

		_, err = pgxs.Exec(ctx, env.client, []testUser{{ID: testKey("after-shutdown")}},
			testUserPrehash, insertUserQuery)
		require.Error(t, err)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))

		require.ErrorIs(t, env.client.Ping(ctx), pgxs.ErrClientClosed)
		require.Empty(t, env.client.Stats())
		require.NoError(t, env.client.Shutdown(ctx))
	})

	t.Run("shutdown via role view closes base", func(t *testing.T) {
		env := newTestEnv(t)

		view, err := env.client.WithRole(pgxs.RoleAsync)
		require.NoError(t, err)

		require.NoError(t, view.Shutdown(t.Context()))
		require.Equal(t, pgxs.StateClosed, env.client.State())
		require.Equal(t, pgxs.StateClosed, view.State())

		_, err = env.client.ExecBucket(t.Context(), 0, `SELECT 1`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
		_, err = view.ExecBucket(t.Context(), 0, `SELECT 1`)
		require.ErrorIs(t, err, pgxs.ErrClientClosed)
	})
}
