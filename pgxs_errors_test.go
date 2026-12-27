package pgxs_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestErrorKind_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kind pgxs.ErrorKind
		want string
	}{
		{pgxs.ErrorKindNone, "none"},
		{pgxs.ErrorKindRetryable, "retryable"},
		{pgxs.ErrorKindAmbiguous, "ambiguous"},
		{pgxs.ErrorKindPermanent, "permanent"},
		{pgxs.ErrorKindCanceled, "canceled"},
		{pgxs.ErrorKindTimeout, "timeout"},
		{pgxs.ErrorKindUnknown, "unknown"},
		{pgxs.ErrorKind(99), "unknown"},
	}
	for _, tt := range tests {
		require.Equal(t, tt.want, tt.kind.String())
	}
}

func TestClassifyError_Nil(t *testing.T) {
	t.Parallel()

	require.Equal(t, pgxs.ErrorKindNone, pgxs.ClassifyError(nil))
	require.False(t, pgxs.IsRetryable(nil))
	require.Empty(t, pgxs.SQLState(nil))
}

func TestClassifyError_PgError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code         string
		want         pgxs.ErrorKind
		wantRetry    bool
		wantSQLState string
	}{
		// Транзакционные конфликты и временная недоступность.
		{"40001", pgxs.ErrorKindRetryable, true, "40001"},
		{"40P01", pgxs.ErrorKindRetryable, true, "40P01"},
		{"55P03", pgxs.ErrorKindRetryable, true, "55P03"},
		{"57P01", pgxs.ErrorKindRetryable, true, "57P01"},
		{"57P02", pgxs.ErrorKindRetryable, true, "57P02"},
		{"57P03", pgxs.ErrorKindRetryable, true, "57P03"},
		{"53300", pgxs.ErrorKindRetryable, true, "53300"},

		// Исход неизвестен.
		{"40003", pgxs.ErrorKindAmbiguous, false, "40003"},
		{"08006", pgxs.ErrorKindAmbiguous, false, "08006"},

		// Таймаут/отмена.
		{"57014", pgxs.ErrorKindTimeout, false, "57014"},

		// Постоянные ошибки.
		{"22000", pgxs.ErrorKindPermanent, false, "22000"},
		{"22P02", pgxs.ErrorKindPermanent, false, "22P02"},
		{"23505", pgxs.ErrorKindPermanent, false, "23505"},
		{"25P02", pgxs.ErrorKindPermanent, false, "25P02"},
		{"28000", pgxs.ErrorKindPermanent, false, "28000"},
		{"28P01", pgxs.ErrorKindPermanent, false, "28P01"},
		{"3F000", pgxs.ErrorKindPermanent, false, "3F000"},
		{"42601", pgxs.ErrorKindPermanent, false, "42601"},
		{"58030", pgxs.ErrorKindPermanent, false, "58030"},
		{"P0001", pgxs.ErrorKindPermanent, false, "P0001"},
		{"XX000", pgxs.ErrorKindPermanent, false, "XX000"},

		// Неизвестные коды не считаются retryable.
		{"99999", pgxs.ErrorKindUnknown, false, "99999"},
		{"", pgxs.ErrorKindUnknown, false, ""},
	}

	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			err := &pgconn.PgError{Code: tt.code, Message: "test error"}
			require.Equal(t, tt.want, pgxs.ClassifyError(err))
			require.Equal(t, tt.wantRetry, pgxs.IsRetryable(err))
			require.Equal(t, tt.wantSQLState, pgxs.SQLState(err))
		})
	}
}

func TestClassifyError_Wrapped(t *testing.T) {
	t.Parallel()

	pgErr := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	err := fmt.Errorf("shard_1: %w", fmt.Errorf("batch: %w", pgErr))

	require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
	require.True(t, pgxs.IsRetryable(err))
	require.Equal(t, "40P01", pgxs.SQLState(err))
}

func TestClassifyError_ContextAndLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("context canceled", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("query: %w", context.Canceled)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("context deadline", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("query: %w", context.DeadlineExceeded)
		require.Equal(t, pgxs.ErrorKindTimeout, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("client closed", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("shard_1: %w", pgxs.ErrClientClosed)
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})
}

func TestClassifyError_Joined(t *testing.T) {
	t.Parallel()

	retryable1 := &pgconn.PgError{Code: "40001", Message: "serialization"}
	retryable2 := &pgconn.PgError{Code: "40P01", Message: "deadlock"}
	permanent := &pgconn.PgError{Code: "23505", Message: "duplicate"}
	ambiguous := &pgconn.PgError{Code: "40003", Message: "unknown completion"}
	timeout := &pgconn.PgError{Code: "57014", Message: "canceled"}
	unknown := errors.New("unknown error")

	tests := []struct {
		name string
		err  error
		want pgxs.ErrorKind
	}{
		{
			name: "all retryable",
			err:  errors.Join(retryable1, retryable2),
			want: pgxs.ErrorKindRetryable,
		},
		{
			name: "retryable and permanent",
			err:  errors.Join(retryable1, permanent),
			want: pgxs.ErrorKindPermanent,
		},
		{
			name: "retryable and canceled",
			err:  errors.Join(retryable1, context.Canceled),
			want: pgxs.ErrorKindCanceled,
		},
		{
			name: "retryable and ambiguous",
			err:  errors.Join(retryable1, ambiguous),
			want: pgxs.ErrorKindAmbiguous,
		},
		{
			name: "retryable and timeout",
			err:  errors.Join(retryable1, timeout),
			want: pgxs.ErrorKindTimeout,
		},
		{
			name: "retryable and unknown",
			err:  errors.Join(retryable1, unknown),
			want: pgxs.ErrorKindUnknown,
		},
		{
			name: "wrapped join",
			err:  fmt.Errorf("multi-shard: %w", errors.Join(retryable1, permanent)),
			want: pgxs.ErrorKindPermanent,
		},
		{
			name: "nested join with all retryable",
			err: errors.Join(
				fmt.Errorf("shard_1: %w", retryable1),
				errors.Join(fmt.Errorf("shard_2: %w", retryable2)),
			),
			want: pgxs.ErrorKindRetryable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, pgxs.ClassifyError(tt.err))
			require.Equal(t, tt.want == pgxs.ErrorKindRetryable, pgxs.IsRetryable(tt.err))
		})
	}
}

func TestSQLState_JoinedAndCustom(t *testing.T) {
	t.Parallel()

	t.Run("joined", func(t *testing.T) {
		t.Parallel()
		err := errors.Join(
			errors.New("not pg error"),
			&pgconn.PgError{Code: "23505"},
		)
		require.Equal(t, "23505", pgxs.SQLState(err))
	})

	t.Run("no pg error", func(t *testing.T) {
		t.Parallel()
		require.Empty(t, pgxs.SQLState(errors.New("plain error")))
	})

	t.Run("custom SQLState error", func(t *testing.T) {
		t.Parallel()
		err := fakeSQLStateError{code: "40001"}
		require.Equal(t, "40001", pgxs.SQLState(err))
		require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
	})
}

func TestClassifyError_SafeToRetry(t *testing.T) {
	t.Parallel()

	t.Run("safe marker true", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeError{safe: true}
		require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
		require.True(t, pgxs.IsRetryable(err))
	})

	t.Run("safe marker false", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeError{safe: false}
		require.Equal(t, pgxs.ErrorKindUnknown, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("wrapped safe marker true overrides unknown child", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  true,
			inner: errors.New("system error"),
		}
		require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
		require.True(t, pgxs.IsRetryable(err))
	})

	t.Run("safe marker true does not hide canceled context", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  true,
			inner: context.Canceled,
		}
		require.Equal(t, pgxs.ErrorKindCanceled, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("safe marker false does not hide retryable pg error", func(t *testing.T) {
		t.Parallel()
		err := fakeSafeWrapperError{
			safe:  false,
			inner: &pgconn.PgError{Code: "40001"},
		}
		require.Equal(t, pgxs.ErrorKindRetryable, pgxs.ClassifyError(err))
		require.True(t, pgxs.IsRetryable(err))
	})
}

func TestClassifyError_TimeoutAndConfigErrors(t *testing.T) {
	t.Parallel()

	t.Run("net timeout", func(t *testing.T) {
		t.Parallel()
		err := fmt.Errorf("write: %w", fakeTimeoutError{})
		require.Equal(t, pgxs.ErrorKindTimeout, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})

	t.Run("parse config error", func(t *testing.T) {
		t.Parallel()
		_, err := pgconn.ParseConfig("postgres://user@localhost:5432/db?sslmode=invalid")
		require.Error(t, err)
		require.ErrorAs(t, err, new(*pgconn.ParseConfigError))
		require.Equal(t, pgxs.ErrorKindPermanent, pgxs.ClassifyError(err))
		require.False(t, pgxs.IsRetryable(err))
	})
}

type fakeSQLStateError struct {
	code string
}

func (e fakeSQLStateError) Error() string    { return "fake sql state error" }
func (e fakeSQLStateError) SQLState() string { return e.code }

type fakeSafeError struct {
	safe bool
}

func (e fakeSafeError) Error() string     { return "fake safe error" }
func (e fakeSafeError) SafeToRetry() bool { return e.safe }

type fakeSafeWrapperError struct {
	inner error
	safe  bool
}

func (e fakeSafeWrapperError) Error() string     { return "fake safe wrapper" }
func (e fakeSafeWrapperError) Unwrap() error     { return e.inner }
func (e fakeSafeWrapperError) SafeToRetry() bool { return e.safe }

type fakeTimeoutError struct{}

func (fakeTimeoutError) Error() string   { return "fake timeout" }
func (fakeTimeoutError) Timeout() bool   { return true }
func (fakeTimeoutError) Temporary() bool { return true }
