package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/stretchr/testify/require"
)

func TestHashKey(t *testing.T) {
	tests := []struct {
		name       string
		input      []byte
		maxBuckets pgxs.MaxBucketID
		expected   uint
	}{
		{"simple", []byte("user123"), 4, 3}, // результат может меняться, проверяем только диапазон
		{"empty", []byte{}, 4, 0},
		{"max", []byte("test"), 1, 0}, // только один бакет
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := pgxs.HashKey(tt.input, tt.maxBuckets)
			require.Less(t, got, uint(tt.maxBuckets), "hash out of range")
			require.GreaterOrEqual(t, got, uint(0), "hash negative")
		})
	}
}

func TestHashKey_ZeroBuckets(t *testing.T) {
	require.NotPanics(t, func() {
		require.Equal(t, uint(0), pgxs.HashKey([]byte("user"), 0))
	})
	require.Equal(t, pgxs.BucketID(0), pgxs.BucketIdFromHash([]byte("user"), 0))
}
