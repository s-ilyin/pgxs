package pgxs_test

import (
	"testing"

	"github.com/s-ilyin/pgxs"
	"github.com/s-ilyin/pgxs/mocks"
	"github.com/stretchr/testify/require"
)

// --- Тесты GetPool ---

func TestWrapPool_GetPool(t *testing.T) {
	t.Parallel()

	t.Run("returns pool for existing shard", func(t *testing.T) {
		t.Parallel()
		mockPool := mocks.NewPoolMock(t)
		wp := pgxs.NewWrapPoolForTest(map[string]pgxs.Pool{
			"shard_1": mockPool,
		})

		pool, err := wp.GetPool("shard_1", pgxs.RoleMaster)
		require.NoError(t, err)
		require.Same(t, mockPool, pool)
	})

	t.Run("returns error for missing shard", func(t *testing.T) {
		t.Parallel()
		wp := pgxs.NewWrapPoolForTest(map[string]pgxs.Pool{})

		pool, err := wp.GetPool("unknown", pgxs.RoleMaster)
		require.Error(t, err)
		require.Nil(t, pool)
		require.Contains(t, err.Error(), `shard "unknown" not found`)
	})
}

// --- Тесты Close ---

func TestWrapPool_Close(t *testing.T) {
	t.Parallel()

	t.Run("closes all pools", func(t *testing.T) {
		t.Parallel()
		pool1 := mocks.NewPoolMock(t)
		pool2 := mocks.NewPoolMock(t)

		pool1.EXPECT().Close().Once()
		pool2.EXPECT().Close().Once()

		wp := pgxs.NewWrapPoolForTest(map[string]pgxs.Pool{
			"shard_1": pool1,
			"shard_2": pool2,
		})

		wp.Close()
		require.Nil(t, pgxs.WrapPoolPoolsForTest(wp)) // карта очищена
	})

	t.Run("close empty wrapPool is safe", func(t *testing.T) {
		t.Parallel()
		wp := pgxs.NewWrapPoolForTest(map[string]pgxs.Pool{})
		wp.Close()
		require.Nil(t, pgxs.WrapPoolPoolsForTest(wp))
	})
}
