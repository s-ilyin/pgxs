package pgxs

import (
	"github.com/cespare/xxhash/v2"
)

type Prehasher interface {
	Prehash() []byte
}

func BucketIdFromHash(preKeyHash []byte, maxBuckets MaxBucketID) BucketID {
	return BucketID(HashKey(preKeyHash, maxBuckets))
}

// HashKey вычисляет номер бакета для строкового ключа.
// Если maxBuckets == 0, возвращает 0.
func HashKey(preKeyHash []byte, maxBuckets MaxBucketID) uint {
	if maxBuckets == 0 {
		return 0
	}
	h := xxhash.Sum64(preKeyHash)
	return uint(h % uint64(maxBuckets))
}

func (c *Client) BucketIdFromHash(prehash []byte) BucketID {
	return BucketIdFromHash(prehash, c.config.Buckets)
}
