package pgxs

import (
	"errors"
	"fmt"
)

// Mapping — сопоставление бакета с именем шарда.
type Mapping interface {
	// GetShard возвращает имя шарда для бакета.
	GetShard(bucketID BucketID) (string, error)
}

// mapping — реализация Mapping на основе конфигурации.
type mapping struct {
	bucketToShard map[BucketID]string
	shardNames    []string
}

// newMapping строит Mapping по конфигурации и проверяет наличие шардов и маппинга.
func newMapping(cfg *Config) (*mapping, error) {
	if len(cfg.Shards) == 0 {
		return nil, errors.New("no shards")
	}
	if len(cfg.Mapping) == 0 {
		return nil, errors.New("mapping is empty")
	}

	m := &mapping{
		bucketToShard: make(map[BucketID]string, cfg.Buckets),
		shardNames:    make([]string, len(cfg.Shards)),
	}
	for i, sh := range cfg.Shards {
		m.shardNames[i] = sh.Name
	}

	for _, entry := range cfg.Mapping {
		m.bucketToShard[entry.Bucket] = entry.Shard
	}
	return m, nil
}

// GetShard возвращает имя шарда для бакета или ошибку, если бакет не найден.
func (m *mapping) GetShard(bucketID BucketID) (string, error) {
	shard, ok := m.bucketToShard[bucketID]
	if !ok {
		return "", fmt.Errorf("no shard for bucket %d", bucketID)
	}
	return shard, nil
}
