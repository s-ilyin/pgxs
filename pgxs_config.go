package pgxs

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

type Shard struct {
	Name string
	DSN  string
}

type BucketMapping struct {
	Bucket BucketID
	Shard  string
}

type Config struct {
	Buckets      MaxBucketID
	SchemaPrefix string
	Shards       []Shard
	Mapping      []BucketMapping
}

// clone возвращает глубокую копию конфигурации (включая срезы), чтобы клиент
// не зависел от последующих изменений исходной структуры.
func (c Config) clone() Config {
	cp := c
	cp.Shards = append([]Shard(nil), c.Shards...)
	cp.Mapping = append([]BucketMapping(nil), c.Mapping...)
	return cp
}

func LoadConfig(r io.Reader) (Config, error) {
	var cfg Config
	if err := json.NewDecoder(r).Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func LoadConfigFile(filename string) (Config, error) {
	f, err := os.Open(filename)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()
	return LoadConfig(f)
}

// Validate проверяет конфигурацию. Метод не изменяет конфиг, поэтому
// используется value receiver.
func (c Config) Validate() error {
	if c.Buckets <= 0 {
		return fmt.Errorf("buckets must be positive, got %d", c.Buckets)
	}
	if strings.TrimSpace(c.SchemaPrefix) == "" {
		return fmt.Errorf("schema_prefix cannot be empty")
	}
	if len(c.Shards) == 0 {
		return fmt.Errorf("at least one shard required")
	}
	if len(c.Mapping) == 0 {
		return fmt.Errorf("mapping must be explicitly defined for all buckets")
	}

	shardNames := make(map[string]bool)
	for i, sh := range c.Shards {
		if len(strings.TrimSpace(sh.Name)) == 0 {
			return fmt.Errorf("shard[%d] name empty", i)
		}
		if shardNames[sh.Name] {
			return fmt.Errorf("duplicate shard name %q", sh.Name)
		}
		shardNames[sh.Name] = true
		if len(strings.TrimSpace(sh.DSN)) == 0 {
			return fmt.Errorf("shard %q DSN empty", sh.Name)
		}
	}

	usedBuckets := make(map[BucketID]bool)
	for _, entry := range c.Mapping {
		if c.Buckets.LessOrEqual(entry.Bucket) {
			return fmt.Errorf("bucket %d out of range [0, %d)", entry.Bucket, c.Buckets)
		}
		if !shardNames[entry.Shard] {
			return fmt.Errorf("shard %q not found in shards list", entry.Shard)
		}
		if usedBuckets[entry.Bucket] {
			return fmt.Errorf("duplicate mapping for bucket %d", entry.Bucket)
		}
		usedBuckets[entry.Bucket] = true
	}
	// Проверяем, что все бакеты покрыты
	for b := range c.Buckets {
		if !usedBuckets[BucketID(b)] {
			return fmt.Errorf("bucket %d has no mapping", b)
		}
	}
	return nil
}
