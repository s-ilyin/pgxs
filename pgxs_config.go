package pgxs

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
)

// Shard описывает логический шард и DSN его ролей.
// MasterDSN — мастер (primary), обязателен. SyncDSN и AsyncDSN — опциональные
// адреса синхронной и асинхронной реплик. Если DSN роли не задан, роль
// считается недоступной для этого шарда (без автоматического fallback на мастер).
type Shard struct {
	Name      string
	MasterDSN string
	SyncDSN   string
	AsyncDSN  string
}

// dsnResolve возвращает DSN роли или пустую строку, если роль не настроена.
func (s Shard) dsnResolve(role ClusterRole) string {
	switch role {
	case RoleMaster:
		return s.MasterDSN
	case RoleSync:
		return s.SyncDSN
	case RoleAsync:
		return s.AsyncDSN
	default:
		return ""
	}
}

// BucketMapping — привязка бакета к имени шарда.
type BucketMapping struct {
	Bucket BucketID // номер бакета
	Shard  string   // имя шарда
}

// Config — конфигурация шардированного клиента pgxs.
type Config struct {
	Buckets      MaxBucketID     // общее количество бакетов
	SchemaPrefix string          // префикс имени схемы бакета
	Shards       []Shard         // шарды и DSN их ролей
	Mapping      []BucketMapping // явное сопоставление бакетов шардам
}

// clone возвращает глубокую копию конфигурации (включая срезы), чтобы клиент
// не зависел от последующих изменений исходной структуры.
func (c Config) clone() Config {
	cp := c
	cp.Shards = append([]Shard(nil), c.Shards...)
	cp.Mapping = append([]BucketMapping(nil), c.Mapping...)
	return cp
}

// LoadConfig читает JSON-конфигурацию из r и валидирует её.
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

// LoadConfigFile открывает файл, читает и валидирует JSON-конфигурацию.
//
//nolint:gosec // путь к файлу конфигурации задаёт вызывающий код.
func LoadConfigFile(filename string) (Config, error) {
	f, err := os.Open(filename)
	if err != nil {
		return Config{}, fmt.Errorf("open config: %w", err)
	}
	defer func() { _ = f.Close() }()
	return LoadConfig(f)
}

// Validate проверяет конфигурацию. Метод не изменяет конфиг, поэтому
// используется value receiver.
func (c Config) Validate() error {
	if c.Buckets <= 0 {
		return fmt.Errorf("buckets must be positive, got %d", c.Buckets)
	}
	if strings.TrimSpace(c.SchemaPrefix) == "" {
		return errors.New("schema_prefix cannot be empty")
	}
	if len(c.Shards) == 0 {
		return errors.New("at least one shard required")
	}
	if len(c.Mapping) == 0 {
		return errors.New("mapping must be explicitly defined for all buckets")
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
		if len(strings.TrimSpace(sh.MasterDSN)) == 0 {
			return fmt.Errorf("shard %q DSN empty", sh.Name)
		}
		for _, r := range []struct {
			role ClusterRole
			dsn  string
		}{
			{role: RoleSync, dsn: sh.SyncDSN},
			{role: RoleAsync, dsn: sh.AsyncDSN},
		} {
			if r.dsn != "" && strings.TrimSpace(r.dsn) == "" {
				return fmt.Errorf("shard %q %s DSN empty", sh.Name, r.role)
			}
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
