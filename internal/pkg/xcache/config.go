package xcache

import (
	"time"

	"github.com/looplj/axonhub/internal/pkg/watcher"
	"github.com/looplj/axonhub/internal/pkg/xredis"
)

// Mode represents the cache backend mode
//   - memory: pure in-memory
//   - redis: pure redis
//   - two-level: memory + redis chain
const (
	ModeMemory   = "memory"
	ModeRedis    = "redis"
	ModeTwoLevel = "two-level"
)

type Config struct {
	Mode   string        `conf:"mode" yaml:"mode" json:"mode"`
	Memory MemoryConfig  `conf:"memory" yaml:"memory" json:"memory"`
	Redis  xredis.Config `conf:"redis" yaml:"redis" json:"redis"`
	// Watcher selects the cross-instance invalidation transport. When empty it
	// follows Mode: redis/two-level use Redis pub/sub, memory uses the
	// in-process watcher. Set mode: postgres to use PostgreSQL LISTEN/NOTIFY
	// with a memory cache (typically alongside db.dialect: postgres).
	Watcher watcher.Config `conf:"watcher" yaml:"watcher" json:"watcher"`
}

type MemoryConfig struct {
	Expiration      time.Duration `conf:"expiration" yaml:"expiration" json:"expiration"`
	CleanupInterval time.Duration `conf:"cleanup_interval" yaml:"cleanup_interval" json:"cleanup_interval"`
}

// UsesRedis reports whether the configured cache mode depends on Redis.
func (c Config) UsesRedis() bool {
	switch c.Mode {
	case ModeRedis, ModeTwoLevel:
		return true
	case ModeMemory:
		return false
	case "":
		return redisConfigured(c.Redis)
	default:
		return false
	}
}

// WatcherConfig resolves the watcher configuration for this cache mode.
func (c Config) WatcherConfig() watcher.Config {
	wc := c.Watcher
	if wc.Mode == "" {
		switch c.Mode {
		case ModeRedis, ModeTwoLevel:
			wc.Mode = watcher.ModeRedis
		default:
			wc.Mode = watcher.ModeMemory
		}
	}
	if wc.Mode == watcher.ModeRedis && !redisConfigured(wc.Redis) {
		wc.Redis = c.Redis
	}
	return wc
}

func redisConfigured(cfg xredis.Config) bool {
	return cfg.Addr != "" || cfg.URL != "" || len(cfg.Addrs) > 0
}
