// 职责: 校验缓存模式到 watcher 配置的解析与 Redis 依赖判定。
// 关联文件:
//
//	internal/pkg/xcache/config.go
//	internal/pkg/watcher/config.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md

package xcache

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/pkg/watcher"
	"github.com/looplj/axonhub/internal/pkg/xredis"
)

func TestWatcherConfig(t *testing.T) {
	redisCfg := xredis.Config{Addr: "127.0.0.1:6379"}

	t.Run("memory defaults to in-process watcher", func(t *testing.T) {
		cfg := Config{Mode: ModeMemory, Redis: redisCfg}
		wc := cfg.WatcherConfig()
		require.Equal(t, watcher.ModeMemory, wc.Mode)
		require.False(t, cfg.UsesRedis())
	})

	t.Run("redis and two-level inherit cache redis config", func(t *testing.T) {
		for _, mode := range []string{ModeRedis, ModeTwoLevel} {
			cfg := Config{Mode: mode, Redis: redisCfg}
			wc := cfg.WatcherConfig()
			require.Equal(t, watcher.ModeRedis, wc.Mode)
			require.Equal(t, redisCfg, wc.Redis)
			require.True(t, cfg.UsesRedis())
		}
	})

	t.Run("memory with postgres watcher keeps cache node-local", func(t *testing.T) {
		cfg := Config{
			Mode:    ModeMemory,
			Redis:   redisCfg,
			Watcher: watcher.Config{Mode: watcher.ModePostgres, Postgres: watcher.PostgresConfig{DSN: "postgres://u:p@127.0.0.1:5432/axonhub"}},
		}
		wc := cfg.WatcherConfig()
		require.Equal(t, watcher.ModePostgres, wc.Mode)
		require.Equal(t, "postgres://u:p@127.0.0.1:5432/axonhub", wc.Postgres.DSN)
		require.False(t, cfg.UsesRedis())
	})
}
