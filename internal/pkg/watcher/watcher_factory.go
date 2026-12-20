package watcher

import "errors"

type WatcherFromConfigOptions struct {
	Channel string
	Buffer  int
}

func NewWatcherFromConfig[T any](cfg Config, opts WatcherFromConfigOptions) (Notifier[T], error) {
	switch cfg.Mode {
	case ModeRedis:
		if opts.Channel == "" {
			return nil, errors.New("watcher: channel is required for redis/two-level mode")
		}

		return NewRedisWatcherFromConfig[T](cfg.Redis, RedisWatcherOptions{
			Channel: opts.Channel,
			Buffer:  opts.Buffer,
		})
	case ModePostgres:
		if opts.Channel == "" {
			return nil, errors.New("watcher: channel is required for postgres mode")
		}

		return NewPostgresWatcherFromConfig[T](cfg.Postgres, PostgresWatcherOptions{
			Channel: opts.Channel,
			Buffer:  opts.Buffer,
		})
	default:
		return NewMemoryWatcher[T](MemoryWatcherOptions{Buffer: opts.Buffer}), nil
	}
}
