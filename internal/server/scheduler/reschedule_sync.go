// 职责: 在主从部署中广播 scheduler.Reschedule，使 leader 与其他副本同步更新任务触发时间。
// 关联文件:
//
//	internal/server/scheduler/scheduler.go
//	internal/pkg/watcher/watcher_redis.go
//
// 注意事项:
//
//	广播是尽力而为的；各实例启动时仍从数据库设置重建任务，丢失的通知不会永久分叉。
package scheduler

import (
	"context"

	"github.com/looplj/axonhub/internal/log"
	"github.com/looplj/axonhub/internal/pkg/watcher"
	"github.com/looplj/axonhub/internal/pkg/xcache"
)

type schedulerRescheduleMessage struct {
	Origin string   `json:"origin"`
	Name   string   `json:"name"`
	Spec   TaskSpec `json:"spec"`
}

// ConfigureSync enables cross-instance reschedule broadcasts when a shared
// watcher transport (Redis pub/sub or PostgreSQL LISTEN/NOTIFY) is configured.
// Memory-only deployments skip the broadcast and rely on local polling.
func (s *Scheduler) ConfigureSync(cfg xcache.Config) {
	watcherCfg := cfg.WatcherConfig()
	if watcherCfg.Mode == watcher.ModeMemory {
		return
	}

	notifier, err := watcher.NewWatcherFromConfig[schedulerRescheduleMessage](watcherCfg,
		watcher.WatcherFromConfigOptions{
			Channel: "axonhub:scheduler:reschedule:v1",
			Buffer:  32,
		})
	if err != nil {
		log.Error(context.Background(), "scheduler: failed to initialize reschedule sync", log.Cause(err))
		return
	}

	origin := NewOwnerID()
	events, stop := notifier.Watch()
	s.mu.Lock()
	s.notifier = notifier
	s.instanceID = origin
	s.stopSync = stop
	s.mu.Unlock()

	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Error(context.Background(), "scheduler: reschedule sync loop panicked", log.Any("panic", r))
			}
		}()
		for event := range events {
			if event.Origin == origin {
				continue
			}
			ctx := context.Background()
			if err := s.rescheduleLocal(ctx, event.Name, event.Spec); err != nil {
				log.Warn(ctx, "scheduler: failed to apply remote reschedule",
					log.String("name", event.Name), log.String("origin", event.Origin), log.Cause(err))
			}
		}
	}()
}
