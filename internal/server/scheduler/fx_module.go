package scheduler

import (
	"context"

	"github.com/zhenzou/executors"
	"go.uber.org/fx"

	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/pkg/xcache"
)

var Module = fx.Module("scheduler",
	fx.Provide(func(exec executors.ScheduledExecutor, client *ent.Client, cacheConfig xcache.Config) *Scheduler {
		s := New(exec)
		s.SetLeader(NewDBLeader(client, "axonhub-scheduler", NewOwnerID(), 0))
		s.ConfigureSync(cacheConfig)
		return s
	}),
	fx.Invoke(func(lc fx.Lifecycle, s *Scheduler) {
		lc.Append(fx.Hook{
			OnStart: func(ctx context.Context) error {
				s.StartLeader(ctx)
				return nil
			},
			OnStop: func(ctx context.Context) error {
				s.Shutdown(ctx)
				s.StopLeader(ctx)
				return nil
			},
		})
	}),
)
