package biz

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/pkg/xcache"
)

func TestSystemService_WarmedRequestPathServesStaleWithoutDatabase(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:system_swr?mode=memory&_fk=1")

	service := NewSystemService(SystemServiceParams{
		Ent: client,
		CacheConfig: xcache.Config{
			Mode: xcache.ModeMemory,
			Memory: xcache.MemoryConfig{
				Expiration:      30 * time.Millisecond,
				CleanupInterval: 10 * time.Millisecond,
			},
		},
	})

	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	require.NoError(t, client.System.Create().SetKey(SystemKeyInjectUsageCost).SetValue("true").Exec(ctx))

	service.Start()

	value, err := service.getSystemValue(ctx, SystemKeyInjectUsageCost)
	require.NoError(t, err)
	require.Equal(t, "true", value)

	service.Stop()
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, client.Close())

	start := time.Now()
	value, err = service.getSystemValue(ctx, SystemKeyInjectUsageCost)
	require.NoError(t, err)
	require.Equal(t, "true", value)
	require.Less(t, time.Since(start), 50*time.Millisecond, "expired setting must be served from local stale copy")

	_, err = service.getSystemValue(ctx, "missing_swr_key")
	require.True(t, ent.IsNotFound(err))
}
