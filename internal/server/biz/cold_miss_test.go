package biz

import (
	"context"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/authz"
	"github.com/looplj/axonhub/internal/ent"
	"github.com/looplj/axonhub/internal/ent/datastorage"
	"github.com/looplj/axonhub/internal/ent/enttest"
	"github.com/looplj/axonhub/internal/ent/intercept"
	"github.com/looplj/axonhub/internal/ent/project"
	"github.com/looplj/axonhub/internal/objects"
	"github.com/looplj/axonhub/internal/pkg/xcache"
)

func blockQueries(t *testing.T, release <-chan struct{}, register func(ent.Interceptor)) {
	t.Helper()
	register(intercept.Func(func(ctx context.Context, _ intercept.Query) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
}

func TestProjectService_ColdMissDoesNotBlockOnDatabase(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:project-cold-miss?mode=memory&cache=shared&_fk=0")
	defer client.Close()
	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	row, err := client.Project.Create().SetName("cold-miss-project").SetStatus(project.StatusActive).Save(ctx)
	require.NoError(t, err)

	svc := NewProjectService(ProjectServiceParams{Ent: client, CacheConfig: xcache.Config{Mode: xcache.ModeMemory}})
	svc.warmed.Store(true)
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	blockQueries(t, release, func(f ent.Interceptor) { client.Project.Intercept(f) })

	start := time.Now()
	_, err = svc.GetProjectByID(ctx, row.ID)
	require.ErrorIs(t, err, ErrProjectNotFound)
	require.Less(t, time.Since(start), 250*time.Millisecond, "cold project miss must not wait for the database")

	close(release)
	released = true
	var fetched *ent.Project
	require.Eventually(t, func() bool {
		var getErr error
		fetched, getErr = svc.GetProjectByID(ctx, row.ID)
		return getErr == nil
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, row.ID, fetched.ID)
}

func TestDataStorageService_ColdMissDoesNotBlockOnDatabase(t *testing.T) {
	client, service, ctx := setupDataStorageTest(t)
	defer client.Close()
	row := createTestDataStorage(t, client, ctx, "cold-miss-storage", false, datastorage.TypeDatabase)
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	blockQueries(t, release, func(f ent.Interceptor) { client.DataStorage.Intercept(f) })

	start := time.Now()
	_, err := service.GetDataStorageByID(ctx, row.ID)
	require.Error(t, err)
	require.Less(t, time.Since(start), 250*time.Millisecond, "cold data storage miss must not wait for the database")

	close(release)
	released = true
	var fetched *ent.DataStorage
	require.Eventually(t, func() bool {
		var getErr error
		fetched, getErr = service.GetDataStorageByID(ctx, row.ID)
		return getErr == nil
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, row.ID, fetched.ID)
}

func TestQuotaService_ColdMissFailsOpenWithoutBlockingOnDatabase(t *testing.T) {
	client := enttest.NewEntClient(t, "sqlite3", "file:quota-cold-miss?mode=memory&cache=shared&_fk=0")
	defer client.Close()
	ctx := authz.WithTestBypass(ent.NewContext(context.Background(), client))
	system := NewSystemService(SystemServiceParams{Ent: client})
	svc := NewQuotaService(client, system)
	quota := &objects.APIKeyQuota{
		Requests: lo.ToPtr(int64(1)),
		Period: objects.APIKeyQuotaPeriod{
			Type: objects.APIKeyQuotaPeriodTypeAllTime,
		},
	}
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	blockQueries(t, release, func(f ent.Interceptor) { client.Request.Intercept(f) })
	blockQueries(t, release, func(f ent.Interceptor) { client.UsageLog.Intercept(f) })

	start := time.Now()
	res, err := svc.CheckAPIKeyQuota(ctx, 1, quota)
	require.NoError(t, err)
	require.True(t, res.Allowed, "a cold quota miss fails open while warming")
	require.Less(t, time.Since(start), 250*time.Millisecond, "cold quota miss must not wait for the database")

	close(release)
	released = true
	require.Eventually(t, func() bool {
		again, checkErr := svc.CheckAPIKeyQuota(ctx, 1, quota)
		return checkErr == nil && again.Allowed
	}, 2*time.Second, 10*time.Millisecond)
}
