package live

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/looplj/axonhub/internal/pkg/watcher"
)

type testItem struct {
	Key       string
	Value     string
	UpdatedAt time.Time
	Deleted   bool
}

func TestIndexedCache_GetWithAutoLoad(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_autoload",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			atomic.AddInt32(&loadCount, 1)

			if key == "notfound" {
				return nil, ErrKeyNotFound
			}

			return &testItem{Key: key, Value: "loaded-" + key}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// A cold Get returns immediately and warms the entry in the background.
	v, err := cache.Get(context.Background(), "key1")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	assert.Zero(t, v)
	require.Eventually(t, func() bool {
		v, err := cache.Get(context.Background(), "key1")
		return err == nil && v != nil && v.Value == "loaded-key1"
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount))

	// Second get should hit cache
	v, err = cache.Get(context.Background(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, "loaded-key1", v.Value)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount)) // no additional load

	// Not found case - cold Get returns not found while caching negative result
	_, err = cache.Get(context.Background(), "notfound")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&loadCount) == 2
	}, time.Second, 10*time.Millisecond)

	// Second not found should hit negative cache, no additional load
	_, err = cache.Get(context.Background(), "notfound")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	assert.Equal(t, int32(2), atomic.LoadInt32(&loadCount)) // no additional load due to negative caching
}

func TestIndexedCache_GetCached(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_getcached",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// GetCached should not trigger load
	_, ok := cache.GetCached("key1")
	assert.False(t, ok)

	// A cold Get warms the entry asynchronously; GetCached observes it once loaded.
	_, _ = cache.Get(context.Background(), "key1")
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "loaded"
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_Invalidate(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_invalidate",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			count := atomic.AddInt32(&loadCount, 1)
			return &testItem{Key: key, Value: "v" + string('0'+count)}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Initial load
	_, err := cache.Get(context.Background(), "key1")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v1"
	}, time.Second, 10*time.Millisecond)

	// Invalidate
	cache.Invalidate("key1")

	// Should not be in cache
	_, ok := cache.GetCached("key1")
	assert.False(t, ok)

	// Next Get returns a local miss and triggers reload; the fresh value appears
	// after the background load completes.
	_, err = cache.Get(context.Background(), "key1")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v2"
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(2), atomic.LoadInt32(&loadCount))
}

func TestIndexedCache_Reload(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_reload",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			count := atomic.AddInt32(&loadCount, 1)
			return &testItem{Key: key, Value: "v" + string('0'+count)}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Initial load
	_, err := cache.Get(context.Background(), "key1")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v1"
	}, time.Second, 10*time.Millisecond)

	// Reload forces fresh load
	v, err := cache.Reload(context.Background(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, "v2", v.Value)
	assert.Equal(t, int32(2), atomic.LoadInt32(&loadCount))
}

func TestIndexedCache_Set(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_set",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Manual set
	cache.Set("key1", &testItem{Key: "key1", Value: "manual"})

	v, ok := cache.GetCached("key1")
	assert.True(t, ok)
	assert.Equal(t, "manual", v.Value)
}

func TestIndexedCache_SetSupersedesInFlightLoad(t *testing.T) {
	for _, tc := range []struct {
		name      string
		loadValue *testItem
		loadErr   error
	}{
		{name: "stale value", loadValue: &testItem{Key: "key1", Value: "stale"}},
		{name: "stale negative cache", loadErr: ErrKeyNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			cache := NewIndexedCache(IndexedOptions[string, *testItem]{
				Name:            "test_set_inflight_" + tc.name,
				KeyFunc:         func(v *testItem) string { return v.Key },
				RefreshInterval: time.Hour,
				LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
					close(started)
					<-release
					return tc.loadValue, tc.loadErr
				},
				LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
					return nil, time.Now(), nil
				},
			})
			defer cache.Stop()

			loadDone := make(chan error, 1)
			go func() {
				_, err := cache.loadOne(context.Background(), "key1")
				loadDone <- err
			}()
			<-started

			// A committed mutation writes the fresh row while the old load is
			// still in flight; the stale load must not publish its result.
			cache.Set("key1", &testItem{Key: "key1", Value: "fresh"})
			close(release)
			if tc.loadErr != nil {
				require.ErrorIs(t, <-loadDone, tc.loadErr)
			} else {
				require.NoError(t, <-loadDone)
			}

			v, ok := cache.GetCached("key1")
			require.True(t, ok)
			require.Equal(t, "fresh", v.Value)
		})
	}
}

func TestIndexedCache_SingleFlight(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_singleflight",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			atomic.AddInt32(&loadCount, 1)
			time.Sleep(100 * time.Millisecond) // Simulate slow load

			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Concurrent loads for same key
	done := make(chan bool)

	for range 5 {
		go func() {
			cache.Get(context.Background(), "key1")

			done <- true
		}()
	}

	for range 5 {
		<-done
	}

	// Should only load once due to singleflight
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&loadCount) == 1
	}, time.Second, 10*time.Millisecond)
	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount))
}

func TestIndexedCache_Load(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_load",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return []*testItem{
				{Key: "key1", Value: "v1"},
				{Key: "key2", Value: "v2"},
			}, time.Now(), nil
		},
	})
	defer cache.Stop()

	err := cache.Load(context.Background())
	require.NoError(t, err)

	assert.Equal(t, 2, cache.Len())

	v, ok := cache.GetCached("key1")
	assert.True(t, ok)
	assert.Equal(t, "v1", v.Value)
}

func TestIndexedCache_IncrementalRefresh(t *testing.T) {
	var loadCount int32

	baseTime := time.Now()

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_incremental",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: 50 * time.Millisecond,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			count := atomic.AddInt32(&loadCount, 1)
			if count == 1 {
				return []*testItem{
					{Key: "key1", Value: "v1"},
				}, baseTime, nil
			}
			// Incremental update
			return []*testItem{
				{Key: "key1", Value: "v1-updated"},
				{Key: "key2", Value: "v2"},
			}, baseTime.Add(time.Second), nil
		},
	})
	defer cache.Stop()

	// Initial load
	err := cache.Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, cache.Len())

	// Wait for periodic refresh
	time.Sleep(150 * time.Millisecond)

	// Should have incremental updates
	v, ok := cache.GetCached("key1")
	assert.True(t, ok)
	assert.Equal(t, "v1-updated", v.Value)

	_, ok = cache.GetCached("key2")
	assert.True(t, ok)
}

func TestIndexedCache_SoftDelete(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_softdelete",
		KeyFunc:         func(v *testItem) string { return v.Key },
		DeletedFunc:     func(v *testItem) bool { return v.Deleted },
		RefreshInterval: 50 * time.Millisecond,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			count := atomic.AddInt32(&loadCount, 1)
			if count == 1 {
				return []*testItem{
					{Key: "key1", Value: "v1"},
					{Key: "key2", Value: "v2"},
				}, time.Now(), nil
			}
			// Mark key1 as deleted
			return []*testItem{
				{Key: "key1", Deleted: true},
			}, time.Now(), nil
		},
	})
	defer cache.Stop()

	err := cache.Load(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 2, cache.Len())

	// Wait for incremental refresh with deletion
	time.Sleep(150 * time.Millisecond)

	assert.Equal(t, 1, cache.Len())
	_, ok := cache.GetCached("key1")
	assert.False(t, ok)
	_, ok = cache.GetCached("key2")
	assert.True(t, ok)
}

func TestIndexedCache_DeletedFuncOnLoadOne(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_deleted_loadone",
		KeyFunc:         func(v *testItem) string { return v.Key },
		DeletedFunc:     func(v *testItem) bool { return v.Deleted },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "v", Deleted: true}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// LoadOne returns a deleted item, should not be cached after the background load.
	_, err := cache.Get(context.Background(), "key1")
	assert.Error(t, err)
	require.Eventually(t, func() bool {
		_, ok := cache.GetCached("key1")
		return !ok
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, 0, cache.Len())
}

func TestIndexedCache_GetAll(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_getall",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	cache.Set("key1", &testItem{Key: "key1", Value: "v1"})
	cache.Set("key2", &testItem{Key: "key2", Value: "v2"})

	all := cache.GetAll()
	assert.Len(t, all, 2)
	assert.Equal(t, "v1", all["key1"].Value)
	assert.Equal(t, "v2", all["key2"].Value)
}

func TestIndexedCache_TTL(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_ttl",
		TTL:             100 * time.Millisecond,
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Set and verify
	cache.Set("key1", &testItem{Key: "key1", Value: "v1"})
	v, ok := cache.GetCached("key1")
	assert.True(t, ok)
	assert.Equal(t, "v1", v.Value)

	// Wait for expiration
	time.Sleep(150 * time.Millisecond)

	// GetCached reports expired items as unavailable without deleting them.
	_, ok = cache.GetCached("key1")
	assert.False(t, ok)

	// Get serves the stale value immediately and refreshes in the background.
	v, err := cache.Get(context.Background(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, "v1", v.Value)
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "loaded"
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_TTLWithLoadOne(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_ttl_loadone",
		TTL:             100 * time.Millisecond,
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			atomic.AddInt32(&loadCount, 1)
			return &testItem{Key: key, Value: "loaded-" + key}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// First Get returns a local miss and triggers background load
	_, err := cache.Get(context.Background(), "key1")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "loaded-key1"
	}, time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount))

	// Second Get hits cache
	v, err := cache.Get(context.Background(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, "loaded-key1", v.Value)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount))

	// Wait for expiration
	time.Sleep(150 * time.Millisecond)

	// Get serves the stale value immediately and triggers a background reload.
	v, err = cache.Get(context.Background(), "key1")
	assert.NoError(t, err)
	assert.Equal(t, "loaded-key1", v.Value)
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&loadCount) == 2
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_WatcherTriggersIncrementalRefresh(t *testing.T) {
	var loadSinceCount int32

	w := watcher.NewMemoryWatcher[CacheEvent[string]](watcher.MemoryWatcherOptions{Buffer: 1})

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_watcher_indexed",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		DebounceDelay:   10 * time.Millisecond,
		Watcher:         w,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			count := atomic.AddInt32(&loadSinceCount, 1)
			if count == 1 {
				return []*testItem{{Key: "key1", Value: "v1"}}, time.Now(), nil
			}

			return []*testItem{{Key: "key1", Value: "v2"}}, time.Now(), nil
		},
	})
	defer cache.Stop()

	require.NoError(t, w.Notify(context.Background(), NewRefreshEvent[string](time.Now().Add(time.Second))))
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v1"
	}, time.Second, 10*time.Millisecond)

	require.NoError(t, w.Notify(context.Background(), NewRefreshEvent[string](time.Now().Add(2*time.Second))))
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v2"
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_WatcherInvalidateKeys(t *testing.T) {
	w := watcher.NewMemoryWatcher[CacheEvent[string]](watcher.MemoryWatcherOptions{Buffer: 1})

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_watcher_invalidate",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		DebounceDelay:   10 * time.Millisecond,
		Watcher:         w,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded-" + key}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	_, _ = cache.Get(context.Background(), "key1")
	require.Eventually(t, func() bool {
		_, ok := cache.GetCached("key1")
		return ok
	}, time.Second, 10*time.Millisecond)

	require.NoError(t, w.Notify(context.Background(), NewInvalidateKeysEvent("key1")))
	require.Eventually(t, func() bool {
		_, ok := cache.GetCached("key1")
		return !ok
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_WatcherReloadKeys(t *testing.T) {
	var loadCount int32

	w := watcher.NewMemoryWatcher[CacheEvent[string]](watcher.MemoryWatcherOptions{Buffer: 1})

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_watcher_reload",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		DebounceDelay:   10 * time.Millisecond,
		Watcher:         w,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			count := atomic.AddInt32(&loadCount, 1)
			return &testItem{Key: key, Value: fmt.Sprintf("v%d", count)}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	_, _ = cache.Get(context.Background(), "key1")
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v1"
	}, time.Second, 10*time.Millisecond)

	require.NoError(t, w.Notify(context.Background(), NewReloadKeysEvent("key1")))
	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "v2"
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_CleanupExpired(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_cleanup",
		TTL:             100 * time.Millisecond,
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Set items
	cache.Set("key1", &testItem{Key: "key1", Value: "v1"})
	cache.Set("key2", &testItem{Key: "key2", Value: "v2"})
	assert.Equal(t, 2, cache.Len())

	// Wait for expiration
	time.Sleep(150 * time.Millisecond)

	// Items should still be in map but expired
	assert.Equal(t, 0, cache.Len()) // Len excludes expired items

	// Cleanup expired
	cache.CleanupExpired()

	// Verify cleanup
	assert.Equal(t, 0, cache.Len())
}

func TestIndexedCache_NoTTL(t *testing.T) {
	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_no_ttl",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			return &testItem{Key: key, Value: "loaded"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// Set without TTL
	cache.Set("key1", &testItem{Key: "key1", Value: "v1"})

	// Should not expire
	time.Sleep(50 * time.Millisecond)

	v, ok := cache.GetCached("key1")
	assert.True(t, ok)
	assert.Equal(t, "v1", v.Value)
}

func TestIndexedCache_LoadOneFuncRequired(t *testing.T) {
	// LoadOneFunc is required, should panic if not provided
	assert.Panics(t, func() {
		NewIndexedCache(IndexedOptions[string, *testItem]{
			Name:            "test_no_loadone",
			KeyFunc:         func(v *testItem) string { return v.Key },
			RefreshInterval: time.Hour,
			LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
				return nil, time.Now(), nil
			},
		})
	})
}

func TestIndexedCache_KeyFuncRequired(t *testing.T) {
	// KeyFunc is required, should panic if not provided
	assert.Panics(t, func() {
		NewIndexedCache(IndexedOptions[string, *testItem]{
			Name:            "test_no_keyfunc",
			RefreshInterval: time.Hour,
			LoadOneFunc:     func(ctx context.Context, key string) (*testItem, error) { return nil, nil },
			LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
				return nil, time.Now(), nil
			},
		})
	})
}

func TestIndexedCache_RefreshIntervalRequired(t *testing.T) {
	// RefreshInterval is required, should panic if not provided
	assert.Panics(t, func() {
		NewIndexedCache(IndexedOptions[string, *testItem]{
			Name:        "test_no_refreshinterval",
			KeyFunc:     func(v *testItem) string { return v.Key },
			LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) { return nil, nil },
			LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
				return nil, time.Now(), nil
			},
			RefreshInterval: 0,
		})
	})
}

func TestIndexedCache_LoadSinceFuncRequired(t *testing.T) {
	// LoadSinceFunc is required, should panic if not provided
	assert.Panics(t, func() {
		NewIndexedCache(IndexedOptions[string, *testItem]{
			Name:            "test_no_loadsince",
			KeyFunc:         func(v *testItem) string { return v.Key },
			LoadOneFunc:     func(ctx context.Context, key string) (*testItem, error) { return nil, nil },
			RefreshInterval: time.Hour,
		})
	})
}

func TestIndexedCache_NegativeCacheWithTTL(t *testing.T) {
	var loadCount int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_negative_ttl",
		TTL:             100 * time.Millisecond,
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			atomic.AddInt32(&loadCount, 1)
			return nil, ErrKeyNotFound
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	// First request - returns a miss and loads/caches the negative result in background
	_, err := cache.Get(context.Background(), "notfound")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&loadCount) == 1
	}, time.Second, 10*time.Millisecond)
	// Give the background load a moment to store the negative cache entry.
	time.Sleep(20 * time.Millisecond)

	// Second request - should hit negative cache
	_, err = cache.Get(context.Background(), "notfound")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	assert.Equal(t, int32(1), atomic.LoadInt32(&loadCount))

	// Wait for negative TTL expiration
	time.Sleep(6 * time.Second)

	// Third request serves the stale miss and refreshes in the background.
	_, err = cache.Get(context.Background(), "notfound")
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		return atomic.LoadInt32(&loadCount) == 2
	}, time.Second, 10*time.Millisecond)
}

func TestIndexedCache_InvalidateDuringLoadDoesNotRepublish(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	var loads atomic.Int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_invalidate_during_load",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(context.Context, string) (*testItem, error) {
			if loads.Add(1) == 1 {
				close(started)
				<-release
				close(finished)

				return nil, ErrKeyNotFound
			}

			return &testItem{Key: "k", Value: "created"}, nil
		},
		LoadSinceFunc: func(context.Context, time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	_, err := cache.Get(context.Background(), "k")
	assert.ErrorIs(t, err, ErrKeyNotFound)

	<-started
	cache.Invalidate("k")
	close(release)
	<-finished
	time.Sleep(20 * time.Millisecond)

	_, found := cache.GetCached("k")
	require.False(t, found, "in-flight miss must not become a negative cache entry after invalidation")

	_, err = cache.Get(context.Background(), "k")
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		item, ok := cache.GetCached("k")
		return ok && item.Value == "created"
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, int32(2), loads.Load())
}

func TestIndexedCache_InvalidateDuringRefreshDoesNotRepublish(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var refreshes atomic.Int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_invalidate_during_refresh",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(context.Context, string) (*testItem, error) {
			return nil, ErrKeyNotFound
		},
		LoadSinceFunc: func(context.Context, time.Time) ([]*testItem, time.Time, error) {
			if refreshes.Add(1) == 1 {
				return []*testItem{{Key: "k", Value: "current"}}, time.Now(), nil
			}

			close(started)
			<-release

			return []*testItem{{Key: "k", Value: "stale"}}, time.Now(), nil
		},
	})
	defer cache.Stop()

	require.NoError(t, cache.Load(context.Background()))
	item, found := cache.GetCached("k")
	require.True(t, found)
	require.Equal(t, "current", item.Value)

	done := make(chan error, 1)
	go func() {
		done <- cache.inner.Load(context.Background(), true)
	}()

	<-started
	cache.Invalidate("k")
	close(release)
	require.NoError(t, <-done)

	_, found = cache.GetCached("k")
	require.False(t, found, "refresh that started before invalidation must not restore the key")
}

func TestIndexedCache_GetAfterInvalidateDoesNotJoinInFlightLoad(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})

	var loads atomic.Int32

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_get_after_invalidate",
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(context.Context, string) (*testItem, error) {
			if loads.Add(1) == 1 {
				close(started)
				<-release
				close(finished)

				return &testItem{Key: "k", Value: "stale"}, nil
			}

			return &testItem{Key: "k", Value: "fresh"}, nil
		},
		LoadSinceFunc: func(context.Context, time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	_, err := cache.Get(context.Background(), "k")
	require.ErrorIs(t, err, ErrKeyNotFound)
	<-started
	cache.Invalidate("k")

	// The first load is still blocked; a reader arriving now must start its own
	// background load instead of sharing the stale one.
	_, err = cache.Get(context.Background(), "k")
	require.ErrorIs(t, err, ErrKeyNotFound)
	require.Eventually(t, func() bool {
		item, ok := cache.GetCached("k")
		return ok && item.Value == "fresh"
	}, time.Second, 10*time.Millisecond)

	close(release)
	<-finished
	time.Sleep(20 * time.Millisecond)

	item, found := cache.GetCached("k")
	require.True(t, found)
	require.Equal(t, "fresh", item.Value, "the stale in-flight load must not overwrite the fresh value")
	require.Equal(t, int32(2), loads.Load())
}
