package live

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestIndexedCache_ExpiredServesStaleAndRefreshesAsync(t *testing.T) {
	var calls atomic.Int32

	release := make(chan struct{})

	cache := NewIndexedCache(IndexedOptions[string, *testItem]{
		Name:            "test_swr",
		TTL:             20 * time.Millisecond,
		KeyFunc:         func(v *testItem) string { return v.Key },
		RefreshInterval: time.Hour,
		LoadOneFunc: func(ctx context.Context, key string) (*testItem, error) {
			calls.Add(1)
			<-release

			return &testItem{Key: key, Value: "new"}, nil
		},
		LoadSinceFunc: func(ctx context.Context, since time.Time) ([]*testItem, time.Time, error) {
			return nil, time.Now(), nil
		},
	})
	defer cache.Stop()

	cache.Set("key1", &testItem{Key: "key1", Value: "old"})

	time.Sleep(40 * time.Millisecond)

	start := time.Now()
	v, err := cache.Get(context.Background(), "key1")
	require.NoError(t, err)
	require.Equal(t, "old", v.Value)
	require.Less(t, time.Since(start), 50*time.Millisecond, "expired entry must not block on the loader")

	require.Eventually(t, func() bool { return calls.Load() == 1 }, time.Second, 10*time.Millisecond)

	close(release)

	require.Eventually(t, func() bool {
		v, ok := cache.GetCached("key1")
		return ok && v.Value == "new"
	}, time.Second, 10*time.Millisecond)
}
