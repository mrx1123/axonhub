package watcher

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestMemoryWatcher_BroadcastAndUnsubscribe(t *testing.T) {
	w := NewMemoryWatcher[int](MemoryWatcherOptions{Buffer: 1})

	ch1, stop1 := w.Watch()

	require.NoError(t, w.Notify(context.Background(), 42))

	select {
	case v := <-ch1:
		require.Equal(t, 42, v)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ch1")
	}

	stop1()

	select {
	case _, ok := <-ch1:
		require.False(t, ok)
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ch1 close")
	}
}

func TestRedisWatcher_BroadcastAcrossInstances(t *testing.T) {
	mr := miniredis.RunT(t)
	defer mr.Close()

	client := redis.NewUniversalClient(&redis.UniversalOptions{Addrs: []string{mr.Addr()}})

	w1, err := NewRedisWatcher[struct{}](client, RedisWatcherOptions{Channel: "xcache:test", Buffer: 1})
	require.NoError(t, err)
	w2, err := NewRedisWatcher[struct{}](client, RedisWatcherOptions{Channel: "xcache:test", Buffer: 1})
	require.NoError(t, err)

	ch1, stop1 := w1.Watch()
	ch2, stop2 := w2.Watch()

	defer stop1()
	defer stop2()

	require.NoError(t, w1.Notify(context.Background(), struct{}{}))

	select {
	case <-ch1:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ch1")
	}

	select {
	case <-ch2:
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for ch2")
	}
}

func TestPostgresWatcher_BroadcastAcrossInstances(t *testing.T) {
	dsn := os.Getenv("AXONHUB_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("AXONHUB_TEST_PG_DSN not set; skipping real-Postgres watcher test")
	}

	channel := fmt.Sprintf("axonhub:test:watcher:%d", time.Now().UnixNano())
	w1, err := NewPostgresWatcher[int](dsn, PostgresWatcherOptions{Channel: channel, Buffer: 1})
	require.NoError(t, err)
	w2, err := NewPostgresWatcher[int](dsn, PostgresWatcherOptions{Channel: channel, Buffer: 1})
	require.NoError(t, err)

	ch1, stop1 := w1.Watch()
	ch2, stop2 := w2.Watch()
	defer stop1()
	defer stop2()

	got1, got2 := false, false
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	ctx := context.Background()
	for !(got1 && got2) {
		select {
		case v := <-ch1:
			require.Equal(t, 42, v)
			got1 = true
		case v := <-ch2:
			require.Equal(t, 42, v)
			got2 = true
		case <-tick.C:
			require.NoError(t, w1.Notify(ctx, 42))
		case <-deadline:
			t.Fatalf("timeout waiting for postgres watcher broadcast: got1=%v got2=%v", got1, got2)
		}
	}

	// The factory wires the same implementation.
	w3, err := NewWatcherFromConfig[int](Config{
		Mode:     ModePostgres,
		Postgres: PostgresConfig{DSN: dsn},
	}, WatcherFromConfigOptions{Channel: channel + ":factory", Buffer: 1})
	require.NoError(t, err)
	chF, stopF := w3.Watch()
	defer stopF()
	deadline = time.After(5 * time.Second)
	for {
		select {
		case v := <-chF:
			require.Equal(t, 7, v)
			goto factoryDone
		case <-tick.C:
			require.NoError(t, w3.Notify(ctx, 7))
		case <-deadline:
			t.Fatal("timeout waiting for postgres watcher factory event")
		}
	}
factoryDone:
}

func TestPostgresWatcher_RejectsOversizedPayload(t *testing.T) {
	w, err := NewPostgresWatcher[string]("postgres://unused", PostgresWatcherOptions{Channel: "axonhub:test:oversized"})
	require.NoError(t, err)
	require.Error(t, w.Notify(context.Background(), strings.Repeat("x", 8000)))
}

func TestWatcherFromConfig_PostgresRequiresDSN(t *testing.T) {
	_, err := NewWatcherFromConfig[int](Config{Mode: ModePostgres}, WatcherFromConfigOptions{Channel: "axonhub:test"})
	require.Error(t, err)
}
