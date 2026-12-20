// 职责: 通过 PostgreSQL LISTEN/NOTIFY 在实例间广播缓存失效事件。
// 关联文件:
//
//	internal/pkg/watcher/watcher_factory.go
//	internal/pkg/watcher/watcher_redis.go
//
// 遵循的 Rules:
//
//	.agents/rules/go-general.md
//
// 注意事项:
//
//	LISTEN 使用独立连接；NOTIFY 不持久化，断线重连期间的通知丢失由周期刷新兜底。
//	NOTIFY payload 上限约 8000 字节，超限直接返回错误。

package watcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/looplj/axonhub/internal/log"
)

const (
	postgresNotifyMaxPayload = 7900
	postgresReconnectMin     = time.Second
	postgresReconnectMax     = 5 * time.Second
)

type PostgresWatcherOptions struct {
	Channel string
	Buffer  int
}

type postgresWatcher[T any] struct {
	dsn     string
	channel string
	buffer  int

	mu     sync.Mutex
	nextID uint64
	subs   map[uint64]chan T

	active int
	cancel context.CancelFunc

	pubMu   sync.Mutex
	pubConn *pgx.Conn
}

func NewPostgresWatcher[T any](dsn string, opts PostgresWatcherOptions) (Notifier[T], error) {
	if dsn == "" {
		return nil, errors.New("watcher.PostgresWatcher: dsn is required")
	}
	if opts.Channel == "" {
		return nil, errors.New("watcher.PostgresWatcher: channel is required")
	}
	buffer := opts.Buffer
	if buffer <= 0 {
		buffer = 1
	}
	return &postgresWatcher[T]{
		dsn:     dsn,
		channel: opts.Channel,
		buffer:  buffer,
		subs:    make(map[uint64]chan T),
	}, nil
}

func NewPostgresWatcherFromConfig[T any](cfg PostgresConfig, opts PostgresWatcherOptions) (Notifier[T], error) {
	return NewPostgresWatcher[T](cfg.DSN, opts)
}

func (w *postgresWatcher[T]) Watch() (<-chan T, func()) {
	w.mu.Lock()
	defer w.mu.Unlock()

	id := w.nextID
	w.nextID++

	ch := make(chan T, w.buffer)
	w.subs[id] = ch

	w.active++
	if w.active == 1 {
		w.startLocked()
	}

	return ch, func() {
		w.mu.Lock()
		sub, ok := w.subs[id]
		if !ok {
			w.mu.Unlock()
			return
		}
		delete(w.subs, id)
		close(sub)
		w.active--
		last := w.active == 0
		if last {
			w.stopLocked()
		}
		w.mu.Unlock()

		if last {
			w.closePublisher()
		}
	}
}

func (w *postgresWatcher[T]) Notify(ctx context.Context, v T) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(payload) > postgresNotifyMaxPayload {
		return fmt.Errorf("watcher: postgres notify payload too large: %d bytes", len(payload))
	}

	w.pubMu.Lock()
	defer w.pubMu.Unlock()

	opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if w.pubConn == nil || w.pubConn.IsClosed() {
		conn, connectErr := pgx.Connect(opCtx, w.dsn)
		if connectErr != nil {
			return fmt.Errorf("watcher: postgres connect for notify: %w", connectErr)
		}
		w.pubConn = conn
	}

	if _, err := w.pubConn.Exec(opCtx, "SELECT pg_notify($1, $2)", w.channel, string(payload)); err != nil {
		_ = w.pubConn.Close(context.Background())
		w.pubConn = nil
		return fmt.Errorf("watcher: postgres notify failed: %w", err)
	}
	return nil
}

func (w *postgresWatcher[T]) closePublisher() {
	w.pubMu.Lock()
	defer w.pubMu.Unlock()
	if w.pubConn != nil {
		_ = w.pubConn.Close(context.Background())
		w.pubConn = nil
	}
}

func (w *postgresWatcher[T]) startLocked() {
	if w.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	go func() {
		defer func() {
			if r := recover(); r != nil {
				log.Error(context.Background(), "watcher postgres listen loop panicked",
					log.String("channel", w.channel), log.Any("panic", r))
			}
		}()
		w.listenLoop(ctx)
	}()
}

func (w *postgresWatcher[T]) listenLoop(ctx context.Context) {
	backoff := postgresReconnectMin
	for {
		if ctx.Err() != nil {
			return
		}
		ready := false
		err := w.listenOnce(ctx, &ready)
		if ctx.Err() != nil {
			return
		}
		if ready {
			backoff = postgresReconnectMin
		}
		log.Warn(ctx, "watcher postgres listen failed",
			log.String("channel", w.channel), log.Cause(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > postgresReconnectMax {
			backoff = postgresReconnectMax
		}
	}
}

func (w *postgresWatcher[T]) listenOnce(ctx context.Context, ready *bool) error {
	connectCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	conn, err := pgx.Connect(connectCtx, w.dsn)
	cancel()
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(context.Background()) }()

	if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{w.channel}.Sanitize()); err != nil {
		return err
	}
	*ready = true

	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		var v T
		if err := json.Unmarshal([]byte(notification.Payload), &v); err != nil {
			log.Warn(ctx, "watcher postgres decode failed",
				log.String("channel", w.channel),
				log.String("payload", notification.Payload),
				log.Cause(err))
			continue
		}
		w.dispatch(v)
	}
}

func (w *postgresWatcher[T]) dispatch(v T) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, sub := range w.subs {
		select {
		case sub <- v:
		default:
		}
	}
}

func (w *postgresWatcher[T]) stopLocked() {
	if w.cancel != nil {
		w.cancel()
		w.cancel = nil
	}
}
