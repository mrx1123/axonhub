// 职责: 验证并发启动时 PostgreSQL 迁移锁会串行执行迁移回调。
// 关联文件:
//
//	internal/server/db/migration_lock.go
//	internal/server/db/ent.go
//
// 注意事项:
//
//	仅在设置 AXONHUB_TEST_PG_DSN 时运行；未设置时跳过（不依赖 CI 的数据库）。
//	锁连接与迁移回调各占一个连接，测试把连接上限设为 1 以覆盖自动扩容路径。
package db

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
)

func TestWithMigrationLockPostgresSerializes(t *testing.T) {
	dsn := os.Getenv("AXONHUB_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set AXONHUB_TEST_PG_DSN to run")
	}

	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- withMigrationLock(ctx, "postgres", db, func() error {
			close(firstEntered)
			<-releaseFirst
			return nil
		})
	}()

	select {
	case <-firstEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("first migration did not acquire the lock")
	}

	secondEntered := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- withMigrationLock(ctx, "postgres", db, func() error {
			close(secondEntered)
			return nil
		})
	}()

	select {
	case <-secondEntered:
		t.Fatal("second migration entered while the first still held the lock")
	case <-time.After(300 * time.Millisecond):
	}

	close(releaseFirst)
	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("first migration did not finish")
	}

	select {
	case <-secondEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("second migration did not enter after the lock was released")
	}
	select {
	case err := <-secondDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("second migration did not finish")
	}
}
