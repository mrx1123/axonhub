// 职责: 为自动数据库迁移加进程间互斥锁，避免多实例同时启动时并发执行 DDL 与数据迁移。
// 关联文件:
//
//	internal/server/db/ent.go
//
// 注意事项:
//
//	PostgreSQL 使用会话级 pg_advisory_lock，MySQL 使用 GET_LOCK；锁绑定独立连接，进程退出自动释放。
//	SQLite 与 TiDB 保持原行为；锁超时会阻止启动，避免在未知 schema 状态下继续提供服务。
package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const (
	migrationLockKey     int64 = 0x61786f6e68756231
	migrationLockName          = "axonhub_schema_migration"
	migrationLockTimeout       = 2 * time.Minute
)

func withMigrationLock(ctx context.Context, dialectName string, db *sql.DB, fn func() error) error {
	switch dialectName {
	case "postgres", "pgx", "postgresdb", "pg", "postgresql":
		return withPostgresMigrationLock(ctx, db, fn)
	case "mysql":
		return withMySQLMigrationLock(ctx, db, fn)
	default:
		// SQLite is single-host/single-instance in supported deployments (multi-instance
		// setups share PostgreSQL/MySQL). TiDB does not reliably implement GET_LOCK.
		return fn()
	}
}

func ensureMigrationLockConn(db *sql.DB) {
	if db.Stats().MaxOpenConnections != 1 {
		return
	}
	// The lock holds one connection while ent runs its DDL on the pool. Keep the
	// raised limit: another instance may already be waiting on the same pool.
	db.SetMaxOpenConns(2)
}

func withPostgresMigrationLock(ctx context.Context, db *sql.DB, fn func() error) error {
	ensureMigrationLockConn(db)

	lockCtx, cancel := context.WithTimeout(ctx, migrationLockTimeout)
	defer cancel()

	conn, err := db.Conn(lockCtx)
	if err != nil {
		return fmt.Errorf("failed to get connection for migration lock: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(lockCtx, "SELECT pg_advisory_lock($1)", migrationLockKey); err != nil {
		return fmt.Errorf("failed to acquire migration lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", migrationLockKey)
	}()

	return fn()
}

func withMySQLMigrationLock(ctx context.Context, db *sql.DB, fn func() error) error {
	ensureMigrationLockConn(db)

	lockCtx, cancel := context.WithTimeout(ctx, migrationLockTimeout)
	defer cancel()

	conn, err := db.Conn(lockCtx)
	if err != nil {
		return fmt.Errorf("failed to get connection for migration lock: %w", err)
	}
	defer conn.Close()

	var acquired sql.NullInt64
	if err := conn.QueryRowContext(lockCtx, "SELECT GET_LOCK(?, ?)", migrationLockName, int(migrationLockTimeout.Seconds())).Scan(&acquired); err != nil {
		return fmt.Errorf("failed to acquire migration lock: %w", err)
	}
	if !acquired.Valid || acquired.Int64 != 1 {
		return errors.New("timed out waiting for migration lock")
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var released sql.NullInt64
		_ = conn.QueryRowContext(unlockCtx, "SELECT RELEASE_LOCK(?)", migrationLockName).Scan(&released)
	}()

	return fn()
}
