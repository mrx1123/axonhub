package watcher

import (
	"github.com/looplj/axonhub/internal/pkg/xredis"
)

const (
	ModeMemory   = "memory"
	ModeRedis    = "redis"
	ModePostgres = "postgres"
)

type PostgresConfig struct {
	DSN string `conf:"dsn" yaml:"dsn" json:"dsn"`
}

type Config struct {
	Mode     string         `conf:"mode" yaml:"mode" json:"mode"`
	Redis    xredis.Config  `conf:"redis" yaml:"redis" json:"redis"`
	Postgres PostgresConfig `conf:"postgres" yaml:"postgres" json:"postgres"`
}
