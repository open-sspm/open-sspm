package db

import (
	"context"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultMaxConns is a conservative per-process pgxpool budget so a multi-process
	// deployment (API + worker lanes) stays safely below PostgreSQL's default
	// max_connections=100 while avoiding pgxpool's small default on low-vCPU pods.
	DefaultMaxConns        int32         = 10
	DefaultMinConns        int32         = 2
	DefaultMaxConnLifetime time.Duration = 30 * time.Minute
	DefaultMaxConnIdleTime time.Duration = 5 * time.Minute
	DefaultHealthCheck     time.Duration = time.Minute
)

// PoolConfig tunes pgxpool settings for API servers and background workers.
// DB_MAX_CONNS is a per-process connection budget.
type PoolConfig struct {
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
}

// EffectiveMaxConns returns the configured maximum connection count, falling
// back to DefaultMaxConns.
func (c PoolConfig) EffectiveMaxConns() int32 {
	if c.MaxConns > 0 {
		return c.MaxConns
	}
	return DefaultMaxConns
}

type urlPoolOverrides struct {
	maxConns        bool
	minConns        bool
	maxConnLifetime bool
	maxConnIdleTime bool
	healthCheck     bool
}

func parseURLPoolOverrides(databaseURL string) urlPoolOverrides {
	var ov urlPoolOverrides
	raw := strings.TrimSpace(databaseURL)
	if raw == "" {
		return ov
	}
	if u, err := url.Parse(raw); err == nil && u.RawQuery != "" {
		q := u.Query()
		ov.maxConns = q.Has("pool_max_conns")
		ov.minConns = q.Has("pool_min_conns")
		ov.maxConnLifetime = q.Has("pool_max_conn_lifetime")
		ov.maxConnIdleTime = q.Has("pool_max_conn_idle_time")
		ov.healthCheck = q.Has("pool_health_check_period")
		return ov
	}
	// Keyword/value DSN form (e.g. "host=... pool_max_conns=12").
	for _, field := range strings.Fields(raw) {
		k, _, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "pool_max_conns":
			ov.maxConns = true
		case "pool_min_conns":
			ov.minConns = true
		case "pool_max_conn_lifetime":
			ov.maxConnLifetime = true
		case "pool_max_conn_idle_time":
			ov.maxConnIdleTime = true
		case "pool_health_check_period":
			ov.healthCheck = true
		}
	}
	return ov
}

// ConfigurePoolConfig applies tuned pool settings onto a parsed pgxpool.Config.
func ConfigurePoolConfig(poolCfg *pgxpool.Config, opts PoolConfig) {
	configurePoolConfigWithOverrides(poolCfg, opts, urlPoolOverrides{})
}

func configurePoolConfigWithOverrides(poolCfg *pgxpool.Config, opts PoolConfig, urlOv urlPoolOverrides) {
	if poolCfg == nil {
		return
	}
	if opts.MaxConns > 0 {
		poolCfg.MaxConns = opts.MaxConns
	} else if !urlOv.maxConns {
		poolCfg.MaxConns = DefaultMaxConns
	}

	if opts.MinConns > 0 {
		poolCfg.MinConns = opts.MinConns
	} else if !urlOv.minConns {
		poolCfg.MinConns = DefaultMinConns
	}
	if poolCfg.MaxConns > 0 && poolCfg.MinConns > poolCfg.MaxConns {
		poolCfg.MinConns = poolCfg.MaxConns
	}

	if opts.MaxConnLifetime > 0 {
		poolCfg.MaxConnLifetime = opts.MaxConnLifetime
	} else if !urlOv.maxConnLifetime {
		poolCfg.MaxConnLifetime = DefaultMaxConnLifetime
	}

	if opts.MaxConnIdleTime > 0 {
		poolCfg.MaxConnIdleTime = opts.MaxConnIdleTime
	} else if !urlOv.maxConnIdleTime {
		poolCfg.MaxConnIdleTime = DefaultMaxConnIdleTime
	}

	if !urlOv.healthCheck {
		poolCfg.HealthCheckPeriod = DefaultHealthCheck
	}
}

// NewPool parses databaseURL, applies tuned pool settings without clobbering
// explicit pool_* query parameters in databaseURL unless overridden via opts,
// and returns a new pgxpool.Pool.
func NewPool(ctx context.Context, databaseURL string, opts PoolConfig) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, err
	}
	configurePoolConfigWithOverrides(poolCfg, opts, parseURLPoolOverrides(databaseURL))
	return pgxpool.NewWithConfig(ctx, poolCfg)
}
