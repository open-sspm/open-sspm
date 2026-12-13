package db

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestConfigurePoolRespectsURLOverrides(t *testing.T) {
	rawURL := "postgres://user:pass@127.0.0.1:5432/app?sslmode=disable&pool_max_conns=7&pool_min_conns=1&pool_max_conn_idle_time=2m"
	poolCfg, err := pgxpool.ParseConfig(rawURL)
	if err != nil {
		t.Fatalf("ParseConfig() err = %v", err)
	}

	configurePoolConfigWithOverrides(poolCfg, PoolConfig{}, parseURLPoolOverrides(rawURL))

	if poolCfg.MaxConns != 7 {
		t.Fatalf("MaxConns = %d, want 7 (URL override)", poolCfg.MaxConns)
	}
	if poolCfg.MinConns != 1 {
		t.Fatalf("MinConns = %d, want 1 (URL override)", poolCfg.MinConns)
	}
	if poolCfg.MaxConnIdleTime != 2*time.Minute {
		t.Fatalf("MaxConnIdleTime = %s, want 2m (URL override)", poolCfg.MaxConnIdleTime)
	}
	if poolCfg.MaxConnLifetime != DefaultMaxConnLifetime {
		t.Fatalf("MaxConnLifetime = %s, want default %s", poolCfg.MaxConnLifetime, DefaultMaxConnLifetime)
	}
}

func TestConfigurePoolUsesConservativeDefaultAndExplicitEnvOverrides(t *testing.T) {
	rawURL := "postgres://user:pass@127.0.0.1:5432/app?sslmode=disable"
	poolCfg, err := pgxpool.ParseConfig(rawURL)
	if err != nil {
		t.Fatalf("ParseConfig() err = %v", err)
	}

	configurePoolConfigWithOverrides(poolCfg, PoolConfig{}, parseURLPoolOverrides(rawURL))
	if poolCfg.MaxConns != DefaultMaxConns {
		t.Fatalf("MaxConns = %d, want default %d", poolCfg.MaxConns, DefaultMaxConns)
	}
	if poolCfg.MinConns != DefaultMinConns {
		t.Fatalf("MinConns = %d, want default %d", poolCfg.MinConns, DefaultMinConns)
	}

	poolCfg2, err := pgxpool.ParseConfig(rawURL + "&pool_max_conns=7")
	if err != nil {
		t.Fatalf("ParseConfig() err = %v", err)
	}
	configurePoolConfigWithOverrides(poolCfg2, PoolConfig{MaxConns: 16, MinConns: 4}, parseURLPoolOverrides(rawURL+"&pool_max_conns=7"))
	if poolCfg2.MaxConns != 16 || poolCfg2.MinConns != 4 {
		t.Fatalf("got MaxConns=%d MinConns=%d, want 16/4", poolCfg2.MaxConns, poolCfg2.MinConns)
	}
}
