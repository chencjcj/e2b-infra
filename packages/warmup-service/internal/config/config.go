package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

type Config struct {
	ListenAddress      string        `env:"WARMUP_SERVICE_LISTEN_ADDRESS" envDefault:":8080"`
	WarmupTemplates    string        `env:"WARMUP_TEMPLATES" envDefault:""`
	DefaultPoolSize    int           `env:"WARMUP_DEFAULT_POOL_SIZE" envDefault:"10"`
	KeepAliveDuration  time.Duration `env:"WARMUP_KEEP_ALIVE_DURATION" envDefault:"1h"`
	RefreshInterval    time.Duration `env:"WARMUP_REFRESH_INTERVAL" envDefault:"5m"`
	ReplenishInterval  time.Duration `env:"WARMUP_REPLENISH_INTERVAL" envDefault:"30s"`
	RedisURL           string        `env:"REDIS_URL" envDefault:""`
	RedisClusterURL    string        `env:"REDIS_CLUSTER_URL" envDefault:""`
	E2BAPIURL          string        `env:"E2B_API_URL" envDefault:"https://api.e2b.dev"`
	E2BAPIKey          string        `env:"E2B_API_KEY" envDefault:""`
	PostgresConnectionString string `env:"POSTGRES_CONNECTION_STRING" envDefault:""`
}

func Load() (Config, error) {
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return cfg, fmt.Errorf("failed to parse config: %w", err)
	}
	if cfg.RedisURL == "" && cfg.RedisClusterURL == "" {
		return cfg, fmt.Errorf("REDIS_URL or REDIS_CLUSTER_URL is required")
	}
	if cfg.PostgresConnectionString == "" {
		return cfg, fmt.Errorf("POSTGRES_CONNECTION_STRING is required for API key validation")
	}
	return cfg, nil
}
