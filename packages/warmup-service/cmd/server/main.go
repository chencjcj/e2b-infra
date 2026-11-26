package main

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/warmup-service/internal/warmup"
	authdb "github.com/e2b-dev/infra/packages/db/pkg/auth"
	"github.com/e2b-dev/infra/packages/db/pkg/pool"
	"github.com/e2b-dev/infra/packages/warmup-service/internal/api"
	"github.com/e2b-dev/infra/packages/warmup-service/internal/config"
)

func main() {
	_ = godotenv.Load()

	cfg, err := config.Load()
	if err != nil {
		panic(fmt.Errorf("failed to load config: %w", err))
	}

	logger, err := zap.NewProduction()
	if err != nil {
		panic(fmt.Errorf("failed to create logger: %w", err))
	}
	defer logger.Sync()
	zap.ReplaceGlobals(logger)

	logger.Info("starting warmup service",
		zap.String("redis_url", cfg.RedisURL),
		zap.String("e2b_api_url", cfg.E2BAPIURL),
	)

	var redisClient redis.UniversalClient
	if cfg.RedisClusterURL != "" {
		redisAddr := strings.TrimPrefix(cfg.RedisClusterURL, "redis://")
		redisClient = redis.NewClusterClient(&redis.ClusterOptions{
			Addrs:        []string{redisAddr},
			MinIdleConns: 1,
		})
	} else if cfg.RedisURL != "" {
		redisAddr := cfg.RedisURL
		if strings.HasPrefix(redisAddr, "redis://") {
			parsedURL, err := url.Parse(redisAddr)
			if err != nil {
				logger.Fatal("failed to parse redis url", zap.Error(err))
			}
			if parsedURL.Host != "" {
				redisAddr = parsedURL.Host
			} else {
				redisAddr = strings.TrimPrefix(redisAddr, "redis://")
			}
		}
		redisClient = redis.NewClient(&redis.Options{
			Addr:         redisAddr,
			MinIdleConns: 1,
		})
	} else {
		logger.Fatal("REDIS_URL or REDIS_CLUSTER_URL is required")
	}

	ctx := context.Background()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		logger.Fatal("failed to connect to redis", zap.Error(err))
	}
	logger.Info("connected to redis")

	// Limit PG pool size so we don't exhaust Supabase Session mode (max clients = pool_size).
	// Also disable prepared statement caching for PgBouncer-like environments.
	authDB, err := authdb.NewClient(
		ctx,
		cfg.PostgresConnectionString,
		"",
		pool.WithMaxConnections(3),
		pool.WithExecQueryMode(),
	)
	if err != nil {
		logger.Fatal("failed to connect to database", zap.Error(err))
	}
	defer authDB.Close()
	logger.Info("connected to database")

	authService := api.NewAuthService(authDB)
	e2bClient := api.NewE2BAPIClient(cfg.E2BAPIURL, cfg.E2BAPIKey)

	warmupConfig, err := warmup.ParseWarmupConfig(cfg.WarmupTemplates, cfg.DefaultPoolSize)
	if err != nil {
		logger.Fatal("failed to parse warmup config", zap.Error(err))
	}

	if len(warmupConfig) == 0 {
		logger.Info("no templates configured at startup, can be added via API")
	}

	warmupCfg := warmup.Config{
		Templates:         warmupConfig,
		DefaultPoolSize:   cfg.DefaultPoolSize,
		KeepAliveDuration: cfg.KeepAliveDuration,
		RefreshInterval:   cfg.RefreshInterval,
		ReplenishInterval: cfg.ReplenishInterval,
		LockTimeout:       2 * time.Minute,
	}

	warmupStore := warmup.NewStore(redisClient)
	warmupManager := warmup.NewManager(
		warmupCfg,
		warmupStore,
		e2bClient,
		e2bClient,
		e2bClient,
		e2bClient,
	)

	warmupManager.Start(ctx)

	logger.Info("warmup manager started", zap.Int("templates", len(warmupConfig)))

	router := gin.Default()
	handlers := api.NewHandlers(warmupManager, e2bClient, authService, cfg.E2BAPIURL)

	router.GET("/warmup/acquire", handlers.AcquireSandbox)
	router.GET("/warmup/status", handlers.GetPoolStatus)
	router.GET("/warmup/sandboxes", handlers.GetPoolSandboxes)
	router.POST("/warmup/ready", handlers.MarkSandboxReady)
	router.GET("/warmup/ready", handlers.GetSandboxReadyStatus)
	router.POST("/warmup/start", handlers.ConfigTemplate)
	router.DELETE("/warmup/stop", handlers.RemoveTemplateConfig)
	router.GET("/warmup/template", handlers.GetTemplateConfig)
	router.GET("/warmup/template/list", handlers.GetAllTemplateConfigs)

	healthHandler := func(c *gin.Context) {
		if c.Request.Method == http.MethodHead {
			c.Status(http.StatusOK)
		} else {
			c.JSON(http.StatusOK, gin.H{"status": "ok"})
		}
	}
	router.GET("/health", healthHandler)
	router.HEAD("/health", healthHandler)

	srv := &http.Server{Addr: cfg.ListenAddress, Handler: router}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("failed to start server", zap.Error(err))
		}
	}()

	logger.Info("warmup service started", zap.String("address", cfg.ListenAddress))

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("shutting down server...")
	warmupManager.Stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Fatal("server forced to shutdown", zap.Error(err))
	}
	logger.Info("server exited")
}
