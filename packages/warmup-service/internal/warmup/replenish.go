package warmup

import (
	"context"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

type ReplenishManager struct {
	manager           *Manager
	store             *Store
	replenishInterval time.Duration
}

func NewReplenishManager(manager *Manager, store *Store, replenishInterval time.Duration) *ReplenishManager {
	return &ReplenishManager{
		manager:           manager,
		store:             store,
		replenishInterval: replenishInterval,
	}
}

func (r *ReplenishManager) Start(ctx context.Context) {
	ticker := time.NewTicker(r.replenishInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.replenishAllPools(ctx)
		}
	}
}

func (r *ReplenishManager) replenishAllPools(ctx context.Context) {
	r.manager.mu.RLock()
	for teamID, teamCfg := range r.manager.teamConfigs {
		if teamCfg.APIKey == "" {
			continue
		}
		for _, cfg := range teamCfg.Templates {
			go r.replenishPool(ctx, teamID, cfg)
		}
	}
	r.manager.mu.RUnlock()
}

func (r *ReplenishManager) replenishPool(ctx context.Context, teamID string, cfg TemplateWarmupConfig) {
	r.manager.mu.RLock()
	teamCfg, exists := r.manager.teamConfigs[teamID]
	apiKey := ""
	if exists {
		apiKey = teamCfg.APIKey
	}
	r.manager.mu.RUnlock()
	if apiKey == "" {
		return
	}

	currentSize, err := r.store.GetPoolSize(ctx, apiKey, cfg.TemplateID)
	if err != nil {
		zap.L().Error("failed to get pool size",
			zap.String("team_id", teamID),
			zap.String("template_id", cfg.TemplateID),
			zap.Error(err),
		)
		return
	}

	targetSize := cfg.PoolSize
	if targetSize == 0 {
		r.manager.mu.RLock()
		teamCfg, exists := r.manager.teamConfigs[teamID]
		if exists {
			targetSize = teamCfg.DefaultPoolSize
		} else {
			targetSize = r.manager.config.DefaultPoolSize
		}
		r.manager.mu.RUnlock()
	}

	if currentSize >= targetSize {
		return
	}

	needed := targetSize - currentSize
	zap.L().Info("replenishing warmup pool",
		zap.String("team_id", teamID),
		zap.String("template_id", cfg.TemplateID),
		zap.Int("current_size", currentSize),
		zap.Int("target_size", targetSize),
		zap.Int("needed", needed),
	)

	lockToken, locked, err := r.store.TryLock(ctx, apiKey, cfg.TemplateID, r.manager.config.LockTimeout)
	if err != nil {
		zap.L().Error("failed to acquire lock for replenish",
			zap.String("api_key", apiKey),
			zap.String("template_id", cfg.TemplateID),
			zap.Error(err),
		)
		return
	}

	if !locked {
		return
	}
	defer func() {
		_ = r.store.ReleaseLock(ctx, apiKey, cfg.TemplateID, lockToken)
	}()

	currentSize, err = r.store.GetPoolSize(ctx, apiKey, cfg.TemplateID)
	if err != nil {
		return
	}

	if currentSize >= targetSize {
		return
	}

	needed = targetSize - currentSize

	backgroundCtx := WithAPIKey(ctx, apiKey)

	for i := 0; i < needed; i++ {
		sandbox, err := r.manager.createWarmupSandbox(backgroundCtx, teamID, cfg.TemplateID)
		if err != nil {
			errMsg := err.Error()
			if strings.Contains(errMsg, "template not found") ||
				strings.Contains(errMsg, "not found") ||
				strings.Contains(errMsg, "404") {
				zap.L().Warn("template not found during replenish, removing config",
					zap.String("team_id", teamID),
					zap.String("template_id", cfg.TemplateID),
					zap.Error(err),
				)
				_ = r.manager.RemoveTemplateConfig(teamID, apiKey, cfg.TemplateID)
				return
			}

			zap.L().Error("failed to create warmup sandbox for replenish",
				zap.String("team_id", teamID),
				zap.String("template_id", cfg.TemplateID),
				zap.Error(err),
			)
			continue
		}

		if err := r.store.AddToPool(ctx, apiKey, cfg.TemplateID, sandbox.SandboxID, sandbox.EndTime); err != nil {
			zap.L().Error("failed to add sandbox to pool",
				logger.WithSandboxID(sandbox.SandboxID),
				zap.Error(err),
			)
		}
	}
}
