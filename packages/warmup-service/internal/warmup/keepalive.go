package warmup

import (
	"context"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// KeepAliveManager manages keep-alive for warmup sandboxes
type KeepAliveManager struct {
	manager         *Manager
	store           *Store
	refreshInterval time.Duration
}

// NewKeepAliveManager creates a new KeepAliveManager
func NewKeepAliveManager(manager *Manager, store *Store, refreshInterval time.Duration) *KeepAliveManager {
	return &KeepAliveManager{
		manager:         manager,
		store:           store,
		refreshInterval: refreshInterval,
	}
}

// Start starts the keep-alive manager
func (k *KeepAliveManager) Start(ctx context.Context) {
	ticker := time.NewTicker(k.refreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			k.refreshAllPools(ctx)
		}
	}
}

func (k *KeepAliveManager) refreshAllPools(ctx context.Context) {
	k.manager.mu.RLock()
	for teamID, teamCfg := range k.manager.teamConfigs {
		if teamCfg.APIKey == "" {
			continue
		}
		for _, cfg := range teamCfg.Templates {
			keepAliveDuration := cfg.KeepAliveDuration
			if keepAliveDuration == 0 {
				keepAliveDuration = teamCfg.KeepAliveDuration
			}
			go k.refreshPool(ctx, teamID, cfg.TemplateID, keepAliveDuration)
		}
	}
	k.manager.mu.RUnlock()
}

func (k *KeepAliveManager) refreshPool(ctx context.Context, teamID, templateID string, keepAliveDuration time.Duration) {
	if keepAliveDuration == 0 {
		keepAliveDuration = k.manager.config.KeepAliveDuration
	}

	k.manager.mu.RLock()
	teamCfg, exists := k.manager.teamConfigs[teamID]
	backgroundCtx := ctx
	if exists && teamCfg.APIKey != "" {
		backgroundCtx = WithAPIKey(ctx, teamCfg.APIKey)
	}
	k.manager.mu.RUnlock()

	now := time.Now()
	newEndTime := now.Add(keepAliveDuration)
	refreshThreshold := 10 * time.Minute

	apiKey, _ := GetAPIKeyFromContext(backgroundCtx)
	if apiKey == "" {
		return
	}
	sandboxIDs, err := k.store.GetAllSandboxIDs(backgroundCtx, apiKey, templateID)
	if err != nil {
		zap.L().Error("failed to get sandbox IDs from pool",
			zap.String("team_id", teamID),
			zap.String("template_id", templateID),
			zap.Error(err),
		)
		return
	}

	for _, sandboxID := range sandboxIDs {
		sandboxAPIKey, _, endTime, err := k.store.GetSandboxTTL(ctx, sandboxID)
		if err != nil {
			zap.L().Warn("failed to get sandbox TTL",
				logger.WithSandboxID(sandboxID),
				zap.Error(err),
			)
			continue
		}

		expectedAPIKey, _ := GetAPIKeyFromContext(backgroundCtx)
		if sandboxAPIKey != expectedAPIKey {
			zap.L().Warn("sandbox API key mismatch, skipping",
				logger.WithSandboxID(sandboxID),
				zap.String("expected_api_key", expectedAPIKey),
				zap.String("actual_api_key", sandboxAPIKey),
			)
			continue
		}
		storeAPIKey := sandboxAPIKey

		timeUntilExpiry := endTime.Sub(now)
		if timeUntilExpiry < refreshThreshold {
			if err := k.manager.ttlUpdater.UpdateSandboxTTL(backgroundCtx, sandboxID, newEndTime); err != nil {
				errStr := err.Error()
				if strings.Contains(errStr, "404") || strings.Contains(errStr, "not found") {
					zap.L().Info("sandbox not found, removing from pool",
						zap.String("team_id", teamID),
						zap.String("template_id", templateID),
						logger.WithSandboxID(sandboxID),
					)
				} else {
					zap.L().Warn("failed to refresh warmup sandbox TTL",
						zap.String("team_id", teamID),
						zap.String("template_id", templateID),
						logger.WithSandboxID(sandboxID),
						zap.Error(err),
					)
				}
				k.store.DeleteSandbox(backgroundCtx, storeAPIKey, templateID, sandboxID)
				continue
			}

			if err := k.store.UpdateSandboxEndTime(backgroundCtx, storeAPIKey, templateID, sandboxID, newEndTime); err != nil {
				zap.L().Warn("failed to update sandbox end time in store",
					logger.WithSandboxID(sandboxID),
					zap.Error(err),
				)
			}
		}

		if endTime.Before(now) {
			zap.L().Info("warmup sandbox expired, removing from pool",
				zap.String("team_id", teamID),
				zap.String("template_id", templateID),
				logger.WithSandboxID(sandboxID),
			)
			k.store.DeleteSandbox(backgroundCtx, storeAPIKey, templateID, sandboxID)
		}
	}

	k.store.CleanExpiredSandboxes(backgroundCtx, apiKey, templateID)
}
