package warmup

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

const contextAPIKeyKey = "e2b_api_key"

// WithAPIKey adds API key to context
func WithAPIKey(ctx context.Context, apiKey string) context.Context {
	return context.WithValue(ctx, contextAPIKeyKey, apiKey)
}

// GetAPIKeyFromContext gets API key from context
func GetAPIKeyFromContext(ctx context.Context) (string, bool) {
	apiKey, ok := ctx.Value(contextAPIKeyKey).(string)
	return apiKey, ok
}

type SandboxCreator interface {
	CreateSandbox(
		ctx context.Context,
		sandboxID, executionID, alias string,
		teamID string,
		build queries.EnvBuild,
		metadata map[string]string,
		envVars map[string]string,
		startTime, endTime time.Time,
		timeout time.Duration,
		isResume bool,
		nodeID *string,
		baseTemplateID string,
		autoPause bool,
		envdAuthToken *string,
		allowInternetAccess *bool,
	) (interface{}, error)
}

type TemplateBuildInfoGetter interface {
	GetTemplateBuild(ctx context.Context, templateID string, teamID string) (queries.EnvBuild, error)
	GetLatestTemplateBuilds(ctx context.Context, templateID string, limit int) ([]queries.EnvBuild, error)
}

type SandboxTTLUpdater interface {
	UpdateSandboxTTL(ctx context.Context, sandboxID string, endTime time.Time) error
}

type SandboxDeleter interface {
	DeleteSandbox(ctx context.Context, sandboxID string) error
}

type Manager struct {
	mu sync.RWMutex

	config Config
	store  *Store

	sandboxCreator  SandboxCreator
	buildInfoGetter TemplateBuildInfoGetter
	ttlUpdater      SandboxTTLUpdater
	sandboxDeleter  SandboxDeleter

	// teamConfigs stores team-specific configurations
	teamConfigs map[string]*TeamConfig

	keepAliveManager *KeepAliveManager
	replenishManager *ReplenishManager

	ctx    context.Context
	cancel context.CancelFunc
}

const ttlUpdateBlockingTimeout = 3 * time.Second

func NewManager(
	config Config,
	store *Store,
	sandboxCreator SandboxCreator,
	buildInfoGetter TemplateBuildInfoGetter,
	ttlUpdater SandboxTTLUpdater,
	sandboxDeleter SandboxDeleter,
) *Manager {
	ctx, cancel := context.WithCancel(context.Background())

	m := &Manager{
		config:          config,
		store:           store,
		sandboxCreator:  sandboxCreator,
		buildInfoGetter: buildInfoGetter,
		ttlUpdater:      ttlUpdater,
		sandboxDeleter:  sandboxDeleter,
		teamConfigs:     make(map[string]*TeamConfig),
		ctx:             ctx,
		cancel:          cancel,
	}

	m.keepAliveManager = NewKeepAliveManager(m, store, config.RefreshInterval)
	m.replenishManager = NewReplenishManager(m, store, config.ReplenishInterval)

	return m
}

// Start starts the manager
func (m *Manager) Start(ctx context.Context) {
	// Clear legacy pools with empty apiKey.
	templateIDs := make([]string, 0, len(m.config.Templates))
	for _, cfg := range m.config.Templates {
		templateIDs = append(templateIDs, cfg.TemplateID)
	}
	if len(templateIDs) > 0 {
		if err := m.store.ClearAllPools(ctx, "", templateIDs); err != nil {
			zap.L().Warn("failed to clear pools on startup", zap.Error(err))
		} else {
			zap.L().Info("cleared all warmup pools on startup", zap.Int("templates", len(templateIDs)))
		}
		// Do not populate from global templates without an API key.
		zap.L().Info("skipping global warmup bootstrap without API key",
			zap.Int("templates", len(templateIDs)),
		)
	}

	go m.keepAliveManager.Start(m.ctx)
	go m.replenishManager.Start(m.ctx)
}

// Stop stops the manager
func (m *Manager) Stop() {
	m.cancel()

	ctx := context.Background()
	m.mu.RLock()
	// Clear pools for all teams (using API key for isolation)
	for teamID, teamCfg := range m.teamConfigs {
		templateIDs := make([]string, 0, len(teamCfg.Templates))
		for _, cfg := range teamCfg.Templates {
			templateIDs = append(templateIDs, cfg.TemplateID)
		}
		if len(templateIDs) > 0 {
			// Use API key for pool isolation
			apiKey := teamCfg.APIKey
			if apiKey == "" {
				apiKey = teamID // Legacy fallback
			}
			if err := m.store.ClearAllPools(ctx, apiKey, templateIDs); err != nil {
				zap.L().Warn("failed to clear pools on shutdown",
					zap.String("team_id", teamID),
					zap.String("api_key", apiKey),
					zap.Error(err),
				)
			}
		}
	}
	// Legacy: clear pools for empty teamID
	templateIDs := make([]string, 0, len(m.config.Templates))
	for _, cfg := range m.config.Templates {
		templateIDs = append(templateIDs, cfg.TemplateID)
	}
	m.mu.RUnlock()

	if len(templateIDs) > 0 {
		if err := m.store.ClearAllPools(ctx, "", templateIDs); err != nil {
			zap.L().Warn("failed to clear pools on shutdown", zap.Error(err))
		} else {
			zap.L().Info("cleared all warmup pools on shutdown", zap.Int("templates", len(templateIDs)))
		}
	}
}

// AcquireSandbox acquires a sandbox from the warmup pool
func (m *Manager) AcquireSandbox(
	ctx context.Context,
	teamID, templateID string,
	timeout time.Duration,
) (sandboxID string, err error) {
	// Extract API key from context for isolation
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return "", fmt.Errorf("API key is required for warmup pool isolation")
	}

	sandboxID, _, err = m.store.PopFromPool(ctx, apiKey, templateID)
	if err != nil {
		if err == ErrPoolEmpty {
			zap.L().Info("warmup pool is empty, falling back to direct sandbox creation",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
			)
			return m.createSandboxOnDemand(ctx, teamID, templateID, timeout)
		}
		return "", fmt.Errorf("failed to pop from pool: %w", err)
	}

	newEndTime := time.Now().Add(timeout)
	updateCtx, cancel := context.WithTimeout(ctx, ttlUpdateBlockingTimeout)
	err = m.ttlUpdater.UpdateSandboxTTL(updateCtx, sandboxID, newEndTime)
	cancel()
	if err != nil {
		// Keep acquire fast: do not block/rollback on slow TTL updates.
		zap.L().Warn("failed to update sandbox TTL in blocking window, scheduling async retry",
			logger.WithSandboxID(sandboxID),
			zap.Duration("blocking_timeout", ttlUpdateBlockingTimeout),
			zap.Error(err),
		)
		go func(sandboxID string, endTime time.Time) {
			bgCtx, bgCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer bgCancel()
			if retryErr := m.ttlUpdater.UpdateSandboxTTL(bgCtx, sandboxID, endTime); retryErr != nil {
				zap.L().Warn("async sandbox TTL update failed",
					logger.WithSandboxID(sandboxID),
					zap.Error(retryErr),
				)
			}
		}(sandboxID, newEndTime)
	}

	go m.replenishPool(context.Background(), apiKey, templateID)

	return sandboxID, nil
}

// createSandboxOnDemand creates a sandbox directly when pool is empty
func (m *Manager) createSandboxOnDemand(ctx context.Context, teamID, templateID string, timeout time.Duration) (string, error) {
	build, err := m.buildInfoGetter.GetTemplateBuild(ctx, templateID, teamID)
	if err != nil {
		return "", fmt.Errorf("failed to get template build: %w", err)
	}

	sandboxID := fmt.Sprintf("warmup-%s", generateShortID())
	executionID := generateShortID()
	startTime := time.Now()
	endTime := startTime.Add(timeout)

	sandboxResp, err := m.sandboxCreator.CreateSandbox(
		ctx,
		sandboxID,
		executionID,
		templateID,
		teamID,
		build,
		map[string]string{"warmup": "true", "on_demand": "true"},
		map[string]string{},
		startTime,
		endTime,
		timeout,
		false,
		nil,
		templateID,
		false,
		nil,
		nil,
	)
	if err != nil {
		return "", fmt.Errorf("failed to create sandbox: %w", err)
	}

	actualSandboxID := sandboxID
	if respMap, ok := sandboxResp.(map[string]interface{}); ok {
		if id, exists := respMap["sandboxID"]; exists {
			if idStr, ok := id.(string); ok && idStr != "" {
				actualSandboxID = idStr
			}
		}
		if id, exists := respMap["sandbox_id"]; exists {
			if idStr, ok := id.(string); ok && idStr != "" {
				actualSandboxID = idStr
			}
		}
	}

	zap.L().Info("created sandbox on demand",
		logger.WithSandboxID(actualSandboxID),
		zap.String("template_id", templateID),
		zap.Duration("timeout", timeout),
	)

	return actualSandboxID, nil
}

// AcquireSandboxes acquires multiple sandboxes from the warmup pool
func (m *Manager) AcquireSandboxes(
	ctx context.Context,
	teamID, templateID string,
	count int,
	timeout time.Duration,
) ([]string, error) {
	if count <= 0 {
		return nil, fmt.Errorf("count must be greater than 0")
	}

	// Extract API key from context for isolation
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return nil, fmt.Errorf("API key is required for warmup pool isolation")
	}

	sandboxIDs := make([]string, 0, count)
	acquiredFromPool := 0

	for i := 0; i < count; i++ {
		sandboxID, _, err := m.store.PopFromPool(ctx, apiKey, templateID)
		if err != nil {
			if err == ErrPoolEmpty {
				break
			}
			zap.L().Warn("failed to pop from pool, continuing",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Int("acquired", len(sandboxIDs)),
				zap.Error(err),
			)
			break
		}

		newEndTime := time.Now().Add(timeout)
		updateCtx, cancel := context.WithTimeout(ctx, ttlUpdateBlockingTimeout)
		err = m.ttlUpdater.UpdateSandboxTTL(updateCtx, sandboxID, newEndTime)
		cancel()
		if err != nil {
			// Keep batch acquire fast: continue and retry update asynchronously.
			zap.L().Warn("failed to update sandbox TTL in blocking window, scheduling async retry",
				logger.WithSandboxID(sandboxID),
				zap.Duration("blocking_timeout", ttlUpdateBlockingTimeout),
				zap.Error(err),
			)
			go func(sandboxID string, endTime time.Time) {
				bgCtx, bgCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer bgCancel()
				if retryErr := m.ttlUpdater.UpdateSandboxTTL(bgCtx, sandboxID, endTime); retryErr != nil {
					zap.L().Warn("async sandbox TTL update failed",
						logger.WithSandboxID(sandboxID),
						zap.Error(retryErr),
					)
				}
			}(sandboxID, newEndTime)
		}

		sandboxIDs = append(sandboxIDs, sandboxID)
		acquiredFromPool++
	}

	if acquiredFromPool > 0 {
		go m.replenishPool(context.Background(), apiKey, templateID)
	}

	remaining := count - len(sandboxIDs)
	if remaining > 0 {
		zap.L().Info("creating remaining sandboxes on demand",
			zap.String("team_id", teamID),
			zap.String("template_id", templateID),
			zap.Int("from_pool", acquiredFromPool),
			zap.Int("on_demand", remaining),
		)

		for i := 0; i < remaining; i++ {
			sandboxID, err := m.createSandboxOnDemand(ctx, teamID, templateID, timeout)
			if err != nil {
				zap.L().Error("failed to create sandbox on demand",
					zap.String("team_id", teamID),
					zap.String("template_id", templateID),
					zap.Int("attempt", i+1),
					zap.Int("remaining", remaining),
					zap.Error(err),
				)
				continue
			}
			sandboxIDs = append(sandboxIDs, sandboxID)
		}
	}

	if len(sandboxIDs) == 0 {
		return nil, fmt.Errorf("failed to acquire any sandboxes")
	}

	zap.L().Info("acquired sandboxes",
		zap.String("team_id", teamID),
		zap.String("template_id", templateID),
		zap.Int("requested", count),
		zap.Int("acquired", len(sandboxIDs)),
		zap.Int("from_pool", acquiredFromPool),
		zap.Int("on_demand", len(sandboxIDs)-acquiredFromPool),
	)

	return sandboxIDs, nil
}

// GetPoolStatus gets the pool status
func (m *Manager) GetPoolStatus(ctx context.Context, teamID, templateID string) (*PoolStatus, error) {
	// Extract API key from context for isolation
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return nil, fmt.Errorf("API key is required for warmup pool isolation")
	}

	size, err := m.store.GetPoolSize(ctx, apiKey, templateID)
	if err != nil {
		return nil, err
	}

	var targetSize int
	m.mu.RLock()
	// Resolve target size only from the API-key scoped config.
	for _, teamCfg := range m.teamConfigs {
		if teamCfg.APIKey == apiKey {
			targetSize = teamCfg.DefaultPoolSize
			for _, cfg := range teamCfg.Templates {
				if cfg.TemplateID == templateID {
					targetSize = cfg.PoolSize
					break
				}
			}
			break
		}
	}
	if targetSize == 0 {
		targetSize = m.config.DefaultPoolSize
	}
	m.mu.RUnlock()

	return &PoolStatus{
		TemplateID: templateID,
		PoolSize:   targetSize,
		Available:  size,
		InUse:      0,
	}, nil
}

// GetPoolSandboxes gets all sandbox details from the pool
func (m *Manager) GetPoolSandboxes(ctx context.Context, teamID, templateID string) ([]SandboxInfo, error) {
	// Extract API key from context for isolation
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return nil, fmt.Errorf("API key is required for warmup pool isolation")
	}
	return m.store.GetAllSandboxInfos(ctx, apiKey, templateID)
}

// MarkSandboxReady marks a sandbox as ready
func (m *Manager) MarkSandboxReady(ctx context.Context, sandboxID string) error {
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return fmt.Errorf("API key is required for warmup pool isolation")
	}

	sandboxAPIKey, _, _, err := m.store.GetSandboxTTL(ctx, sandboxID)
	if err != nil {
		return err
	}
	if sandboxAPIKey != apiKey {
		return ErrSandboxNotFound
	}

	return m.store.MarkSandboxReady(ctx, sandboxID)
}

// GetSandboxReadyStatus gets the ready status of a sandbox
func (m *Manager) GetSandboxReadyStatus(ctx context.Context, sandboxID string) (bool, error) {
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		return false, fmt.Errorf("API key is required for warmup pool isolation")
	}

	sandboxAPIKey, _, _, err := m.store.GetSandboxTTL(ctx, sandboxID)
	if err != nil {
		return false, err
	}
	if sandboxAPIKey != apiKey {
		return false, ErrSandboxNotFound
	}

	return m.store.GetSandboxReadyStatus(ctx, sandboxID)
}

// populateAll warms up all configured templates for a team
func (m *Manager) populateAll(ctx context.Context, teamID string) {
	m.mu.RLock()
	teamCfg, exists := m.teamConfigs[teamID]
	if exists {
		for _, cfg := range teamCfg.Templates {
			go m.populateTemplate(ctx, teamID, cfg)
		}
	} else {
		// Legacy: use global config
		for _, cfg := range m.config.Templates {
			go m.populateTemplate(ctx, teamID, cfg)
		}
	}
	m.mu.RUnlock()
}

// populateTemplate warms up sandboxes for a specific template
func (m *Manager) populateTemplate(ctx context.Context, teamID string, cfg TemplateWarmupConfig) {
	m.warmupTemplate(ctx, teamID, cfg.TemplateID, cfg.PoolSize)
}

// warmupTemplate warms up a template
func (m *Manager) warmupTemplate(ctx context.Context, apiKeyOrTeamID, templateID string, count int) {
	// Extract API key from context for isolation, fallback to apiKeyOrTeamID if not in context
	apiKey, _ := GetAPIKeyFromContext(ctx)
	if apiKey == "" {
		apiKey = apiKeyOrTeamID
	}
	// Use apiKeyOrTeamID as teamID for sandbox creation
	teamID := apiKeyOrTeamID

	created := 0
	for i := 0; i < count; i++ {
		select {
		case <-ctx.Done():
			return
		default:
		}

		var lockToken string
		var locked bool
		var err error
		for retry := 0; retry < 3; retry++ {
			lockToken, locked, err = m.store.TryLock(ctx, apiKey, templateID, m.config.LockTimeout)
			if err == nil && locked {
				break
			}
			if retry < 2 {
				time.Sleep(100 * time.Millisecond)
			}
		}

		if err != nil {
			zap.L().Error("failed to acquire lock for warmup",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Error(err),
			)
			continue
		}

		if !locked {
			zap.L().Debug("lock not acquired, skipping",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
			)
			continue
		}

		currentSize, err := m.store.GetPoolSize(ctx, apiKey, templateID)
		if err == nil && currentSize >= count {
			_ = m.store.ReleaseLock(ctx, apiKey, templateID, lockToken)
			zap.L().Info("pool already at target size",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Int("current_size", currentSize),
				zap.Int("target_size", count),
			)
			return
		}

		sandbox, err := m.createWarmupSandbox(ctx, teamID, templateID)
		if err != nil {
			errMsg := err.Error()
			if strings.Contains(errMsg, "template not found") ||
				strings.Contains(errMsg, "not found") ||
				strings.Contains(errMsg, "404") {
				zap.L().Warn("template not found during warmup, removing config",
					zap.String("api_key", apiKey),
					zap.String("template_id", templateID),
					zap.Error(err),
				)
				_ = m.store.ReleaseLock(ctx, apiKey, templateID, lockToken)
				_ = m.RemoveTemplateConfig(teamID, apiKey, templateID)
				return
			}

			zap.L().Error("failed to create warmup sandbox",
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Int("attempt", i+1),
				zap.Int("total_needed", count),
				zap.Error(err),
			)
			_ = m.store.ReleaseLock(ctx, apiKey, templateID, lockToken)
			continue
		}

		if err := m.store.AddToPool(ctx, apiKey, templateID, sandbox.SandboxID, sandbox.EndTime); err != nil {
			zap.L().Error("failed to add sandbox to pool",
				logger.WithSandboxID(sandbox.SandboxID),
				zap.Error(err),
			)
			_ = m.store.ReleaseLock(ctx, apiKey, templateID, lockToken)
			continue
		}

		created++
		zap.L().Info("warmup sandbox created and added to pool",
			zap.String("api_key", apiKey),
			zap.String("template_id", templateID),
			logger.WithSandboxID(sandbox.SandboxID),
			zap.Int("created", created),
			zap.Int("target", count),
		)

		_ = m.store.ReleaseLock(ctx, apiKey, templateID, lockToken)
	}

	if created < count {
		zap.L().Warn("warmup completed with fewer sandboxes than requested",
			zap.String("team_id", teamID),
			zap.String("template_id", templateID),
			zap.Int("created", created),
			zap.Int("requested", count),
		)
	} else {
		zap.L().Info("warmup completed successfully",
			zap.String("team_id", teamID),
			zap.String("template_id", templateID),
			zap.Int("created", created),
		)
	}
}

// createWarmupSandbox creates a warmup sandbox
func (m *Manager) createWarmupSandbox(ctx context.Context, teamID, templateID string) (*WarmupSandbox, error) {
	build, err := m.buildInfoGetter.GetTemplateBuild(ctx, templateID, teamID)
	if err != nil {
		return nil, fmt.Errorf("failed to get template build: %w", err)
	}

	sandboxID := fmt.Sprintf("warmup-%s", generateShortID())
	executionID := generateShortID()
	startTime := time.Now()
	
	// Get keep-alive duration from team config or use default
	var keepAliveDuration time.Duration
	m.mu.RLock()
	teamCfg, exists := m.teamConfigs[teamID]
	if exists && teamCfg.KeepAliveDuration > 0 {
		keepAliveDuration = teamCfg.KeepAliveDuration
	} else {
		keepAliveDuration = m.config.KeepAliveDuration
	}
	m.mu.RUnlock()
	
	endTime := startTime.Add(keepAliveDuration)

	sandboxResp, err := m.sandboxCreator.CreateSandbox(
		ctx,
		sandboxID,
		executionID,
		templateID,
		teamID,
		build,
		map[string]string{"warmup": "true"},
		map[string]string{},
		startTime,
		endTime,
		keepAliveDuration,
		false,
		nil,
		templateID,
		false,
		nil,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox: %w", err)
	}

	actualSandboxID := sandboxID
	if respMap, ok := sandboxResp.(map[string]interface{}); ok {
		if id, exists := respMap["sandboxID"]; exists {
			if idStr, ok := id.(string); ok && idStr != "" {
				actualSandboxID = idStr
			}
		}
		if id, exists := respMap["sandbox_id"]; exists {
			if idStr, ok := id.(string); ok && idStr != "" {
				actualSandboxID = idStr
			}
		}
	}

	return &WarmupSandbox{
		SandboxID:   actualSandboxID,
		ExecutionID: executionID,
		TemplateID:  templateID,
		BuildID:     build.ID.String(),
		EndTime:     endTime,
		CreatedAt:   startTime,
	}, nil
}

// replenishPool replenishes a single pool
func (m *Manager) replenishPool(ctx context.Context, apiKey, templateID string) {
	var cfg TemplateWarmupConfig
	found := false
	var teamID string
	
	m.mu.RLock()
	// Find team config by API key
	for tid, teamCfg := range m.teamConfigs {
		if teamCfg.APIKey == apiKey {
			teamID = tid
			exists := false
			for _, c := range teamCfg.Templates {
				if c.TemplateID == templateID {
					cfg = c
					found = true
					exists = true
					break
				}
			}
			if !exists {
				cfg = TemplateWarmupConfig{
					TemplateID: templateID,
					PoolSize:   teamCfg.DefaultPoolSize,
				}
			}
			break
		}
	}
	
	// If teamID not found, use empty string
	if teamID == "" {
		teamID = ""
	}
	
	if !found {
		// Legacy: check global config
		for _, c := range m.config.Templates {
			if c.TemplateID == templateID {
				cfg = c
				found = true
				break
			}
		}
		if !found {
			cfg = TemplateWarmupConfig{
				TemplateID: templateID,
				PoolSize:   m.config.DefaultPoolSize,
			}
		}
	}
	m.mu.RUnlock()

	currentSize, err := m.store.GetPoolSize(ctx, apiKey, templateID)
	if err != nil {
		return
	}

	if currentSize >= cfg.PoolSize {
		return
	}

	backgroundCtx := WithAPIKey(ctx, apiKey)
	if teamID == "" {
		// If teamID not found, we can't create sandbox, skip warmup
		zap.L().Warn("teamID not found for API key, skipping warmup",
			zap.String("api_key", apiKey),
			zap.String("template_id", templateID),
		)
		return
	}
	m.warmupTemplate(backgroundCtx, teamID, templateID, 1)
}

// AddOrUpdateTemplateConfig adds or updates template configuration for a team
func (m *Manager) AddOrUpdateTemplateConfig(ctx context.Context, teamID string, apiKey string, cfg TemplateWarmupConfig) error {
	// Validate template exists before adding configuration
	_, err := m.buildInfoGetter.GetTemplateBuild(ctx, cfg.TemplateID, teamID)
	if err != nil {
		return fmt.Errorf("template not found: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Find existing config by API key first
	var teamCfg *TeamConfig
	var configKey string
	foundByAPIKey := false
	for tid, cfg := range m.teamConfigs {
		if cfg.APIKey == apiKey {
			teamCfg = cfg
			configKey = tid
			foundByAPIKey = true
			break
		}
	}

	if !foundByAPIKey {
		existingCfg, exists := m.teamConfigs[teamID]
		if !exists {
			teamCfg = &TeamConfig{
				TeamID:            teamID,
				APIKey:            apiKey,
				Templates:         []TemplateWarmupConfig{},
				DefaultPoolSize:   m.config.DefaultPoolSize,
				KeepAliveDuration: m.config.KeepAliveDuration,
			}
			m.teamConfigs[teamID] = teamCfg
			configKey = teamID
		} else {
			if existingCfg.APIKey != apiKey && existingCfg.APIKey != "" {
				configKey = apiKey
				teamCfg = &TeamConfig{
					TeamID:            teamID,
					APIKey:            apiKey,
					Templates:         []TemplateWarmupConfig{},
					DefaultPoolSize:   m.config.DefaultPoolSize,
					KeepAliveDuration: m.config.KeepAliveDuration,
				}
				m.teamConfigs[configKey] = teamCfg
			} else {
				teamCfg = existingCfg
				if apiKey != "" {
					teamCfg.APIKey = apiKey
				}
				configKey = teamID
			}
		}
	}

	// Ensure teamCfg is not nil
	if teamCfg == nil {
		teamCfg = &TeamConfig{
			TeamID:            teamID,
			APIKey:            apiKey,
			Templates:         []TemplateWarmupConfig{},
			DefaultPoolSize:   m.config.DefaultPoolSize,
			KeepAliveDuration: m.config.KeepAliveDuration,
		}
		if configKey == "" {
			configKey = teamID
		}
		m.teamConfigs[configKey] = teamCfg
	}

	// Update or add template config
	found := false
	for i, c := range teamCfg.Templates {
		if c.TemplateID == cfg.TemplateID {
			teamCfg.Templates[i] = cfg
			found = true
			break
		}
	}

	if !found {
		teamCfg.Templates = append(teamCfg.Templates, cfg)
	}

	if cfg.PoolSize == 0 {
		cfg.PoolSize = teamCfg.DefaultPoolSize
	}

	// Use API key for pool size check
	currentSize, err := m.store.GetPoolSize(ctx, apiKey, cfg.TemplateID)
	if err != nil {
		zap.L().Warn("failed to get pool size, will still populate",
			zap.String("team_id", teamID),
			zap.String("template_id", cfg.TemplateID),
			zap.Error(err),
		)
	}

	if currentSize < cfg.PoolSize {
		needed := cfg.PoolSize - currentSize
		zap.L().Info("populating template pool",
			zap.String("team_id", teamID),
			zap.String("template_id", cfg.TemplateID),
			zap.Int("current_size", currentSize),
			zap.Int("target_size", cfg.PoolSize),
		zap.Int("needed", needed),
	)
	// Use team's API key for background warmup
	backgroundCtx := ctx
	if teamCfg.APIKey != "" {
		backgroundCtx = WithAPIKey(m.ctx, teamCfg.APIKey)
	}
	go m.warmupTemplate(backgroundCtx, teamID, cfg.TemplateID, needed)
	}

	return nil
}

// RemoveTemplateConfig removes template configuration for a team
func (m *Manager) RemoveTemplateConfig(teamID, apiKey, templateID string) error {
	if apiKey == "" {
		return fmt.Errorf("API key is required for warmup pool isolation")
	}

	m.mu.Lock()
	found := false
	for _, teamCfg := range m.teamConfigs {
		if teamCfg.APIKey != apiKey {
			continue
		}
		for i, c := range teamCfg.Templates {
			if c.TemplateID == templateID {
				teamCfg.Templates = append(teamCfg.Templates[:i], teamCfg.Templates[i+1:]...)
				found = true
				break
			}
		}
		break
	}
	m.mu.Unlock()

	go func() {
		ctx := context.Background()

		sandboxIDs, err := m.store.GetAllSandboxIDs(ctx, apiKey, templateID)
		if err != nil {
			zap.L().Warn("failed to get sandbox IDs from pool",
				zap.String("team_id", teamID),
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Error(err),
			)
			return
		}

		if len(sandboxIDs) > 0 && m.sandboxDeleter != nil {
			for _, sandboxID := range sandboxIDs {
				if err := m.sandboxDeleter.DeleteSandbox(ctx, sandboxID); err != nil {
					zap.L().Warn("failed to delete sandbox",
						logger.WithSandboxID(sandboxID),
						zap.Error(err),
					)
				} else {
					zap.L().Info("deleted sandbox from E2B",
						logger.WithSandboxID(sandboxID),
					)
				}
			}
		}

		if _, err := m.store.ClearPool(ctx, apiKey, templateID); err != nil {
			zap.L().Warn("failed to clear pool when removing template config",
				zap.String("team_id", teamID),
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Error(err),
			)
		} else {
			zap.L().Info("cleared pool when removing template config",
				zap.String("team_id", teamID),
				zap.String("api_key", apiKey),
				zap.String("template_id", templateID),
				zap.Int("sandbox_count", len(sandboxIDs)),
			)
		}
	}()

	if !found {
		zap.L().Info("template config not found, but pool will be cleared",
			zap.String("team_id", teamID),
			zap.String("api_key", apiKey),
			zap.String("template_id", templateID),
		)
		return fmt.Errorf("template config not found: %s", templateID)
	}

	zap.L().Info("removed template config",
		zap.String("team_id", teamID),
		zap.String("api_key", apiKey),
		zap.String("template_id", templateID),
	)
	return nil
}

func (m *Manager) GetTemplateConfig(teamID, templateID string) (*TemplateWarmupConfig, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// First try by teamID
	teamCfg, exists := m.teamConfigs[teamID]
	if exists {
		for _, c := range teamCfg.Templates {
			if c.TemplateID == templateID {
				return &c, nil
			}
		}
	}

	for _, c := range m.config.Templates {
		if c.TemplateID == templateID {
			return &c, nil
		}
	}

	return nil, fmt.Errorf("template config not found: %s", templateID)
}

// GetTemplateConfigByAPIKey gets template configuration by API key
func (m *Manager) GetTemplateConfigByAPIKey(apiKey, templateID string) (*TemplateWarmupConfig, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Find config by API key for complete isolation
	for _, teamCfg := range m.teamConfigs {
		if teamCfg.APIKey == apiKey {
			for _, c := range teamCfg.Templates {
				if c.TemplateID == templateID {
					return &c, nil
				}
			}
			break
		}
	}

	// Legacy: check global config
	for _, c := range m.config.Templates {
		if c.TemplateID == templateID {
			return &c, nil
		}
	}

	return nil, fmt.Errorf("template config not found: %s", templateID)
}

// GetAllTemplateConfigs gets all template configurations for a team
func (m *Manager) GetAllTemplateConfigs(teamID string) []TemplateWarmupConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// First try by teamID
	teamCfg, exists := m.teamConfigs[teamID]
	if exists {
		configs := make([]TemplateWarmupConfig, len(teamCfg.Templates))
		copy(configs, teamCfg.Templates)
		return configs
	}

	// Legacy: return global config
	configs := make([]TemplateWarmupConfig, len(m.config.Templates))
	copy(configs, m.config.Templates)
	return configs
}

// GetAllTemplateConfigsByAPIKey gets all template configurations by API key (for complete isolation)
func (m *Manager) GetAllTemplateConfigsByAPIKey(apiKey string) []TemplateWarmupConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Find config by API key for complete isolation
	for _, teamCfg := range m.teamConfigs {
		if teamCfg.APIKey == apiKey {
			configs := make([]TemplateWarmupConfig, len(teamCfg.Templates))
			copy(configs, teamCfg.Templates)
			return configs
		}
	}

	// Legacy: return global config
	configs := make([]TemplateWarmupConfig, len(m.config.Templates))
	copy(configs, m.config.Templates)
	return configs
}

func generateShortID() string {
	return fmt.Sprintf("%08x", time.Now().UnixNano()&0xffffffff)
}
