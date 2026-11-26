package api

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/warmup-service/internal/warmup"
)

// warmupManager interface for handler operations (allows testing with mocks).
type warmupManager interface {
	AcquireSandbox(ctx context.Context, teamID, templateID string, timeout time.Duration) (string, error)
	AcquireSandboxes(ctx context.Context, teamID, templateID string, count int, timeout time.Duration) ([]string, error)
	GetPoolStatus(ctx context.Context, teamID, templateID string) (*warmup.PoolStatus, error)
	AddOrUpdateTemplateConfig(ctx context.Context, teamID, apiKey string, cfg warmup.TemplateWarmupConfig) error
	RemoveTemplateConfig(teamID, apiKey, templateID string) error
	GetTemplateConfig(teamID, templateID string) (*warmup.TemplateWarmupConfig, error)
	GetTemplateConfigByAPIKey(apiKey, templateID string) (*warmup.TemplateWarmupConfig, error)
	GetAllTemplateConfigs(teamID string) []warmup.TemplateWarmupConfig
	GetAllTemplateConfigsByAPIKey(apiKey string) []warmup.TemplateWarmupConfig
	GetPoolSandboxes(ctx context.Context, teamID, templateID string) ([]warmup.SandboxInfo, error)
	MarkSandboxReady(ctx context.Context, sandboxID string) error
	GetSandboxReadyStatus(ctx context.Context, sandboxID string) (bool, error)
}

// authProvider interface for API key validation (allows testing with mocks).
type authProvider interface {
	GetTeamFromAPIKey(ctx context.Context, apiKey string) (*TeamInfo, error)
}

type Handlers struct {
	warmupManager warmupManager
	e2bClient     *E2BAPIClient
	authService   authProvider
	e2bAPIURL     string
}

func NewHandlers(warmupManager *warmup.Manager, e2bClient *E2BAPIClient, authService *AuthService, e2bAPIURL string) *Handlers {
	return &Handlers{
		warmupManager: warmupManager,
		e2bClient:     e2bClient,
		authService:   authService,
		e2bAPIURL:     e2bAPIURL,
	}
}

// getTeamIDFromRequest extracts and validates API key, returns teamID and adds API key to context
func (h *Handlers) getTeamIDFromRequest(c *gin.Context) (string, error) {
	apiKey := ExtractAPIKeyFromRequest(c.Request)
	if apiKey == "" {
		return "", fmt.Errorf("X-API-Key header is required")
	}

	team, err := h.authService.GetTeamFromAPIKey(c.Request.Context(), apiKey)
	if err != nil {
		return "", fmt.Errorf("invalid API key: %w", err)
	}

	// Add API key to context for isolation (so we don't need to extract it again)
	c.Request = c.Request.WithContext(warmup.WithAPIKey(c.Request.Context(), apiKey))

	return team.ID.String(), nil
}

// AcquireSandbox acquires sandbox(es) from the warmup pool
func (h *Handlers) AcquireSandbox(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	templateID := c.Query("template_id")
	if templateID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "template_id is required",
		})
		return
	}

	countStr := c.DefaultQuery("count", "1")
	count, err := strconv.Atoi(countStr)
	if err != nil || count < 1 || count > 100 {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "invalid count, must be between 1 and 100",
		})
		return
	}

	timeoutStr := c.DefaultQuery("timeout", "3600")
	timeoutSeconds, err := strconv.Atoi(timeoutStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "invalid timeout",
		})
		return
	}

	timeout := time.Duration(timeoutSeconds) * time.Second

	// API key is already in context from getTeamIDFromRequest
	ctx := c.Request.Context()

	if count == 1 {
		sandboxID, err := h.warmupManager.AcquireSandbox(ctx, teamID, templateID, timeout)
		if err != nil {
			if err == warmup.ErrPoolEmpty {
				c.JSON(http.StatusNotFound, gin.H{
					"code":    404,
					"message": fmt.Sprintf("warmup pool is empty for template '%s'", templateID),
				})
				return
			}

			zap.L().Error("failed to acquire sandbox from warmup pool",
				zap.String("template_id", templateID),
				zap.Error(err),
			)
			c.JSON(http.StatusInternalServerError, gin.H{
				"code":    500,
				"message": "failed to acquire sandbox",
				"details": err.Error(),
			})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"code":        200,
			"sandbox_id":  sandboxID,
			"template_id": templateID,
			"from_warmup": true,
		})
	} else {
		ctx := c.Request.Context()
		sandboxIDs, err := h.warmupManager.AcquireSandboxes(ctx, teamID, templateID, count, timeout)
		if err != nil {
			zap.L().Error("failed to acquire sandboxes",
				zap.String("template_id", templateID),
				zap.Int("count", count),
				zap.Error(err),
			)
			c.JSON(http.StatusInternalServerError, gin.H{
				"code":    500,
				"message": "failed to acquire sandboxes",
				"details": err.Error(),
			})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"code":        200,
			"sandbox_ids": sandboxIDs,
			"template_id": templateID,
			"requested":   count,
			"acquired":    len(sandboxIDs),
		})
	}
}

func (h *Handlers) GetPoolStatus(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	templateID := c.Query("template_id")
	if templateID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "template_id is required",
		})
		return
	}

	status, err := h.warmupManager.GetPoolStatus(c.Request.Context(), teamID, templateID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "failed to get pool status",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":        200,
		"template_id": status.TemplateID,
		"pool_size":   status.PoolSize,
		"available":   status.Available,
		"in_use":      status.InUse,
	})
}

func (h *Handlers) ConfigTemplate(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	var req struct {
		TemplateID string `json:"template_id" binding:"required"`
		PoolSize   int    `json:"pool_size" binding:"required,min=1"`
	}

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "invalid request body",
			"details": err.Error(),
		})
		return
	}

	cfg := warmup.TemplateWarmupConfig{
		TemplateID: req.TemplateID,
		PoolSize:   req.PoolSize,
	}

	apiKey := ExtractAPIKeyFromRequest(c.Request)
	ctx := c.Request.Context()
	if err := h.warmupManager.AddOrUpdateTemplateConfig(ctx, teamID, apiKey, cfg); err != nil {
		zap.L().Error("failed to configure template",
			zap.String("template_id", req.TemplateID),
			zap.Error(err),
		)

		errMsg := err.Error()
		if strings.Contains(errMsg, "template not found") ||
			strings.Contains(errMsg, "not found") {
			c.JSON(http.StatusNotFound, gin.H{
				"code":    404,
				"message": fmt.Sprintf("template '%s' not found", req.TemplateID),
			})
			return
		}

		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "failed to configure template",
			"details": errMsg,
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":        200,
		"message":     "warmup started successfully",
		"template_id": req.TemplateID,
		"pool_size":   req.PoolSize,
	})
}

// RemoveTemplateConfig removes the warmup configuration for a template
func (h *Handlers) RemoveTemplateConfig(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	templateID := c.Query("template_id")
	if templateID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "template_id is required",
		})
		return
	}

	apiKey, _ := warmup.GetAPIKeyFromContext(c.Request.Context())
	if err := h.warmupManager.RemoveTemplateConfig(teamID, apiKey, templateID); err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"code":    404,
			"message": fmt.Sprintf("template config '%s' not found", templateID),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":        200,
		"message":     "template config removed successfully",
		"template_id": templateID,
	})
}

// GetTemplateConfig gets the template configuration
func (h *Handlers) GetTemplateConfig(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	templateID := c.Query("template_id")
	if templateID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "template_id is required",
		})
		return
	}

	apiKey, _ := warmup.GetAPIKeyFromContext(c.Request.Context())
	var cfg *warmup.TemplateWarmupConfig
	if apiKey != "" {
		cfg, err = h.warmupManager.GetTemplateConfigByAPIKey(apiKey, templateID)
	} else {
		cfg, err = h.warmupManager.GetTemplateConfig(teamID, templateID)
	}
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{
			"code":    404,
			"message": fmt.Sprintf("template config '%s' not found", templateID),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":        200,
		"template_id": cfg.TemplateID,
		"pool_size":   cfg.PoolSize,
	})
}

// GetAllTemplateConfigs gets all template configurations
func (h *Handlers) GetAllTemplateConfigs(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	apiKey, _ := warmup.GetAPIKeyFromContext(c.Request.Context())
	var configs []warmup.TemplateWarmupConfig
	if apiKey != "" {
		configs = h.warmupManager.GetAllTemplateConfigsByAPIKey(apiKey)
	} else {
		configs = h.warmupManager.GetAllTemplateConfigs(teamID)
	}

	result := make([]gin.H, len(configs))
	for i, cfg := range configs {
		result[i] = gin.H{
			"template_id": cfg.TemplateID,
			"pool_size":   cfg.PoolSize,
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"code":    200,
		"configs": result,
	})
}

// GetPoolSandboxes gets all sandbox details from the pool
func (h *Handlers) GetPoolSandboxes(c *gin.Context) {
	teamID, err := h.getTeamIDFromRequest(c)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	templateID := c.Query("template_id")
	if templateID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "template_id is required",
		})
		return
	}

	// API key is already in context from getTeamIDFromRequest
	sandboxes, err := h.warmupManager.GetPoolSandboxes(c.Request.Context(), teamID, templateID)
	if err != nil {
		zap.L().Error("failed to get pool sandboxes",
			zap.String("template_id", templateID),
			zap.Error(err),
		)
		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "failed to get pool sandboxes",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":        200,
		"template_id": templateID,
		"count":       len(sandboxes),
		"sandboxes":   sandboxes,
	})
}

// MarkSandboxReady marks a sandbox as ready
func (h *Handlers) MarkSandboxReady(c *gin.Context) {
	if _, err := h.getTeamIDFromRequest(c); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	sandboxID := c.Query("sandbox_id")
	if sandboxID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "sandbox_id is required",
		})
		return
	}

	if err := h.warmupManager.MarkSandboxReady(c.Request.Context(), sandboxID); err != nil {
		if err == warmup.ErrSandboxNotFound {
			c.JSON(http.StatusNotFound, gin.H{
				"code":    404,
				"message": fmt.Sprintf("sandbox '%s' not found in pool", sandboxID),
			})
			return
		}

		zap.L().Error("failed to mark sandbox as ready",
			zap.String("sandbox_id", sandboxID),
			zap.Error(err),
		)
		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "failed to mark sandbox as ready",
			"details":  err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":      200,
		"message":   "sandbox marked as ready",
		"sandbox_id": sandboxID,
	})
}

// GetSandboxReadyStatus gets the ready status of a sandbox
func (h *Handlers) GetSandboxReadyStatus(c *gin.Context) {
	if _, err := h.getTeamIDFromRequest(c); err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{
			"code":    401,
			"message": err.Error(),
		})
		return
	}

	sandboxID := c.Query("sandbox_id")
	if sandboxID == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"code":    400,
			"message": "sandbox_id is required",
		})
		return
	}

	ready, err := h.warmupManager.GetSandboxReadyStatus(c.Request.Context(), sandboxID)
	if err != nil {
		if err == warmup.ErrSandboxNotFound {
			c.JSON(http.StatusNotFound, gin.H{
				"code":    404,
				"message": fmt.Sprintf("sandbox '%s' not found in pool", sandboxID),
			})
			return
		}

		zap.L().Error("failed to get sandbox ready status",
			zap.String("sandbox_id", sandboxID),
			zap.Error(err),
		)
		c.JSON(http.StatusInternalServerError, gin.H{
			"code":    500,
			"message": "failed to get sandbox ready status",
			"details":  err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"code":      200,
		"sandbox_id": sandboxID,
		"ready":      ready,
	})
}
