package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/e2b-dev/infra/packages/warmup-service/internal/warmup"
	"github.com/e2b-dev/infra/packages/db/pkg/types"
	"github.com/e2b-dev/infra/packages/db/queries"
	"github.com/google/uuid"
)

type E2BAPIClient struct {
	baseURL    string
	defaultAPIKey string
	httpClient *http.Client
}

func NewE2BAPIClient(baseURL, defaultAPIKey string) *E2BAPIClient {
	return &E2BAPIClient{
		baseURL: baseURL,
		defaultAPIKey: defaultAPIKey,
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (c *E2BAPIClient) getAPIKey(ctx context.Context) string {
	if apiKey, ok := warmup.GetAPIKeyFromContext(ctx); ok && apiKey != "" {
		return apiKey
	}
	return c.defaultAPIKey
}

func (c *E2BAPIClient) CreateSandbox(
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
) (interface{}, error) {
	url := fmt.Sprintf("%s/sandboxes", c.baseURL)

	timeoutSeconds := int(timeout.Seconds())
	if timeoutSeconds <= 0 {
		timeoutSeconds = int(time.Until(endTime).Seconds())
	}
	if timeoutSeconds <= 0 {
		timeoutSeconds = 3600
	}

	body := map[string]interface{}{
		"templateID": baseTemplateID,
		"timeout":    timeoutSeconds,
	}

	if len(metadata) > 0 {
		body["metadata"] = metadata
	}

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.getAPIKey(ctx))
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to create sandbox: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	var sandboxResp map[string]interface{}
	if err := json.NewDecoder(resp.Body).Decode(&sandboxResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	return sandboxResp, nil
}

func (c *E2BAPIClient) GetTemplateBuild(ctx context.Context, templateID string, teamID string) (queries.EnvBuild, error) {
	url := fmt.Sprintf("%s/sandboxes", c.baseURL)

	body := map[string]interface{}{
		"templateID": templateID,
		"timeout":    1,
	}

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return queries.EnvBuild{}, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonBody))
	if err != nil {
		return queries.EnvBuild{}, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.getAPIKey(ctx))
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return queries.EnvBuild{}, fmt.Errorf("failed to verify template: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(resp.Body)

	if resp.StatusCode == http.StatusNotFound {
		return queries.EnvBuild{}, fmt.Errorf("template not found: %s", string(bodyBytes))
	}

	if resp.StatusCode != http.StatusCreated {
		return queries.EnvBuild{}, fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var sandboxResp map[string]interface{}
	if err := json.Unmarshal(bodyBytes, &sandboxResp); err != nil {
		return syntheticEnvBuild(templateID), nil
	}

	sandboxID, ok := sandboxResp["sandboxID"].(string)
	if !ok {
		if id, ok := sandboxResp["sandbox_id"].(string); ok {
			sandboxID = id
		}
	}

	if sandboxID != "" {
		_ = c.DeleteSandbox(ctx, sandboxID)
	}

	return syntheticEnvBuild(templateID), nil
}

func syntheticEnvBuild(templateID string) queries.EnvBuild {
	now := time.Now()
	envID := templateID
	return queries.EnvBuild{
		ID:          uuid.New(),
		CreatedAt:   now,
		UpdatedAt:   now,
		EnvID:       &envID,
		Status:      types.BuildStatusSuccess,
		StatusGroup: types.BuildStatusGroupReady,
	}
}

func (c *E2BAPIClient) GetLatestTemplateBuilds(ctx context.Context, templateID string, limit int) ([]queries.EnvBuild, error) {
	build, err := c.GetTemplateBuild(ctx, templateID, "")
	if err != nil {
		return nil, err
	}
	return []queries.EnvBuild{build}, nil
}

func (c *E2BAPIClient) UpdateSandboxTTL(ctx context.Context, sandboxID string, endTime time.Time) error {
	url := fmt.Sprintf("%s/sandboxes/%s/timeout", c.baseURL, sandboxID)

	timeoutSeconds := int(time.Until(endTime).Seconds())
	if timeoutSeconds <= 0 {
		return fmt.Errorf("invalid end time")
	}

	body := map[string]interface{}{
		"timeout": timeoutSeconds,
	}

	jsonBody, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(jsonBody))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.getAPIKey(ctx))
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to update sandbox timeout: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}

func (c *E2BAPIClient) DeleteSandbox(ctx context.Context, sandboxID string) error {
	url := fmt.Sprintf("%s/sandboxes/%s", c.baseURL, sandboxID)

	req, err := http.NewRequestWithContext(ctx, "DELETE", url, nil)
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.getAPIKey(ctx))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("failed to delete sandbox: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}
