package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/warmup-service/internal/warmup"
)

// fakeAuthProvider returns fixed team for valid key, error for empty.
type fakeAuthProvider struct {
	teamID   string
	teamName string
	err      error
}

func (f *fakeAuthProvider) GetTeamFromAPIKey(_ context.Context, apiKey string) (*TeamInfo, error) {
	if f.err != nil {
		return nil, f.err
	}
	if apiKey == "" {
		return nil, assert.AnError
	}
	id, _ := uuid.Parse(f.teamID)
	if id == uuid.Nil && f.teamID != "" {
		id = uuid.New()
	}
	return &TeamInfo{ID: id, Name: f.teamName}, nil
}

// fakeWarmupManager implements warmupManager for tests.
type fakeWarmupManager struct {
	acquireSandboxID string
	acquireSandboxErr error
	acquireSandboxes  []string
	acquireSandboxesErr error
	poolStatus        *warmup.PoolStatus
	poolStatusErr     error
	configTemplateErr error
	removeTemplateErr error
	templateConfig    *warmup.TemplateWarmupConfig
	templateConfigErr error
	allConfigs        []warmup.TemplateWarmupConfig
	poolSandboxes     []warmup.SandboxInfo
	poolSandboxesErr  error
	markReadyErr      error
	readyStatus       bool
	readyStatusErr    error
}

func (f *fakeWarmupManager) AcquireSandbox(_ context.Context, _, _ string, _ time.Duration) (string, error) {
	return f.acquireSandboxID, f.acquireSandboxErr
}
func (f *fakeWarmupManager) AcquireSandboxes(_ context.Context, _, _ string, _ int, _ time.Duration) ([]string, error) {
	return f.acquireSandboxes, f.acquireSandboxesErr
}
func (f *fakeWarmupManager) GetPoolStatus(_ context.Context, _, _ string) (*warmup.PoolStatus, error) {
	return f.poolStatus, f.poolStatusErr
}
func (f *fakeWarmupManager) AddOrUpdateTemplateConfig(_ context.Context, _, _ string, _ warmup.TemplateWarmupConfig) error {
	return f.configTemplateErr
}
func (f *fakeWarmupManager) RemoveTemplateConfig(_, _, _ string) error {
	return f.removeTemplateErr
}
func (f *fakeWarmupManager) GetTemplateConfig(_, _ string) (*warmup.TemplateWarmupConfig, error) {
	return f.templateConfig, f.templateConfigErr
}
func (f *fakeWarmupManager) GetTemplateConfigByAPIKey(_, _ string) (*warmup.TemplateWarmupConfig, error) {
	return f.templateConfig, f.templateConfigErr
}
func (f *fakeWarmupManager) GetAllTemplateConfigs(_ string) []warmup.TemplateWarmupConfig {
	return f.allConfigs
}
func (f *fakeWarmupManager) GetAllTemplateConfigsByAPIKey(_ string) []warmup.TemplateWarmupConfig {
	return f.allConfigs
}
func (f *fakeWarmupManager) GetPoolSandboxes(_ context.Context, _, _ string) ([]warmup.SandboxInfo, error) {
	return f.poolSandboxes, f.poolSandboxesErr
}
func (f *fakeWarmupManager) MarkSandboxReady(_ context.Context, _ string) error {
	return f.markReadyErr
}
func (f *fakeWarmupManager) GetSandboxReadyStatus(_ context.Context, _ string) (bool, error) {
	return f.readyStatus, f.readyStatusErr
}

func setupRouter(h *Handlers) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/warmup/acquire", h.AcquireSandbox)
	r.GET("/warmup/status", h.GetPoolStatus)
	r.GET("/warmup/sandboxes", h.GetPoolSandboxes)
	r.POST("/warmup/ready", h.MarkSandboxReady)
	r.GET("/warmup/ready", h.GetSandboxReadyStatus)
	r.POST("/warmup/start", h.ConfigTemplate)
	r.DELETE("/warmup/stop", h.RemoveTemplateConfig)
	r.GET("/warmup/template", h.GetTemplateConfig)
	r.GET("/warmup/template/list", h.GetAllTemplateConfigs)
	return r
}

// newTestHandlers builds Handlers with fake manager and auth (bypasses NewHandlers constructor).
func newTestHandlers(m warmupManager, auth authProvider) *Handlers {
	return &Handlers{
		warmupManager: m,
		e2bClient:     nil,
		authService:   auth,
		e2bAPIURL:     "https://api.example.com",
	}
}

func TestHandlers_AcquireSandbox_NoAPIKey(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/acquire?template_id=node", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestHandlers_AcquireSandbox_NoTemplateID(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/acquire", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandlers_AcquireSandbox_Success(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{
		acquireSandboxID: "sandbox-123",
	}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/acquire?template_id=node", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	var body map[string]interface{}
	require.NoError(t, parseJSON(w.Body.Bytes(), &body))
	assert.Equal(t, float64(200), body["code"])
	assert.Equal(t, "sandbox-123", body["sandbox_id"])
	assert.Equal(t, "node", body["template_id"])
}

func TestHandlers_AcquireSandbox_PoolEmpty(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{acquireSandboxErr: warmup.ErrPoolEmpty}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/acquire?template_id=node", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestHandlers_GetPoolStatus_Success(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{
		poolStatus: &warmup.PoolStatus{
			TemplateID: "node",
			PoolSize:   10,
			Available:  3,
			InUse:      0,
		},
	}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/status?template_id=node", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	var body map[string]interface{}
	require.NoError(t, parseJSON(w.Body.Bytes(), &body))
	assert.Equal(t, float64(200), body["code"])
	assert.Equal(t, "node", body["template_id"])
	assert.Equal(t, float64(10), body["pool_size"])
	assert.Equal(t, float64(3), body["available"])
}

func TestHandlers_GetPoolStatus_NoTemplateID(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	h := newTestHandlers(&fakeWarmupManager{}, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/status", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandlers_MarkSandboxReady_NoSandboxID(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	h := newTestHandlers(&fakeWarmupManager{}, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodPost, "/warmup/ready", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandlers_MarkSandboxReady_NoAPIKey(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	h := newTestHandlers(&fakeWarmupManager{}, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodPost, "/warmup/ready?sandbox_id=sb-1", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func TestHandlers_MarkSandboxReady_Success(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodPost, "/warmup/ready?sandbox_id=sb-1", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
}

func TestHandlers_GetSandboxReadyStatus_Success(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{readyStatus: true}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/ready?sandbox_id=sb-1", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	var body map[string]interface{}
	require.NoError(t, parseJSON(w.Body.Bytes(), &body))
	assert.Equal(t, true, body["ready"])
}

func TestHandlers_GetSandboxReadyStatus_NotFound(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	mgr := &fakeWarmupManager{readyStatusErr: warmup.ErrSandboxNotFound}
	h := newTestHandlers(mgr, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/ready?sandbox_id=missing", nil)
	req.Header.Set("X-API-Key", "e2b_testkey")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestHandlers_GetSandboxReadyStatus_NoAPIKey(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthProvider{teamID: uuid.New().String(), teamName: "team"}
	h := newTestHandlers(&fakeWarmupManager{}, auth)
	r := setupRouter(h)

	req := httptest.NewRequest(http.MethodGet, "/warmup/ready?sandbox_id=sb-1", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	assert.Equal(t, http.StatusUnauthorized, w.Code)
}

func parseJSON(data []byte, v *map[string]interface{}) error {
	return json.Unmarshal(data, v)
}
