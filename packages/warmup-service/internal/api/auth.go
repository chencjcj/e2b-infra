package api

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"

	authdb "github.com/e2b-dev/infra/packages/db/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/keys"
	"github.com/google/uuid"
)

// TeamInfo contains team information
type TeamInfo struct {
	ID   uuid.UUID
	Name string
}

// AuthService handles API key authentication
type AuthService struct {
	authDB *authdb.Client
	mu     sync.RWMutex
	cache  map[string]cachedTeamInfo
	ttl    time.Duration
}

type cachedTeamInfo struct {
	team      TeamInfo
	expiresAt time.Time
}

const defaultAuthCacheTTL = 30 * time.Second

// NewAuthService creates a new AuthService
func NewAuthService(authDB *authdb.Client) *AuthService {
	return &AuthService{
		authDB: authDB,
		cache:  make(map[string]cachedTeamInfo),
		ttl:    defaultAuthCacheTTL,
	}
}

// GetTeamFromAPIKey verifies API key and returns team info, and updates last_used
func (a *AuthService) GetTeamFromAPIKey(ctx context.Context, apiKey string) (*TeamInfo, error) {
	if apiKey == "" {
		return nil, fmt.Errorf("API key is required")
	}

	if team := a.getFromCache(apiKey); team != nil {
		return team, nil
	}

	hashedApiKey, err := keys.VerifyKey(keys.ApiKeyPrefix, apiKey)
	if err != nil {
		return nil, fmt.Errorf("failed to verify api key: %w", err)
	}

	// Use compat query (explicit columns only, no sandbox_scheduling_labels/slug) so older DB schema works; same as e2b_val.
	result, err := a.authDB.Write.GetTeamWithTierByAPIKeyWithUpdateLastUsed(ctx, hashedApiKey)
	if err != nil {
		return nil, fmt.Errorf("failed to get team from API key: %w", err)
	}

	if result.Team.IsBanned {
		return nil, fmt.Errorf("team is banned")
	}
	if result.Team.IsBlocked {
		return nil, fmt.Errorf("team is blocked")
	}

	team := &TeamInfo{
		ID:   result.Team.ID,
		Name: result.Team.Name,
	}
	a.setCache(apiKey, *team)
	return team, nil
}

func (a *AuthService) getFromCache(apiKey string) *TeamInfo {
	a.mu.RLock()
	entry, ok := a.cache[apiKey]
	a.mu.RUnlock()
	if !ok {
		return nil
	}
	if time.Now().After(entry.expiresAt) {
		a.mu.Lock()
		delete(a.cache, apiKey)
		a.mu.Unlock()
		return nil
	}

	team := entry.team
	return &team
}

func (a *AuthService) setCache(apiKey string, team TeamInfo) {
	if a.ttl <= 0 {
		return
	}
	a.mu.Lock()
	a.cache[apiKey] = cachedTeamInfo{
		team:      team,
		expiresAt: time.Now().Add(a.ttl),
	}
	a.mu.Unlock()
}

// ExtractAPIKeyFromRequest extracts API key from request headers or query
func ExtractAPIKeyFromRequest(r *http.Request) string {
	apiKey := r.Header.Get("X-API-Key")
	if apiKey != "" {
		return apiKey
	}
	return r.URL.Query().Get("api_key")
}
