package api

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExtractAPIKeyFromRequest_Header(t *testing.T) {
	t.Parallel()
	req, _ := http.NewRequest(http.MethodGet, "/warmup/acquire", nil)
	req.Header.Set("X-API-Key", "e2b_abc123")
	assert.Equal(t, "e2b_abc123", ExtractAPIKeyFromRequest(req))
}

func TestExtractAPIKeyFromRequest_Query(t *testing.T) {
	t.Parallel()
	req, _ := http.NewRequest(http.MethodGet, "/warmup/acquire?api_key=e2b_xyz789", nil)
	assert.Equal(t, "e2b_xyz789", ExtractAPIKeyFromRequest(req))
}

func TestExtractAPIKeyFromRequest_HeaderOverQuery(t *testing.T) {
	t.Parallel()
	req, _ := http.NewRequest(http.MethodGet, "/warmup/acquire?api_key=query_key", nil)
	req.Header.Set("X-API-Key", "header_key")
	assert.Equal(t, "header_key", ExtractAPIKeyFromRequest(req))
}

func TestExtractAPIKeyFromRequest_Empty(t *testing.T) {
	t.Parallel()
	req, _ := http.NewRequest(http.MethodGet, "/warmup/acquire", nil)
	assert.Empty(t, ExtractAPIKeyFromRequest(req))
}
