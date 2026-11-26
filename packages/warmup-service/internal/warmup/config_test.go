package warmup

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTemplateID(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "node", ParseTemplateID("node"))
	assert.Equal(t, "python3", ParseTemplateID("python3"))
}

func TestParseWarmupConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		configStr         string
		defaultPoolSize   int
		wantCount         int
		wantTemplateIDs   []string
		wantPoolSizes     []int
	}{
		{
			name:            "empty string returns nil",
			configStr:        "",
			defaultPoolSize: 10,
			wantCount:       0,
		},
		{
			name:            "single template uses default pool size",
			configStr:        "node",
			defaultPoolSize: 10,
			wantCount:       1,
			wantTemplateIDs: []string{"node"},
			wantPoolSizes:   []int{10},
		},
		{
			name:            "template with explicit pool size",
			configStr:        "node:5",
			defaultPoolSize: 10,
			wantCount:       1,
			wantTemplateIDs: []string{"node"},
			wantPoolSizes:   []int{5},
		},
		{
			name:            "multiple templates",
			configStr:        "node:3,python3:7",
			defaultPoolSize: 10,
			wantCount:       2,
			wantTemplateIDs: []string{"node", "python3"},
			wantPoolSizes:   []int{3, 7},
		},
		{
			name:            "trailing comma and spaces",
			configStr:        " node , python3:2 ",
			defaultPoolSize: 10,
			wantCount:       2,
			wantTemplateIDs: []string{"node", "python3"},
			wantPoolSizes:   []int{10, 2},
		},
		{
			name:            "invalid size falls back to default",
			configStr:        "node:abc",
			defaultPoolSize: 10,
			wantCount:       1,
			wantTemplateIDs: []string{"node"},
			wantPoolSizes:   []int{10},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := ParseWarmupConfig(tt.configStr, tt.defaultPoolSize)
			require.NoError(t, err)
			if tt.wantCount == 0 {
				assert.Nil(t, got)
				return
			}
			require.Len(t, got, tt.wantCount)
			for i := range got {
				assert.Equal(t, tt.wantTemplateIDs[i], got[i].TemplateID)
				assert.Equal(t, tt.wantPoolSizes[i], got[i].PoolSize)
			}
		})
	}
}
