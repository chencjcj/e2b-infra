package warmup

import (
	"fmt"
	"strings"
	"time"
)

// Config contains warmup configuration
type Config struct {
	Templates          []TemplateWarmupConfig
	DefaultPoolSize    int
	KeepAliveDuration  time.Duration
	RefreshInterval    time.Duration
	ReplenishInterval  time.Duration
	LockTimeout        time.Duration
}

// TeamConfig contains team-specific warmup configuration
type TeamConfig struct {
	TeamID            string
	APIKey            string
	Templates         []TemplateWarmupConfig
	DefaultPoolSize   int
	KeepAliveDuration time.Duration
}

// TemplateWarmupConfig contains template-specific warmup configuration
type TemplateWarmupConfig struct {
	TemplateID         string
	PoolSize           int
	KeepAliveDuration  time.Duration
}

// ParseTemplateID parses template ID
func ParseTemplateID(templateID string) string {
	return templateID
}

// ParseWarmupConfig parses configuration string
func ParseWarmupConfig(configStr string, defaultPoolSize int) ([]TemplateWarmupConfig, error) {
	if configStr == "" {
		return nil, nil
	}

	var configs []TemplateWarmupConfig
	templates := strings.Split(configStr, ",")

	for _, template := range templates {
		template = strings.TrimSpace(template)
		if template == "" {
			continue
		}

		parts := strings.Split(template, ":")
		templateID := parts[0]
		poolSize := defaultPoolSize

		if len(parts) == 2 {
			if size, err := parseInt(parts[1]); err == nil {
				poolSize = size
			}
		}

		configs = append(configs, TemplateWarmupConfig{
			TemplateID: templateID,
			PoolSize:   poolSize,
		})
	}

	return configs, nil
}

func parseInt(s string) (int, error) {
	var result int
	_, err := fmt.Sscanf(s, "%d", &result)
	return result, err
}

