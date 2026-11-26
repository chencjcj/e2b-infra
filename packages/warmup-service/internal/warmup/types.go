package warmup

import "time"

// WarmupSandbox temporary structure for creating warmup sandboxes
type WarmupSandbox struct {
	SandboxID   string
	ExecutionID string
	TemplateID  string
	BuildID     string
	EndTime     time.Time
	CreatedAt   time.Time
}

// PoolStatus contains pool status information
type PoolStatus struct {
	TemplateID string
	PoolSize   int
	Available  int
	InUse      int
}

