package placement

import (
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
)

// isNodeHugePagesAvailable checks if a node's hugepage pool has room for another sandbox.
// Returns true if:
// - Node has no hugepage pool (runs sandboxes on 4 KiB pages)
// - Pool usage is below maxUsagePercentage (non-positive disables the check)
//
// Guest RAM is faulted in on demand, so capacity is bounded by pool usage rather
// than by the RAM sandboxes nominally declare. The headroom above the threshold is
// reserved for running sandboxes: faulting against an exhausted pool delivers
// SIGBUS to Firecracker, killing that sandbox.
func isNodeHugePagesAvailable(node *nodemanager.Node, maxUsagePercentage int) bool {
	if maxUsagePercentage <= 0 {
		return true
	}

	metrics := node.Metrics()
	if metrics.HugePagesTotal == 0 {
		return true
	}

	// Reserved pages are committed to an in-flight fault but not yet faulted;
	// counting them prevents a burst of placements from double-counting free pages.
	used := metrics.HugePagesUsed + metrics.HugePagesReserved
	if used >= metrics.HugePagesTotal {
		return false
	}

	return used*100 < metrics.HugePagesTotal*uint64(maxUsagePercentage)
}
