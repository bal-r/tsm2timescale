package diskguard

import (
	"fmt"
	"strings"
)

const bytesPerGiB = 1024 * 1024 * 1024

// Check verifies that path has at least minFreeGiB of available free space.
// When path is empty or minFreeGiB <= 0, the check is skipped cleanly (returns 0, nil if path is empty).
func Check(path string, minFreeGiB float64) (float64, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return 0, nil
	}
	freeBytes, totalBytes, err := usageBytes(path)
	if err != nil {
		return 0, fmt.Errorf("diskguard stat %q: %w", path, err)
	}
	freeGiB := float64(freeBytes) / float64(bytesPerGiB)
	totalGiB := float64(totalBytes) / float64(bytesPerGiB)
	if minFreeGiB > 0 && freeGiB < minFreeGiB {
		return freeGiB, fmt.Errorf(
			"DISK GUARD ABORT: %s free space %.2f GiB (of %.2f GiB) fell below hard safety floor %.2f GiB",
			path, freeGiB, totalGiB, minFreeGiB,
		)
	}
	return freeGiB, nil
}
