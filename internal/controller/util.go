package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
)

// Small controller-local helpers with no better home. Anything shared with
// the planner belongs in domain instead.

func countDiscoveredRole(instances []domain.InstanceObservation, role domain.Role) int {
	count := 0
	for _, instance := range instances {
		if instance.Role == role {
			count++
		}
	}
	return count
}

func truncateLogValue(value string) string {
	const max = 300
	if len(value) <= max {
		return value
	}
	return value[:max] + "..."
}

func singleString(values []string) string {
	if len(values) == 1 {
		return values[0]
	}
	if len(values) == 0 {
		return ""
	}
	return strings.Join(values, ",")
}

func stringSetDiff(left []string, right []string) []string {
	rightSet := domain.StringSet(right)
	out := make([]string, 0)
	for _, value := range left {
		if _, ok := rightSet[value]; !ok {
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func defaultInt32Value(value int32, fallback int32) int32 {
	if value > 0 {
		return value
	}
	return fallback
}

// hashObject fingerprints any JSON-marshalable value; used for cheap
// changed-or-not comparisons on status and desired state.
func hashObject(value any) string {
	payload, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// formatSeconds renders a duration for logs as seconds with millisecond
// precision, e.g. "1.105s", so every duration field reads the same.
func formatSeconds(d time.Duration) string {
	return fmt.Sprintf("%.3fs", d.Seconds())
}
