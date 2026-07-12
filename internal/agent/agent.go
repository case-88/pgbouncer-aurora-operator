// The in-pod agent loop: watch the role ConfigMap, render files, apply
// via the admin console (reload or pause/kill/reload/resume), post the
// ack. The agent never judges topology — it executes and reports.
package agent

import (
	"fmt"
	"sort"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// RenderINI builds the complete pgbouncer.ini for one Desired payload.
// It is pure and deterministic: map sections render sorted by key, and
// the backend hosts keep the exact order control decided (the list is
// already identity-sorted on the wire). This is the only place an ini
// is ever rendered.
func RenderINI(d contract.Desired) string {
	var b strings.Builder

	b.WriteString("[databases]\n")
	b.WriteString("* = host=")
	b.WriteString(strings.Join(d.BackendHosts, ","))
	fmt.Fprintf(&b, " port=%d", d.BackendPort)
	for _, key := range sortedKeys(d.Database) {
		fmt.Fprintf(&b, " %s=%s", key, d.Database[key])
	}
	b.WriteString("\n\n[pgbouncer]\n")
	for _, key := range sortedKeys(d.Settings) {
		fmt.Fprintf(&b, "%s = %s\n", key, d.Settings[key])
	}
	return b.String()
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
