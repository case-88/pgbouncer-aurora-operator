package runtime

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

type blueGreenLogSnapshot struct {
	Ignored       bool
	Status        string
	GreenCluster  string
	SourceWriter  string
	GreenWriter   string
	Pairs         map[string]string
	GreenMembers  []string
	GreenPorts    map[string]int32
	UnmappedGreen []string
}

func (w *RDSMetadataWorker) logBlueGreenIgnored(clusterName, status string) {
	current := blueGreenLogSnapshot{Ignored: true, Status: strings.TrimSpace(status)}
	previous, ok := w.blueGreenLogSnapshot(clusterName)
	if ok && reflect.DeepEqual(previous, current) {
		return
	}
	w.storeBlueGreenLogSnapshot(clusterName, current)
	logging.Info(w.Log.WithValues("cluster", clusterName), logging.Event{
		Summary: "blue/green deployment ignored",
		Detail:  "cleared the cached blue/green mapping because the deployment is no longer active",
		Attrs:   []any{"status", current.Status, "reason", "deployment is no longer active"},
	})
}

func (w *RDSMetadataWorker) logBlueGreenObserved(clusterName string, state observe.BlueGreenState) {
	current := blueGreenSnapshot(state)
	previous, hadPrevious := w.blueGreenLogSnapshot(clusterName)
	if hadPrevious && reflect.DeepEqual(previous, current) {
		return
	}
	first := !hadPrevious || previous.Ignored
	attrs := blueGreenSnapshotAttrs(previous, current, first)
	w.storeBlueGreenLogSnapshot(clusterName, current)
	summary := "blue/green deployment changed"
	detail := "blue/green deployment status or role-aware member mapping changed"
	if first {
		summary = "blue/green deployment observed"
		detail = "observed an active blue/green deployment and cached its role-aware member mapping"
	}
	logging.Info(w.Log.WithValues("cluster", clusterName), logging.Event{
		Summary: summary,
		Detail:  detail,
		Attrs:   attrs,
	})
}

func (w *RDSMetadataWorker) blueGreenLogSnapshot(clusterName string) (blueGreenLogSnapshot, bool) {
	if w.lastBlueGreenObserved == nil {
		return blueGreenLogSnapshot{}, false
	}
	snapshot, ok := w.lastBlueGreenObserved[clusterName]
	return snapshot, ok
}

func (w *RDSMetadataWorker) storeBlueGreenLogSnapshot(clusterName string, snapshot blueGreenLogSnapshot) {
	if w.lastBlueGreenObserved == nil {
		w.lastBlueGreenObserved = map[string]blueGreenLogSnapshot{}
	}
	w.lastBlueGreenObserved[clusterName] = snapshot
}

func blueGreenSnapshot(state observe.BlueGreenState) blueGreenLogSnapshot {
	return blueGreenLogSnapshot{
		Status:        strings.TrimSpace(state.Deployment.Status),
		GreenCluster:  strings.TrimSpace(state.GreenClusterName),
		SourceWriter:  strings.TrimSpace(state.SourceWriter),
		GreenWriter:   strings.TrimSpace(state.GreenWriter),
		Pairs:         cloneStringPairs(state.PairsByBlueInstance),
		GreenMembers:  append([]string(nil), state.GreenMembers...),
		GreenPorts:    cloneInt32Map(state.GreenMemberPorts),
		UnmappedGreen: append([]string(nil), state.UnmappedGreenMembers()...),
	}
}

func blueGreenSnapshotAttrs(previous, current blueGreenLogSnapshot, first bool) []any {
	if first {
		return []any{
			"status", logNoneIfEmpty(current.Status),
			"greenCluster", logNoneIfEmpty(current.GreenCluster),
			"sourceWriter", logNoneIfEmpty(current.SourceWriter),
			"greenWriter", logNoneIfEmpty(current.GreenWriter),
			"pairs", formatStringMap(current.Pairs),
			"greenMembers", formatStrings(current.GreenMembers),
			"greenPorts", formatInt32Map(current.GreenPorts),
			"unmappedGreen", formatStrings(current.UnmappedGreen),
		}
	}
	attrs := make([]any, 0, 20)
	attrs = appendStringChange(attrs, "status", previous.Status, current.Status)
	attrs = appendStringChange(attrs, "greenCluster", previous.GreenCluster, current.GreenCluster)
	attrs = appendStringChange(attrs, "sourceWriter", previous.SourceWriter, current.SourceWriter)
	attrs = appendStringChange(attrs, "greenWriter", previous.GreenWriter, current.GreenWriter)
	added, removed, changed := diffStringMap(previous.Pairs, current.Pairs)
	attrs = appendNonEmpty(attrs, "pairsAdded", added)
	attrs = appendNonEmpty(attrs, "pairsRemoved", removed)
	attrs = appendNonEmpty(attrs, "pairsChanged", changed)
	membersAdded, membersRemoved := diffStrings(previous.GreenMembers, current.GreenMembers)
	attrs = appendNonEmpty(attrs, "greenMembersAdded", membersAdded)
	attrs = appendNonEmpty(attrs, "greenMembersRemoved", membersRemoved)
	attrs = appendNonEmpty(attrs, "greenPortsChanged", diffInt32Map(previous.GreenPorts, current.GreenPorts))
	unmappedAdded, unmappedRemoved := diffStrings(previous.UnmappedGreen, current.UnmappedGreen)
	attrs = appendNonEmpty(attrs, "unmappedGreenAdded", unmappedAdded)
	attrs = appendNonEmpty(attrs, "unmappedGreenRemoved", unmappedRemoved)
	return attrs
}

func appendStringChange(attrs []any, key, before, after string) []any {
	if before == after {
		return attrs
	}
	return append(attrs, key+"Changed", logNoneIfEmpty(before)+"->"+logNoneIfEmpty(after))
}

func appendNonEmpty(attrs []any, key, value string) []any {
	if value == "" {
		return attrs
	}
	return append(attrs, key, value)
}

func diffStringMap(before, after map[string]string) (string, string, string) {
	added := make([]string, 0)
	removed := make([]string, 0)
	changed := make([]string, 0)
	for key, value := range after {
		old, ok := before[key]
		switch {
		case !ok:
			added = append(added, key+"="+value)
		case old != value:
			changed = append(changed, key+":"+old+"->"+value)
		}
	}
	for key, value := range before {
		if _, ok := after[key]; !ok {
			removed = append(removed, key+"="+value)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	sort.Strings(changed)
	return strings.Join(added, ","), strings.Join(removed, ","), strings.Join(changed, ",")
}

func diffInt32Map(before, after map[string]int32) string {
	changes := make([]string, 0)
	keys := map[string]bool{}
	for key := range before {
		keys[key] = true
	}
	for key := range after {
		keys[key] = true
	}
	for key := range keys {
		old, oldOK := before[key]
		current, currentOK := after[key]
		if oldOK && currentOK && old == current {
			continue
		}
		changes = append(changes, fmt.Sprintf("%s:%s->%s", key, logInt32Value(old, oldOK), logInt32Value(current, currentOK)))
	}
	sort.Strings(changes)
	return strings.Join(changes, ",")
}

func diffStrings(before, after []string) (string, string) {
	beforeSet := stringSet(before)
	afterSet := stringSet(after)
	added := make([]string, 0)
	removed := make([]string, 0)
	for value := range afterSet {
		if !beforeSet[value] {
			added = append(added, value)
		}
	}
	for value := range beforeSet {
		if !afterSet[value] {
			removed = append(removed, value)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return strings.Join(added, ","), strings.Join(removed, ",")
}

func formatStringMap(values map[string]string) string {
	items := make([]string, 0, len(values))
	for key, value := range values {
		items = append(items, key+"="+value)
	}
	sort.Strings(items)
	return formatStrings(items)
}

func formatInt32Map(values map[string]int32) string {
	items := make([]string, 0, len(values))
	for key, value := range values {
		items = append(items, fmt.Sprintf("%s=%d", key, value))
	}
	sort.Strings(items)
	return formatStrings(items)
}

func formatStrings(values []string) string {
	if len(values) == 0 {
		return "none"
	}
	copyValues := append([]string(nil), values...)
	sort.Strings(copyValues)
	return strings.Join(copyValues, ",")
}

func stringSet(values []string) map[string]bool {
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func cloneInt32Map(values map[string]int32) map[string]int32 {
	out := make(map[string]int32, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func logInt32Value(value int32, ok bool) string {
	if !ok {
		return "none"
	}
	return fmt.Sprintf("%d", value)
}

func logNoneIfEmpty(value string) string {
	if strings.TrimSpace(value) == "" {
		return "none"
	}
	return value
}
