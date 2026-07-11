package runtime

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

type blueGreenBackendCoordinate struct {
	BlueInstance  string
	GreenInstance string
	Port          int32
	IPReachable   bool
	ResolvedHost  string
	Selection     string
	Fallback      string
}

type blueGreenBackendSnapshot struct {
	Coordinates []blueGreenBackendCoordinate
}

func (r *PgBouncerAuroraReconciler) logBlueGreenBackendCoordinates(
	resource *v1alpha1.PgBouncerAurora,
	observation observe.BlueGreenObservation,
	log logr.Logger,
) {
	if resource == nil {
		return
	}
	key := types.NamespacedName{Namespace: resource.Namespace, Name: resource.Name}
	snapshot := prepareBlueGreenBackendSnapshot(observation)
	if len(snapshot.Coordinates) == 0 {
		r.forgetBlueGreenBackendSnapshot(key)
		return
	}
	if !r.markBlueGreenBackendSnapshotChanged(key, snapshot) {
		return
	}
	logging.Info(log, logging.Event{
		Summary: "blue/green backend coordinates prepared",
		Detail:  "role-aware green targets were resolved from direct IP probe results; reachable IPs are preferred and endpoint DNS remains the fallback",
		Attrs: []any{
			"coordinates", formatBlueGreenBackendCoordinates(snapshot.Coordinates),
			"fallback", formatBlueGreenBackendFallbacks(snapshot.Coordinates),
		},
	})
}

func prepareBlueGreenBackendSnapshot(observation observe.BlueGreenObservation) blueGreenBackendSnapshot {
	keys := map[string]bool{}
	for blue := range observation.GreenInstance {
		keys[blue] = true
	}
	for blue := range observation.GreenName {
		keys[blue] = true
	}
	for blue := range observation.GreenIP {
		keys[blue] = true
	}
	for blue := range observation.GreenEndpointPorts {
		keys[blue] = true
	}
	blues := make([]string, 0, len(keys))
	for blue := range keys {
		blues = append(blues, blue)
	}
	sort.Strings(blues)

	snapshot := blueGreenBackendSnapshot{Coordinates: make([]blueGreenBackendCoordinate, 0, len(blues))}
	for _, blue := range blues {
		target := control.GreenTarget{
			IP:          strings.TrimSpace(observation.GreenIP[blue]),
			IPReachable: observation.GreenIPReachable[blue],
			Name:        strings.TrimSpace(observation.GreenName[blue]),
			Port:        observation.GreenEndpointPorts[blue],
		}
		resolvedHost, port := control.ResolveGreenCoordinate(target, "")
		coordinate := blueGreenBackendCoordinate{
			BlueInstance:  strings.TrimSpace(blue),
			GreenInstance: strings.TrimSpace(observation.GreenInstance[blue]),
			Port:          port,
			IPReachable:   target.IPReachable,
			ResolvedHost:  resolvedHost,
		}
		switch {
		case target.IP != "" && target.IPReachable && resolvedHost == target.IP:
			coordinate.Selection = "direct-ip"
		case target.IP == "":
			coordinate.Selection = "dns-fallback"
			coordinate.Fallback = "ip-unavailable"
		default:
			coordinate.Selection = "dns-fallback"
			coordinate.Fallback = "ip-unreachable:" + formatBackendCoordinate(target.IP, port)
		}
		snapshot.Coordinates = append(snapshot.Coordinates, coordinate)
	}
	return snapshot
}

func (r *PgBouncerAuroraReconciler) markBlueGreenBackendSnapshotChanged(key types.NamespacedName, current blueGreenBackendSnapshot) bool {
	r.blueGreenBackendLogMu.Lock()
	defer r.blueGreenBackendLogMu.Unlock()
	if r.blueGreenBackendSnapshots == nil {
		r.blueGreenBackendSnapshots = map[types.NamespacedName]blueGreenBackendSnapshot{}
	}
	if previous, ok := r.blueGreenBackendSnapshots[key]; ok && reflect.DeepEqual(previous, current) {
		return false
	}
	r.blueGreenBackendSnapshots[key] = current
	return true
}

func (r *PgBouncerAuroraReconciler) forgetBlueGreenBackendSnapshot(key types.NamespacedName) {
	r.blueGreenBackendLogMu.Lock()
	defer r.blueGreenBackendLogMu.Unlock()
	delete(r.blueGreenBackendSnapshots, key)
}

func formatBlueGreenBackendCoordinates(coordinates []blueGreenBackendCoordinate) string {
	items := make([]string, 0, len(coordinates))
	for _, coordinate := range coordinates {
		green := coordinate.GreenInstance
		if green == "" {
			green = "unknown"
		}
		resolved := coordinate.ResolvedHost
		if resolved == "" {
			resolved = "none"
		}
		items = append(items, fmt.Sprintf(
			"%s->%s@%s(%s)",
			coordinate.BlueInstance,
			green,
			formatBackendCoordinate(resolved, coordinate.Port),
			coordinate.Selection,
		))
	}
	return strings.Join(items, ",")
}

func formatBlueGreenBackendFallbacks(coordinates []blueGreenBackendCoordinate) string {
	items := make([]string, 0)
	for _, coordinate := range coordinates {
		if coordinate.Fallback == "" {
			continue
		}
		items = append(items, coordinate.BlueInstance+"("+coordinate.Fallback+")")
	}
	if len(items) == 0 {
		return "none"
	}
	return strings.Join(items, ",")
}

func formatBackendCoordinate(host string, port int32) string {
	if port <= 0 {
		return host
	}
	return fmt.Sprintf("%s:%d", host, port)
}
