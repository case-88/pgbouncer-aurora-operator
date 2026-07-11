package runtime

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func TestPrepareBlueGreenBackendSnapshotUsesReachableIPAndDNSFallback(t *testing.T) {
	observation := observe.BlueGreenObservation{
		GreenInstance: map[string]string{
			"blue-b": "green-b",
			"blue-a": "green-a",
		},
		GreenName: map[string]string{
			"blue-b": "green-b.cluster.local",
			"blue-a": "green-a.cluster.local",
		},
		GreenIP: map[string]string{
			"blue-b": "10.0.0.12",
			"blue-a": "10.0.0.11",
		},
		GreenIPReachable: map[string]bool{
			"blue-a": true,
		},
		GreenEndpointPorts: map[string]int32{
			"blue-a": 32133,
			"blue-b": 32133,
		},
	}

	snapshot := prepareBlueGreenBackendSnapshot(observation)
	if len(snapshot.Coordinates) != 2 || snapshot.Coordinates[0].BlueInstance != "blue-a" {
		t.Fatalf("coordinates are not stable and sorted: %#v", snapshot.Coordinates)
	}
	if got := snapshot.Coordinates[0]; got.ResolvedHost != "10.0.0.11" || got.Selection != "direct-ip" || got.Fallback != "" {
		t.Fatalf("reachable coordinate = %#v", got)
	}
	if got := snapshot.Coordinates[1]; got.ResolvedHost != "green-b.cluster.local" || got.Selection != "dns-fallback" || !strings.HasPrefix(got.Fallback, "ip-unreachable:") {
		t.Fatalf("fallback coordinate = %#v", got)
	}
	if got := formatBlueGreenBackendCoordinates(snapshot.Coordinates); got != "blue-a->green-a@10.0.0.11:32133(direct-ip),blue-b->green-b@green-b.cluster.local:32133(dns-fallback)" {
		t.Fatalf("formatted coordinates = %q", got)
	}
}

func TestBlueGreenBackendSnapshotLogsOnlyOnTransition(t *testing.T) {
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	reconciler := &PgBouncerAuroraReconciler{}
	base := prepareBlueGreenBackendSnapshot(observe.BlueGreenObservation{
		GreenInstance:      map[string]string{"blue-a": "green-a"},
		GreenName:          map[string]string{"blue-a": "green-a.cluster.local"},
		GreenIP:            map[string]string{"blue-a": "10.0.0.11"},
		GreenIPReachable:   map[string]bool{"blue-a": true},
		GreenEndpointPorts: map[string]int32{"blue-a": 32133},
	})
	if !reconciler.markBlueGreenBackendSnapshotChanged(key, base) {
		t.Fatal("first prepared coordinate must log")
	}
	if reconciler.markBlueGreenBackendSnapshotChanged(key, base) {
		t.Fatal("identical coordinate must not log again")
	}

	unreachable := base
	unreachable.Coordinates = append([]blueGreenBackendCoordinate(nil), base.Coordinates...)
	unreachable.Coordinates[0].IPReachable = false
	unreachable.Coordinates[0].ResolvedHost = "green-a.cluster.local"
	unreachable.Coordinates[0].Selection = "dns-fallback"
	unreachable.Coordinates[0].Fallback = "ip-unreachable:10.0.0.11:32133"
	if !reconciler.markBlueGreenBackendSnapshotChanged(key, unreachable) {
		t.Fatal("IP reachability and resolved-host transition must log")
	}
	if reconciler.markBlueGreenBackendSnapshotChanged(key, unreachable) {
		t.Fatal("stable fallback must not log on fast-mode ticks")
	}
	remapped := unreachable
	remapped.Coordinates = append([]blueGreenBackendCoordinate(nil), unreachable.Coordinates...)
	remapped.Coordinates[0].GreenInstance = "green-c"
	if !reconciler.markBlueGreenBackendSnapshotChanged(key, remapped) {
		t.Fatal("role-aware green mapping transition must log")
	}

	reconciler.forgetBlueGreenBackendSnapshot(key)
	if !reconciler.markBlueGreenBackendSnapshotChanged(key, remapped) {
		t.Fatal("coordinate reappearance after removal must log")
	}
}
