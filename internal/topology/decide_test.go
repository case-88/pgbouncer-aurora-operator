package topology

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func trustedSnapshot(currentBackend string) Snapshot {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Name = "pg"
	return Snapshot{
		Input: Input{
			Resource:         resource,
			DiscoveryTrusted: true,
			Discovered: []domain.InstanceObservation{
				{Name: "pg-0", Endpoint: "pg-0.x.rds", Port: 5432, Role: v1alpha1.RoleWriter},
				{Name: "pg-1", Endpoint: "pg-1.x.rds", Port: 5432, Role: v1alpha1.RoleReader},
			},
			Health: map[string]domain.HealthStatus{},
			Now:    metav1.Now(),
		},
		CurrentWriterBackendHost: currentBackend,
	}
}

func TestWriterTargetFollowsTrustedWriterEndpoint(t *testing.T) {
	out := Decide(trustedSnapshot(""))
	if !out.Writer.Known {
		t.Fatalf("fixed writer must be known: %+v", out.Writer)
	}
	if out.Writer.Host != "pg-0.x.rds" || out.Writer.Port != 5432 {
		t.Fatalf("backend = %s:%d", out.Writer.Host, out.Writer.Port)
	}
	if out.Writer.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("first publish/same host must be plain reload, got %s", out.Writer.ApplyMode)
	}
}

func TestWriterTargetSwitchEscalatesToPauseKill(t *testing.T) {
	out := Decide(trustedSnapshot("pg-1.x.rds"))
	if out.Writer.ApplyMode != contract.ApplyModePauseKillReloadResume {
		t.Fatalf("host change must pause+kill, got %s", out.Writer.ApplyMode)
	}
}

func TestWriterTargetUnknownWhenUntrusted(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.DiscoveryTrusted = false
	out := Decide(snapshot)
	if out.Writer.Known {
		t.Fatalf("untrusted discovery must keep the last published config")
	}
}

func TestWriterTargetUnknownWhenWriterAmbiguous(t *testing.T) {
	snapshot := trustedSnapshot("")
	snapshot.Discovered[1].Role = v1alpha1.RoleWriter
	out := Decide(snapshot)
	if out.Writer.Known {
		t.Fatalf("two writers must not name a backend")
	}
}

func TestBlueGreenNotConfirmedWithoutPriorKnowledge(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		BlueWriterFailing:  true,
		BlueReadersFailing: true,
		GreenWriterProbeOK: true,
	}
	out := Decide(snapshot)
	if out.BlueGreen.Confirmed {
		t.Fatalf("switch must not confirm without a known blue/green deployment")
	}
}

func TestBlueGreenOldEngineDetectorRequiresSimultaneousBlueOutage(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:    true,
		BlueWriterFailing:  true,
		BlueReadersFailing: false, // sequential failure = ordinary failover
		GreenWriterProbeOK: true,
	}
	out := Decide(snapshot)
	if out.BlueGreen.Confirmed {
		t.Fatalf("sequential blue failure must not confirm a switchover")
	}
}

func TestBlueGreenConfirmedSwitchMovesWriterToGreenCoordinate(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
		GreenEndpoints:       map[string]string{"pg-0": "10.0.0.42", "pg-1": "10.0.0.43"},
	}
	out := Decide(snapshot)
	if !out.BlueGreen.Confirmed {
		t.Fatalf("metadata-reported switchover must confirm")
	}
	if out.Writer.Host != "10.0.0.42" {
		t.Fatalf("writer must jump to green coordinate, got %q", out.Writer.Host)
	}
	if out.Writer.ApplyMode != contract.ApplyModePauseKillReloadHold {
		t.Fatalf("switch must hold paused until the resume gate, got %s", out.Writer.ApplyMode)
	}
}

func TestBlueGreenConfirmedWithoutCoordinatesKeepsFailoverWriter(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
	}
	out := Decide(snapshot)
	if !out.BlueGreen.Confirmed {
		t.Fatalf("switch should still be reported as confirmed")
	}
	if out.Writer.Host != "pg-0.x.rds" {
		t.Fatalf("without coordinates the failover decision must stand, got %q", out.Writer.Host)
	}
}

func TestBlueGreenGreenWriterReadWriteConfirmsSwitch(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		GreenWriterReadWrite: true, // condition 3: green writer opened for writes
		GreenEndpoints:       map[string]string{"pg-0": "10.0.0.42"},
	}
	if out := Decide(snapshot); !out.BlueGreen.Confirmed {
		t.Fatalf("green writer opening read-write must confirm the switch: %+v", out.BlueGreen)
	}
}

func TestBlueGreenSwitchCarriesGreenPortToWriter(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
		GreenEndpoints:       map[string]string{"pg-0": "10.0.0.42"},
		GreenEndpointPorts:   map[string]int32{"pg-0": 32133}, // green listens on a non-default port
	}
	out := Decide(snapshot)
	if !out.BlueGreen.Confirmed {
		t.Fatalf("switch must confirm")
	}
	if out.Writer.Host != "10.0.0.42" || out.Writer.Port != 32133 {
		t.Fatalf("writer must jump to the green host AND its green port, got %s:%d",
			out.Writer.Host, out.Writer.Port)
	}
}
