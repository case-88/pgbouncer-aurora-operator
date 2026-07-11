package control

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
		t.Fatalf("writer must be known: %+v", out.Writer)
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
		GreenName:            map[string]string{"pg-0": "pg-0-green.x.rds", "pg-1": "pg-1-green.x.rds"},
		GreenIP:              map[string]string{"pg-0": "10.0.0.42", "pg-1": "10.0.0.43"},
		GreenIPReachable:     map[string]bool{"pg-0": true, "pg-1": true},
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
	if out.BlueGreen.MetadataPolicy.Dependency != v1alpha1.RDSMetadataRequire ||
		out.BlueGreen.MetadataPolicy.Scope != v1alpha1.RDSMetadataScopeBlueGreenBackendJump {
		t.Fatalf("only the backend jump may be held: %+v", out.BlueGreen.MetadataPolicy)
	}
}

func TestBlueGreenGreenWriterReadWriteConfirmsSwitch(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		GreenWriterReadWrite: true, // condition 3: green writer opened for writes
		GreenName:            map[string]string{"pg-0": "pg-0-green.x.rds"},
		GreenIP:              map[string]string{"pg-0": "10.0.0.42"},
		GreenIPReachable:     map[string]bool{"pg-0": true},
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
		GreenName:            map[string]string{"pg-0": "pg-0-green.x.rds"},
		GreenIP:              map[string]string{"pg-0": "10.0.0.42"},
		GreenIPReachable:     map[string]bool{"pg-0": true},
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

func holdSnapshot(currentBackend string) Snapshot {
	s := trustedSnapshot(currentBackend)
	s.CurrentWriterApplyMode = contract.ApplyModePauseKillReloadHold
	return s
}

func TestBlueGreenHoldResumesWhenGreenOpensReadWrite(t *testing.T) {
	s := holdSnapshot("10.0.0.42")
	s.BlueGreen = observe.BlueGreenObservation{GreenWriterReadWrite: true}
	out := Decide(s)
	if !out.Writer.Known || out.Writer.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("green read-write must release the hold with a resume, got known=%v mode=%s",
			out.Writer.Known, out.Writer.ApplyMode)
	}
	if out.Writer.Host != "10.0.0.42" {
		t.Fatalf("resume must keep the current green backend, got %q", out.Writer.Host)
	}
}

func TestBlueGreenHoldKeepsHoldingInsideWindow(t *testing.T) {
	s := holdSnapshot("10.0.0.42")
	s.BlueGreenWindowActive = true // green not read-write yet, window still open
	out := Decide(s)
	if out.Writer.Known {
		t.Fatalf("inside the window with green not open the hold must persist (no republish), got %+v", out.Writer)
	}
}

func TestBlueGreenHoldAbortsToRealWriterWhenWindowCloses(t *testing.T) {
	s := holdSnapshot("10.0.0.42")  // currently held on a green coordinate
	s.BlueGreenWindowActive = false // window expired/closed, green never opened read-write
	out := Decide(s)
	if !out.Writer.Known {
		t.Fatalf("a closed window must release the hold, not keep holding")
	}
	if out.Writer.Host != "pg-0.x.rds" {
		t.Fatalf("abort must re-point to the real trusted writer, got %q", out.Writer.Host)
	}
	if out.Writer.ApplyMode != contract.ApplyModePauseKillReloadResume {
		t.Fatalf("abort must resume (not stay paused), got %s", out.Writer.ApplyMode)
	}
}

func TestBlueGreenHoldAbortResumesInPlaceWhenUntrusted(t *testing.T) {
	s := holdSnapshot("10.0.0.42")
	s.BlueGreenWindowActive = false
	s.DiscoveryTrusted = false // no trusted writer to re-point to
	out := Decide(s)
	if !out.Writer.Known || out.Writer.ApplyMode != contract.ApplyModeResume {
		t.Fatalf("untrusted abort must still resume in place, got known=%v mode=%s",
			out.Writer.Known, out.Writer.ApplyMode)
	}
	if out.Writer.Host != "10.0.0.42" {
		t.Fatalf("in-place resume must keep the current backend, got %q", out.Writer.Host)
	}
}

func TestBlueGreenWriterJumpUsesSoftDrainWhenSet(t *testing.T) {
	snapshot := trustedSnapshot("pg-0.x.rds")
	snapshot.AgentTuning = AgentTuning{SoftDrainMillis: 30000}
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
		GreenName:            map[string]string{"pg-0": "pg-0-green.x.rds"},
		GreenIP:              map[string]string{"pg-0": "10.0.0.42"},
		GreenIPReachable:     map[string]bool{"pg-0": true},
	}
	out := Decide(snapshot)
	if out.Writer.ApplyMode != contract.ApplyModePauseKillReloadHold {
		t.Fatalf("writer jump must still hold until green opens, got %s", out.Writer.ApplyMode)
	}
	if out.Writer.DrainMillis != 30000 {
		t.Fatalf("writer green jump must drain with the soft drain, got %d", out.Writer.DrainMillis)
	}
}

func readerInstance(name, endpoint string, port int32) domain.InstancePlan {
	return domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: name, Endpoint: endpoint, Port: port}}
}

func TestReaderBlueGreenJumpUsesSoftDrainEvenInsideWindow(t *testing.T) {
	sw := BlueGreenSwitch{Confirmed: true, Targets: map[string]GreenTarget{
		"pg-1": {IP: "10.0.0.43", IPReachable: true, Name: "pg-1-green.x.rds"}}}
	slot := DecideReaderBackend(readerInstance("pg-1", "pg-1.x.rds", 5432), sw,
		AgentTuning{SoftDrainMillis: 30000}, true /* windowActive */, "pg-1.x.rds")
	if slot.Host != "10.0.0.43" {
		t.Fatalf("reader must jump to green, got %q", slot.Host)
	}
	if slot.ApplyMode != contract.ApplyModePauseKillReloadResume {
		t.Fatalf("reader green jump with soft drain must pause-kill even inside the window, got %s", slot.ApplyMode)
	}
	if slot.DrainMillis != 30000 {
		t.Fatalf("reader green jump must use the soft drain, got %d", slot.DrainMillis)
	}
}

func TestReaderBlueGreenJumpWithoutSoftDrainStaysReloadInsideWindow(t *testing.T) {
	sw := BlueGreenSwitch{Confirmed: true, Targets: map[string]GreenTarget{
		"pg-1": {IP: "10.0.0.43", IPReachable: true, Name: "pg-1-green.x.rds"}}}
	slot := DecideReaderBackend(readerInstance("pg-1", "pg-1.x.rds", 5432), sw,
		AgentTuning{}, true /* windowActive */, "pg-1.x.rds")
	if slot.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("without soft drain an in-window reader jump stays a plain reload, got %s", slot.ApplyMode)
	}
}

// The ridge (능선) freeze, tested directly: once the coordinate is the green IP,
// a transient IP-probe miss must not resolve back to the green DNS name.
func TestResolveGreenCoordinateRidgeModel(t *testing.T) {
	const name = "pg-1-green.x.rds"
	// Before the jump: prefer the IP when it answered a probe this pass.
	if h, _ := ResolveGreenCoordinate(GreenTarget{IP: "10.0.0.43", IPReachable: true, Name: name}, "pg-1.x.rds"); h != "10.0.0.43" {
		t.Fatalf("reachable IP must be preferred before the jump, got %q", h)
	}
	// Before the jump: fall back to the green name when the IP is unreachable.
	if h, _ := ResolveGreenCoordinate(GreenTarget{IP: "10.0.0.43", IPReachable: false, Name: name}, "pg-1.x.rds"); h != name {
		t.Fatalf("unreachable IP before the jump must fall back to the name, got %q", h)
	}
	// After the jump (currentHost is the green IP): freeze on the IP even when
	// this pass's probe missed — never flap back to the green name (part-1
	// crossed; recovery is the part-2 canonical settle, decided elsewhere).
	if h, _ := ResolveGreenCoordinate(GreenTarget{IP: "10.0.0.43", IPReachable: false, Name: name}, "10.0.0.43"); h != "10.0.0.43" {
		t.Fatalf("frozen on the green IP must not flap to the name, got %q", h)
	}
	// No IP discovered yet: the green name is the only coordinate.
	if h, _ := ResolveGreenCoordinate(GreenTarget{Name: name}, "pg-1.x.rds"); h != name {
		t.Fatalf("with no IP the green name is the coordinate, got %q", h)
	}
	// The green port is carried through the resolution.
	if _, p := ResolveGreenCoordinate(GreenTarget{IP: "10.0.0.43", IPReachable: true, Name: name, Port: 32133}, ""); p != 32133 {
		t.Fatalf("green port must be carried, got %d", p)
	}
}

// The flap regression at the consumer: a reader already on the green IP holds
// there when this pass's IP probe reports unreachable — no backend change, so a
// plain reload (no re-pause), never a jump to the green DNS name.
func TestReaderFrozenOnGreenIPDoesNotFlapToName(t *testing.T) {
	sw := BlueGreenSwitch{Confirmed: true, Targets: map[string]GreenTarget{
		"pg-1": {IP: "10.0.0.43", IPReachable: false, Name: "pg-1-green.x.rds"}}}
	slot := DecideReaderBackend(readerInstance("pg-1", "pg-1.x.rds", 5432), sw,
		AgentTuning{}, true /* windowActive */, "10.0.0.43" /* already on the green IP */)
	if slot.Host != "10.0.0.43" {
		t.Fatalf("frozen reader must stay on the green IP, not flap to the name, got %q", slot.Host)
	}
	if slot.ApplyMode != contract.ApplyModeReload {
		t.Fatalf("no coordinate change means a plain reload (no re-pause), got %s", slot.ApplyMode)
	}
}
