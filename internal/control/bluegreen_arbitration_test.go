package control

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func arbitrationSnapshot(writer string, current string) Snapshot {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"blue-0"}
	now := metav1.Now()
	return Snapshot{
		Input: Input{
			Resource:         resource,
			DiscoveryTrusted: true,
			Discovered: []domain.InstanceObservation{
				{Name: writer, Endpoint: writer + ".rds", Role: domain.RoleWriter},
				{Name: "blue-1", Endpoint: "blue-1.rds", Role: domain.RoleReader},
			},
			Now: now,
		},
		CurrentWriterBackendHost: current,
	}
}

func TestCoordinatedOutageOpensSuspicionWhenWriterIdentityIsStable(t *testing.T) {
	snapshot := arbitrationSnapshot("blue-0", "blue-0.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		BlueWriterFailing:    true,
		BlueReadersFailing:   true,
		GreenWriterProbeOK:   true,
		GreenWriterReadWrite: false,
	}
	out := Decide(snapshot)
	if out.FailoverOwned {
		t.Fatalf("stable blue writer must not hand ownership to failover: %+v", out)
	}
	if out.BlueGreen.Confirmed || !out.BlueGreen.Suspected {
		t.Fatalf("coordinated outage must open suspicion, not confirm: %+v", out.BlueGreen)
	}
	if out.BlueGreen.MetadataPolicy.Dependency != v1alpha1.RDSMetadataPrefer ||
		out.BlueGreen.MetadataPolicy.Scope != v1alpha1.RDSMetadataScopeBlueGreenSource1 {
		t.Fatalf("source 1 evidence must remain Prefer and scoped: %+v", out.BlueGreen.MetadataPolicy)
	}
}

func TestCoordinatedOutageWithWriterChangeBelongsToFailover(t *testing.T) {
	snapshot := arbitrationSnapshot("green-0", "blue-0.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:    true,
		BlueWriterFailing:  true,
		BlueReadersFailing: true,
		GreenWriterProbeOK: true,
	}
	out := Decide(snapshot)
	if !out.FailoverOwned {
		t.Fatalf("trusted writer change must hand ownership to failover: %+v", out)
	}
	if out.BlueGreen.Confirmed || out.BlueGreen.Suspected {
		t.Fatalf("failover must veto the ambiguous blue/green fallback: %+v", out.BlueGreen)
	}
	if out.Writer.Host != "green-0.rds" || out.Writer.ApplyMode != contract.ApplyModePauseKillReloadResume {
		t.Fatalf("failover writer target must win: %+v", out.Writer)
	}
}

func TestExplicitSource0StillOwnsAgainstWriterChange(t *testing.T) {
	snapshot := arbitrationSnapshot("green-0", "blue-0.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
		GreenName:            map[string]string{"green-0": "green-0-green.rds"},
		GreenIP:              map[string]string{"green-0": "10.0.0.42"},
		GreenIPReachable:     map[string]bool{"green-0": true},
	}
	out := Decide(snapshot)
	if out.FailoverOwned || !out.BlueGreen.Confirmed {
		t.Fatalf("explicit source0 must keep blue/green ownership: %+v", out)
	}
	if out.Writer.Host != "10.0.0.42" || out.Writer.ApplyMode != contract.ApplyModePauseKillReloadHold {
		t.Fatalf("source0 green target must override failover target: %+v", out.Writer)
	}
}

func TestUnexpectedWriterDoesNotUseSingleGreenTargetFallback(t *testing.T) {
	snapshot := arbitrationSnapshot("unexpected-0", "blue-0.rds")
	snapshot.BlueGreen = observe.BlueGreenObservation{
		DeploymentKnown:      true,
		SwitchoverInProgress: true,
		GreenName:            map[string]string{"blue-0": "blue-0-green.rds"},
		GreenIP:              map[string]string{"blue-0": "10.0.0.42"},
		GreenIPReachable:     map[string]bool{"blue-0": true},
	}
	out := Decide(snapshot)
	if out.Writer.Host != "unexpected-0.rds" {
		t.Fatalf("unmatched trusted writer must not be sent to the sole green target: %+v", out.Writer)
	}
}

func TestFailedSwitchoverClosesWindowImmediately(t *testing.T) {
	now := metav1.Now()
	expires := metav1.NewTime(now.Add(time.Minute))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.BlueGreenWindow = v1alpha1.BlueGreenWindowStatus{ExpiresAt: &expires}
	decision := Decision{FailoverOwned: true, Writer: WriterTarget{Known: true, Host: "blue-0.rds"}}
	actions := DecideSwitchActions(resource, ConductInput{
		Decision:  decision,
		BlueGreen: observe.BlueGreenObservation{SwitchoverFailed: true},
	}, SwitchObservation{SwitchFailed: true}, now)
	if !actions.WindowChanged || actions.NextBlueGreenWindow.ExpiresAt != nil {
		t.Fatalf("failed switchover must close the window immediately: %+v", actions)
	}
	if actions.WindowLog == "" {
		t.Fatalf("failed switchover should explain the ownership handoff")
	}
}

func TestSuspectedWindowDoesNotSuppressFailover(t *testing.T) {
	now := metav1.Now()
	expires := metav1.NewTime(now.Add(time.Minute))
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.BlueGreenWindow = v1alpha1.BlueGreenWindowStatus{Suspected: true, ExpiresAt: &expires}
	decision := Decision{FailoverOwned: true, Writer: WriterTarget{Known: true, Host: "new.rds"}}
	actions := DecideSwitchActions(resource, ConductInput{Decision: decision}, SwitchObservation{}, now)
	if actions.NextBlueGreenWindow.ExpiresAt != nil {
		t.Fatalf("failover must clear a suspected window instead of waiting for expiry: %+v", actions)
	}
}
