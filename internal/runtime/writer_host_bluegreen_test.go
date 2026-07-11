package runtime

import (
	"context"
	"net"
	"testing"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// twoTierMonitor scripts ProbeGreen by endpoint kind: a name endpoint (tier 1)
// returns the configured member probe; an IP endpoint (tier 2) returns whether
// the IP is directly reachable.
type twoTierMonitor struct {
	nameProbe   map[string]domain.GreenProbe
	ipReachable bool
}

func (m twoTierMonitor) Check(context.Context, *v1alpha1.PgBouncerAurora, []domain.InstanceObservation) (map[string]domain.HealthStatus, error) {
	return nil, nil
}

func (m twoTierMonitor) ProbeSwitchoverMetadata(context.Context, *v1alpha1.PgBouncerAurora, string, int32) (observe.SwitchoverProbe, error) {
	return observe.SwitchoverProbe{}, nil
}

func (m twoTierMonitor) ProbeGreen(_ context.Context, _ *v1alpha1.PgBouncerAurora, instances []domain.InstanceObservation) map[string]domain.GreenProbe {
	out := map[string]domain.GreenProbe{}
	for _, inst := range instances {
		if net.ParseIP(inst.Endpoint) != nil {
			out[inst.Name] = domain.GreenProbe{Reachable: m.ipReachable}
		} else {
			out[inst.Name] = m.nameProbe[inst.Name]
		}
	}
	return out
}

// obsBG runs the observe-layer blue/green derivation the pump feeds to topology,
// from a controller observation snapshot the tests already build.
func obsBG(cache *observe.BlueGreenCache, resource *v1alpha1.PgBouncerAurora, obs observation) observe.BlueGreenObservation {
	return (&observe.Observer{BlueGreenCache: cache}).BlueGreenObservation(resource, obs.discovery, obs.health, obs.greenProbes, obs.switchover, obs.monitorRan)
}

func TestProbeGreenMembersReportsIPReachability(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:   observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		GreenMembers: []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"

	nameProbe := map[string]domain.GreenProbe{
		"pg-0-green": {Reachable: true, ReadWrite: true, Address: "10.0.0.42", Port: 5432},
	}

	// IP directly reachable -> Address kept AND marked reachable.
	rOK := &observe.Observer{BlueGreenCache: cache, Monitor: twoTierMonitor{nameProbe: nameProbe, ipReachable: true}}
	if got := rOK.ProbeGreenMembers(context.Background(), resource)["pg-0-green"]; got.Address != "10.0.0.42" || !got.IPReachable {
		t.Fatalf("a reachable IP must be kept and marked reachable: %+v", got)
	}

	// IP not directly reachable -> Address is NEVER dropped here (observe only
	// detects); IPReachable is false and write-readiness is preserved. The
	// coordinate fallback is topology's call (ResolveGreenCoordinate), not observe's.
	rBad := &observe.Observer{BlueGreenCache: cache, Monitor: twoTierMonitor{nameProbe: nameProbe, ipReachable: false}}
	got := rBad.ProbeGreenMembers(context.Background(), resource)["pg-0-green"]
	if got.Address != "10.0.0.42" {
		t.Fatalf("observe must not drop the Address; topology owns the fallback: %+v", got)
	}
	if got.IPReachable {
		t.Fatalf("an unreachable IP must be reported not reachable: %+v", got)
	}
	if !got.ReadWrite {
		t.Fatalf("the endpoint probe's write-readiness must survive the IP check: %+v", got)
	}
}

func TestBlueGreenObservationDerivesProbeSignals(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green", "pg-1": "pg-1-green"},
		GreenMembers:        []string{"pg-0-green", "pg-1-green", "pg-2-green"}, // pg-2-green is unmapped
	})

	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
	resource.Spec.Discovery.Port = 5432

	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
			{Name: "pg-1", Role: domain.RoleReader},
		}},
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: false}, // blue writer down
			"pg-1": {Healthy: false}, // blue reader down -> coordinated outage
		},
		monitorRan: true,
		greenProbes: map[string]domain.GreenProbe{
			"pg-0-green": {Reachable: true, ReadWrite: true, Address: "10.0.0.42", Port: 5432, IPReachable: true},
			"pg-2-green": {Reachable: true, Address: "10.0.0.99", Port: 5432},
			// pg-1-green intentionally unprobed -> name-only, no IP
		},
	}

	got := obsBG(cache, resource, obs)

	if !got.GreenWriterProbeOK || !got.GreenWriterReadWrite {
		t.Fatalf("green writer signals must reflect the probe: %+v", got)
	}
	if !got.BlueWriterFailing || !got.BlueReadersFailing {
		t.Fatalf("coordinated blue outage must be reported: %+v", got)
	}
	// observe exposes raw signals; topology resolves the coordinate. The mapped
	// writer exposes its probed VPC IP (marked reachable); the unprobed reader
	// exposes only the green endpoint name, with no IP.
	if got.GreenIP["pg-0"] != "10.0.0.42" || !got.GreenIPReachable["pg-0"] {
		t.Fatalf("probed writer must expose its reachable IP: ip=%q reachable=%v",
			got.GreenIP["pg-0"], got.GreenIPReachable["pg-0"])
	}
	if got.GreenName["pg-1"] != "pg-1-green.x.rds" {
		t.Fatalf("unprobed reader must expose the endpoint name: %q", got.GreenName["pg-1"])
	}
	if got.GreenIP["pg-1"] != "" {
		t.Fatalf("unprobed reader has no IP to expose: %q", got.GreenIP["pg-1"])
	}
}

func TestBlueGreenObservationStaleUnhealthyHealthDoesNotAssertBlueOutage(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green", "pg-1": "pg-1-green"},
		GreenMembers:        []string{"pg-0-green", "pg-1-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
			{Name: "pg-1", Role: domain.RoleReader},
		}},
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: false},
			"pg-1": {Healthy: false},
		},
		monitorRan: false,
	}
	got := obsBG(cache, resource, obs)
	if got.BlueWriterFailing || got.BlueReadersFailing {
		t.Fatalf("cached unhealthy health must not assert a fresh blue outage: %+v", got)
	}
}

func TestBlueGreenObservationColdHealthDoesNotConfirmSwitch(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"

	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
			{Name: "pg-1", Role: domain.RoleReader},
		}},
		health: map[string]domain.HealthStatus{}, // cold: nothing probed yet
	}
	got := obsBG(cache, resource, obs)
	if got.BlueWriterFailing || got.BlueReadersFailing {
		t.Fatalf("a cold health map is not evidence of failure and must not affirm a switch: %+v", got)
	}
}

func TestBlueGreenObservationUntrustedDiscoveryDoesNotConfirmSwitch(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"

	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: false, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
			{Name: "pg-1", Role: domain.RoleReader},
		}},
		health: map[string]domain.HealthStatus{"pg-0": {Healthy: false}, "pg-1": {Healthy: false}},
	}
	got := obsBG(cache, resource, obs)
	if got.BlueWriterFailing || got.BlueReadersFailing {
		t.Fatalf("untrusted topology must not affirm a switch even if health looks bad: %+v", got)
	}
}

func TestBlueGreenObservationBlueWriterWriteLocked(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "pg-0",
		ReadOnly:      false,
		ReadOnlyKnown: true,
		Healthy:       true,
	}}

	base := func(readOnly bool) observation {
		return observation{
			discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
				{Name: "pg-0", Role: domain.RoleWriter},
			}},
			health:     map[string]domain.HealthStatus{"pg-0": {Healthy: true, ReadOnly: readOnly, ReadOnlyKnown: true}},
			monitorRan: true,
		}
	}

	if got := obsBG(cache, resource, base(true)); !got.BlueWriterWriteLocked {
		t.Fatalf("a writable-to-read-only edge must set the write-lock signal: %+v", got)
	}
	resource.Status.Instances[0].ReadOnly = true
	if got := obsBG(cache, resource, base(true)); got.BlueWriterWriteLocked {
		t.Fatalf("an already read-only writer must not reopen the edge: %+v", got)
	}
	resource.Status.Instances = nil
	if got := obsBG(cache, resource, base(true)); got.BlueWriterWriteLocked {
		t.Fatalf("without prior state the edge is unknown: %+v", got)
	}
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "pg-0",
		ReadOnly:      false,
		ReadOnlyKnown: false,
		Healthy:       true,
	}}
	if got := obsBG(cache, resource, base(true)); got.BlueWriterWriteLocked {
		t.Fatalf("an old status without a known read_only observation must not open the edge: %+v", got)
	}
}

func TestBlueGreenObservationDoesNotUseCachedReadOnlyForWriteLock(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "pg-0",
		ReadOnly:      false,
		ReadOnlyKnown: true,
		Healthy:       true,
	}}
	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Role: domain.RoleWriter}}},
		health: map[string]domain.HealthStatus{
			"pg-0": {Healthy: true, ReadOnly: true, ReadOnlyKnown: true},
		},
		monitorRan: false,
	}
	if got := obsBG(cache, resource, obs); got.BlueWriterWriteLocked {
		t.Fatalf("cached read_only must not open the write-lock edge: %+v", got)
	}
}

func TestBlueGreenObservationIgnoresDeletingDeployment(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "DELETING"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	obs := observation{
		discovery:  domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Role: domain.RoleWriter}}},
		health:     map[string]domain.HealthStatus{"pg-0": {Healthy: true, ReadOnly: true, ReadOnlyKnown: true}},
		monitorRan: true,
	}
	got := obsBG(cache, resource, obs)
	if got.DeploymentKnown || got.BlueWriterWriteLocked || got.GreenWriterProbeOK {
		t.Fatalf("deleting deployment must not feed blue/green observation: %+v", got)
	}
}

func TestBlueGreenObservationSource0StartsSwitchover(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"}, // describe cache: not yet in progress
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"

	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
		}},
		// Source 0 saw the TARGET row go in-progress before the RDS describe cache did.
		switchover: observe.SwitchoverSignal{Queried: true, Capable: true, OK: true, InProgress: true},
	}
	got := obsBG(cache, resource, obs)
	if !got.Source0Usable || !got.SwitchoverInProgress {
		t.Fatalf("source 0 in-progress must confirm the switchover even before the describe cache: %+v", got)
	}
}

func TestBlueGreenObservationCarriesUsableSource0WithoutSwitch(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Status.Instances = []v1alpha1.InstanceStatus{{
		InstanceName:  "pg-0",
		ReadOnly:      false,
		ReadOnlyKnown: true,
	}}
	got := obsBG(cache, resource, observation{
		discovery:  domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Role: domain.RoleWriter}}},
		health:     map[string]domain.HealthStatus{"pg-0": {Healthy: true, ReadOnly: true, ReadOnlyKnown: true}},
		monitorRan: true,
		switchover: observe.SwitchoverSignal{Queried: true, Capable: true, OK: true},
	})
	if !got.Source0Usable || got.SwitchoverInProgress {
		t.Fatalf("source0 response should be usable without confirming a switch: %+v", got)
	}
}

func TestBlueGreenObservationRequiresSource0Execution(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	got := obsBG(cache, resource, observation{
		discovery:  domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Role: domain.RoleWriter}}},
		switchover: observe.SwitchoverSignal{Capable: true, OK: true},
	})
	if got.Source0Usable {
		t.Fatalf("source0 must not be usable unless the function was actually queried: %+v", got)
	}
}

func TestBlueGreenRefreshFailureDoesNotPromoteStaleSwitchover(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "SWITCHOVER_IN_PROGRESS"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	cache.MarkRefreshFailed("bg-cluster")
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"
	obs := observation{discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{{Name: "pg-0", Role: domain.RoleWriter}}}}
	got := obsBG(cache, resource, obs)
	if got.SwitchoverInProgress {
		t.Fatalf("failed refresh must fence stale in-progress status: %+v", got)
	}
}

func TestBlueGreenObservationHealthyBlueReadersAreNotFailing(t *testing.T) {
	cache := observe.NewBlueGreenCache()
	cache.Set("bg-cluster", observe.BlueGreenState{
		Deployment:          observe.BlueGreenDeploymentMetadata{Status: "AVAILABLE"},
		PairsByBlueInstance: map[string]string{"pg-0": "pg-0-green"},
		GreenMembers:        []string{"pg-0-green"},
	})
	resource := sampleResource()
	resource.Spec.Discovery.ClusterName = "bg-cluster"
	resource.Spec.Discovery.DomainName = "x.rds"

	obs := observation{
		discovery: domain.DiscoveryResult{Trusted: true, Instances: []domain.InstanceObservation{
			{Name: "pg-0", Role: domain.RoleWriter},
			{Name: "pg-1", Role: domain.RoleReader},
		}},
		health: map[string]domain.HealthStatus{"pg-0": {Healthy: false}, "pg-1": {Healthy: true}},
	}
	got := obsBG(cache, resource, obs)
	if got.BlueReadersFailing {
		t.Fatalf("a healthy blue reader means the outage is not coordinated: %+v", got)
	}
}
