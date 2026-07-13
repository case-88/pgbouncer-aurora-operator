// The single assembly point for one reconcile pass's facts. Only this
// package builds Snapshot; control never receives hand-copied fields.
// Adding a Snapshot field and filling it here is one and the same batch.
package observe

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// SQLDiscoverer, HostMonitor, and RDSObserver are the injected external
// observation sources. Fakes satisfy them in tests; the real
// implementations live in sql.go, monitor.go, and rds.go.
type SQLDiscoverer interface {
	Discover(ctx context.Context, cr *v1alpha1.PgBouncerAurora) DiscoveryObservation
}

// HostMonitor checks the given instance endpoints directly.
type HostMonitor interface {
	Check(ctx context.Context, cr *v1alpha1.PgBouncerAurora, endpoints map[string]string, port int32) MonitorObservation
}

// RDSObserver reads the RDS control-plane view.
type RDSObserver interface {
	Observe(ctx context.Context, cr *v1alpha1.PgBouncerAurora) RDSObservation
}

// Observer is the one assembler of Snapshot. Every source it needs is a
// field here — adding a Snapshot field means wiring its producer here in
// the same batch (invariant 10 of the plan).
type Observer struct {
	Client client.Client
	SQL    SQLDiscoverer
	Hosts  HostMonitor
	RDS    RDSObserver
	Now    func() time.Time
	// DiscoveryInterval is stamped onto every Snapshot (see the field there).
	DiscoveryInterval time.Duration
}

// Observe collects every fact for one pass. Reads only; failures land in
// the snapshot as facts (invariant 9), never abort the pass.
func (o Observer) Observe(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (Snapshot, error) {
	s := Snapshot{Now: o.Now(), Resource: cr, DiscoveryInterval: o.DiscoveryInterval}
	// The RDS control plane is independent of the SQL->monitor chain, so
	// it observes concurrently: a granted (bounded, seconds-long) describe
	// batch overlaps the SQL dial instead of extending the pass by its
	// full duration.
	rdsDone := make(chan RDSObservation, 1)
	if o.RDS != nil {
		go func() { rdsDone <- o.RDS.Observe(ctx, cr) }()
	}
	if o.SQL != nil {
		s.Discovery = o.SQL.Discover(ctx, cr)
	}
	// RDS is awaited BEFORE the monitor so its instance endpoints can
	// supplement the probe set: when SQL discovery failed, the RDS-reported
	// writer and readers would otherwise never be directly checked, and
	// control would publish them unconfirmed (codex P1-4). The RDS call
	// still overlapped the SQL dial, so the pass pays max, not sum.
	if o.RDS != nil {
		s.RDS = <-rdsDone
	}
	if o.Hosts != nil {
		endpoints, port := monitorEndpoints(&s)
		s.Monitor = o.Hosts.Check(ctx, cr, endpoints, port)
	}
	// Green probing is gated by a fact (green coordinates are known — from
	// this pass's fresh RDS view or the durable record in status), never by
	// a phase. The two-step keeps the IP honest: the name dial discovers
	// the IP, a direct IP dial verifies it.
	if o.Hosts != nil {
		o.probeGreen(ctx, cr, &s)
	}
	if o.Client != nil {
		// Kubernetes read failures are facts, not aborts (invariant 9): the
		// error lands on the observation and control holds unsafe mutations.
		var err error
		if s.Workloads, err = o.readWorkloads(ctx, cr); err != nil {
			s.Workloads.Err = err.Error()
		}
		if s.Published, err = o.readPublished(ctx, cr); err != nil {
			s.Published.Err = err.Error()
		}
	}
	return s, nil
}

// monitorEndpoints is the set of instances to probe directly: SQL
// discovery's endpoints, supplemented with any RDS instance endpoints SQL
// did not report (so an SQL failure does not leave the RDS-reported
// topology unchecked — codex P1-4).
func monitorEndpoints(s *Snapshot) (map[string]string, int32) {
	endpoints := map[string]string{}
	for name, endpoint := range s.Discovery.Endpoints {
		endpoints[name] = endpoint
	}
	port := s.Discovery.Port
	if s.RDS.Outcome == RDSOutcomeSuccess {
		for name, instance := range s.RDS.Instances {
			if instance.Endpoint == "" {
				continue
			}
			if _, ok := endpoints[name]; !ok {
				endpoints[name] = instance.Endpoint
				if port == 0 && instance.Port > 0 {
					port = instance.Port
				}
			}
		}
	}
	return endpoints, port
}

// greenEndpoints resolves the green instances to probe: the fresh RDS view
// when this pass has one, otherwise the durable green coordinates recorded
// in status. The latter is what lets source 2 be probed EVERY pass (at the
// fast tick) and survive a restart, without caching an RDS result as the
// current topology (codex P1-2).
func greenEndpoints(cr *v1alpha1.PgBouncerAurora, s *Snapshot) (map[string]string, int32) {
	endpoints := map[string]string{}
	port := int32(0)
	for name, instance := range s.RDS.BlueGreen.GreenInstances {
		if instance.Endpoint == "" {
			continue
		}
		endpoints[name] = instance.Endpoint
		if instance.Port > 0 {
			port = instance.Port
		}
	}
	if len(endpoints) > 0 {
		return endpoints, port
	}
	for _, instance := range cr.Status.BlueGreen.Green {
		if instance.Endpoint == "" {
			continue
		}
		endpoints[instance.Name] = instance.Endpoint
		if instance.Port > 0 {
			port = instance.Port
		}
	}
	return endpoints, port
}

// probeGreen checks the green instances by name, then re-dials each
// discovered IP directly to verify it as a coordinate, and merges the
// results into the monitor facts.
func (o Observer) probeGreen(ctx context.Context, cr *v1alpha1.PgBouncerAurora, s *Snapshot) {
	endpoints, port := greenEndpoints(cr, s)
	if len(endpoints) == 0 {
		return
	}
	byName := o.Hosts.Check(ctx, cr, endpoints, port)

	verify := map[string]string{}
	for name := range endpoints {
		if check, ok := byName.Hosts[name]; ok && check.Address != "" {
			verify[name] = check.Address
		}
	}
	var byIP MonitorObservation
	if len(verify) > 0 {
		byIP = o.Hosts.Check(ctx, cr, verify, port)
	}

	if s.Monitor.Hosts == nil {
		s.Monitor.Hosts = map[string]HostCheck{}
	}
	for name := range endpoints {
		check, ok := byName.Hosts[name]
		if !ok {
			continue
		}
		if ip, ok := byIP.Hosts[name]; ok {
			check.AddressVerified = ip.Reachable
		}
		s.Monitor.Hosts[name] = check
	}
}

// Snapshot is everything one pass observed. Facts only — no judgment.
// Failures are facts too: a failed source arrives as its zero value plus
// an error string, never as a skipped control call.
type Snapshot struct {
	Now      time.Time
	Resource *v1alpha1.PgBouncerAurora
	// DiscoveryInterval is the operator's steady observation cadence
	// (--discovery-interval, common to every CR) — carried as a fact so
	// control stays a pure function of the snapshot. Zero means default.
	DiscoveryInterval time.Duration

	Discovery DiscoveryObservation
	Monitor   MonitorObservation
	RDS       RDSObservation
	Workloads WorkloadObservation
	Published PublishedObservation
}

// DiscoveryObservation is the SQL discovery result: what one server said
// the topology is, plus who answered (a first success is never promoted
// to absolute truth without the answering identity).
type DiscoveryObservation struct {
	Ran bool
	Err string
	// Endpoint is the address discovery connected to; ServerIdentity is
	// the answering server's self-reported identity.
	Endpoint       string
	ServerIdentity string
	Writer         string
	Readers        []string
	// Endpoints maps instance names to their connectable endpoints, and
	// Port is the backend port — control builds desired hosts from these,
	// never from bare instance names.
	Endpoints map[string]string
	Port      int32
	// Switchover is the source-0 read from the same answering server.
	Switchover SwitchoverCheck
}

// SwitchoverCheck is source 0: the blue/green fast-switchover metadata
// function. Capable is false when the function does not exist on this
// Aurora version (a to_regproc existence check, never a version branch).
// Status carries the role=TARGET record's status; empty means no row,
// not capable, or not checked — an abstaining source, never a claim.
type SwitchoverCheck struct {
	Checked bool
	Capable bool
	Status  string
	Err     string
}

// MonitorObservation is the per-host direct check result.
type MonitorObservation struct {
	Ran   bool
	Hosts map[string]HostCheck
}

// HostCheck is one host's health facts.
type HostCheck struct {
	Reachable     bool
	ReadOnly      bool
	InRecovery    bool
	Identity      string
	LatencyMillis int64
	Err           string
	// Address is the server's own IP (host(inet_server_addr())) — the
	// green switch coordinate. AddressVerified means a second dial went
	// straight to that IP and answered: only then is the IP trusted as a
	// coordinate (two-step monitor, plan 7.6).
	Address         string
	AddressVerified bool
}

// RDS observation outcomes (plan section 5.1).
const (
	RDSOutcomeSuccess = "Success"
	RDSOutcomeBusy    = "Busy"
	RDSOutcomeSkipped = "Skipped"
	RDSOutcomeTimeout = "Timeout"
	RDSOutcomeFailed  = "Failed"
)

// RDSObservation is the RDS API view of the cluster. Outcome tells what
// this pass's call did (empty means the source is absent); the data
// fields are only meaningful on Success — there is no cache, so a pass
// without a Success simply has no RDS facts.
type RDSObservation struct {
	Outcome    string
	ObservedAt time.Time
	Duration   time.Duration
	// Err carries the failure text on Timeout/Failed — a fact, not an error.
	Err string

	Writer    string
	Instances map[string]RDSInstance
	BlueGreen BlueGreenObservation
}

// RDSInstance is one instance's control-plane facts.
type RDSInstance struct {
	Status   string
	Endpoint string
	Port     int32
	AZ       string
	// DBI is the immutable DbiResourceId — the physical identity.
	DBI string
}

// BlueGreenObservation is the blue/green deployment view.
//
// Checked separates "the deployment lookup ran conclusively" from "a
// deployment exists" (codex P0-3): a transient DescribeBlueGreenDeployments
// error leaves Checked=false with Err set, and Exists=false then means
// "unknown", NOT "vanished". Exists=false is only a fact — the switchover
// is truly gone — when Checked=true (both source and target sides answered).
type BlueGreenObservation struct {
	Checked bool
	Err     string
	Exists  bool
	Status  string
	// PairsByBlue maps blue instance names to their green counterparts.
	PairsByBlue map[string]string
	GreenWriter string
	// GreenInstances carries the green-side control-plane facts (endpoint,
	// port, DBI physical identity) keyed by green instance name — the
	// coordinates the blue/green scenario switches to.
	GreenInstances map[string]RDSInstance
}

// WorkloadObservation is the two Deployments and their Pods. Err carries a
// Kubernetes read failure as a fact (invariant 9, codex P2-2): the pass
// still reaches control, which holds unsafe mutations rather than aborting.
type WorkloadObservation struct {
	Err    string
	Writer RoleWorkload
	Reader RoleWorkload
}

// RoleWorkload is one role's workload facts.
type RoleWorkload struct {
	DeploymentExists bool
	DesiredReplicas  int32
	ReadyReplicas    int32
	Pods             []PodFact
}

// PodFact is one Pod's readiness and ack.
type PodFact struct {
	Name string
	// UID is the Pod's unique identity. T2 reclaim deletes with a UID
	// precondition so a Pod already replaced by a same-name Pod is never
	// mistakenly torn down (codex re-review P0-2).
	UID      string
	Ready    bool
	Deleting bool
	// CreatedAt is the Pod's creation time — control excludes a Pod younger
	// than the reclaim timeout so a just-replaced Pod is not deleted again.
	CreatedAt time.Time
	HasAck    bool
	Ack       contract.Ack
}

// PublishedObservation is the currently published desired state per role,
// read back from the role ConfigMaps (durable, restart-safe). Err carries
// a Kubernetes read failure as a fact (invariant 9, codex P2-2).
type PublishedObservation struct {
	Err    string
	Writer RolePublished
	Reader RolePublished
}

// RolePublished is one role's published payload, if any.
type RolePublished struct {
	Exists  bool
	Desired contract.Desired
	// PublishedAt is when the current generation was published (from the
	// ConfigMap annotation). Zero when the ConfigMap predates the annotation;
	// the T2 reclaim then falls back to Pod age (codex re-review P0).
	PublishedAt time.Time
}
