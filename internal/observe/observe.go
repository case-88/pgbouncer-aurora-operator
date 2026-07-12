// The single assembly point for one reconcile pass's facts. Only this
// package builds Snapshot; control never receives hand-copied fields.
// Adding a Snapshot field and filling it here is one and the same batch.
package observe

import (
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Snapshot is everything one pass observed. Facts only — no judgment.
// Failures are facts too: a failed source arrives as its zero value plus
// an error string, never as a skipped control call.
type Snapshot struct {
	Now      time.Time
	Resource *v1alpha1.PgBouncerAurora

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
}

// RDS observation outcomes (plan section 5.1).
const (
	RDSOutcomeSuccess = "Success"
	RDSOutcomeBusy    = "Busy"
	RDSOutcomeSkipped = "Skipped"
	RDSOutcomeTimeout = "Timeout"
	RDSOutcomeFailed  = "Failed"
)

// RDSObservation is the RDS API view of the cluster. Outcome is always
// set; the data fields are only meaningful on Success.
type RDSObservation struct {
	Outcome    string
	ObservedAt time.Time
	Duration   time.Duration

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
type BlueGreenObservation struct {
	Exists bool
	Status string
	// PairsByBlue maps blue instance names to their green counterparts.
	PairsByBlue map[string]string
	GreenWriter string
}

// WorkloadObservation is the two Deployments and their Pods.
type WorkloadObservation struct {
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
	Name     string
	Ready    bool
	Deleting bool
	HasAck   bool
	Ack      contract.Ack
}

// PublishedObservation is the currently published desired state per role,
// read back from the role ConfigMaps (durable, restart-safe).
type PublishedObservation struct {
	Writer RolePublished
	Reader RolePublished
}

// RolePublished is one role's published payload, if any.
type RolePublished struct {
	Exists  bool
	Desired contract.Desired
}
