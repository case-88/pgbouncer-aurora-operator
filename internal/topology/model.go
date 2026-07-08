// model.go defines the topology decide layer's input snapshot and output
// shapes: the Snapshot every scenario reads, the reader-membership Output, the
// composed Decision (Output + writer target + blue/green), and the writer
// target / blue/green types.
package topology

import (
	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Snapshot is the single immutable observation set every scenario reads.
// Reader scenarios consume the embedded planner input; writer and blue/green
// scenarios additionally need the currently published backend and the
// blue/green observations.
type Snapshot struct {
	Input

	// CurrentWriterBackendHost is the backend host in the currently published
	// writer desired ConfigMap ("" when none has been published yet). The
	// failover scenario compares desired topology against this instead of
	// remembering progress in operator memory, keeping the loop idempotent.
	CurrentWriterBackendHost string

	// CurrentWriterApplyMode is the apply mode of the currently published
	// writer desired config. The composer uses it to run the hold/resume
	// two-step: a published hold stays held until the resume gate observation
	// arrives.
	CurrentWriterApplyMode contract.ApplyMode

	// BlueGreenWindowActive means a confirmed switchover's handling window is
	// open. A host change observed inside it is the settle step — the same
	// physical database reached under its canonical name again — so it must
	// apply as a plain reload, never as a client-visible pause.
	BlueGreenWindowActive bool

	// BlueGreen carries the prepared-mode observations. Zero value means no
	// blue/green deployment is known for this cluster.
	BlueGreen BlueGreenObservation

	// AgentTuning is the CR-configured drain/T1 timing the writer and reader
	// slot decisions stamp into the desired config. Zero fields default.
	AgentTuning AgentTuning
}

// BlueGreenObservation is what the observe layer knows about an in-flight
// blue/green deployment: whether one exists, and the green side's identity
// coordinates collected during prepared mode.
type BlueGreenObservation struct {
	// DeploymentKnown is true while describe-blue-green-deployments reports a
	// deployment for this cluster ARN.
	DeploymentKnown bool
	// GreenEndpoints maps blue instance name -> its green counterpart's
	// stable coordinate (IP when the map is warm, green endpoint name as the
	// downgrade path). Empty entries mean the map is not usable yet.
	GreenEndpoints map[string]string
	// GreenEndpointPorts maps blue instance name -> its green counterpart's
	// port. A green cluster can listen on a port other than the CR's discovery
	// port, so the switch must carry it; missing entries default downstream.
	GreenEndpointPorts map[string]int32
	// GreenWriterProbeOK / BlueProbesFailing feed the old-engine switch
	// detector: a coordinated blue outage with green still answering.
	GreenWriterProbeOK bool
	// GreenWriterReadWrite means the green writer answered a probe with
	// read-write open — the resume gate for the fixed writer's hold.
	GreenWriterReadWrite bool
	BlueWriterFailing    bool
	BlueReadersFailing   bool
	// BlueWriterWriteLocked is source 1 condition 1: the blue writer is
	// reachable but reports read_only=true (writes deliberately disabled), which
	// during a prepared window is the earliest sign a cutover has begun. It only
	// opens the suspicion window and stages the green config; confirmation still
	// needs source 0, the describe status, or the green writer opening.
	BlueWriterWriteLocked bool
	// SwitchoverInProgress is the new-engine path: the metadata function
	// reported SWITCHOVER_IN_PROGRESS (or later) directly.
	SwitchoverInProgress bool
}

// WriterTarget is the desired state of the fixed <cr>-writer deployment's
// backend, consumed by apply/config to publish the desired ConfigMap.
type WriterTarget struct {
	// Known is false when trusted topology cannot name a single writer; the
	// publisher then leaves the last published config untouched.
	Known bool
	// Host/Port target the writer instance endpoint — never the
	// cluster endpoint, which lags both failover and blue/green switches.
	Host string
	Port int32
	// ApplyMode escalates to pause-kill-reload-resume exactly when the
	// backend host changes; a same-host republish stays a plain reload.
	ApplyMode               contract.ApplyMode
	KillPolicy              contract.KillPolicy
	DrainMillis             int
	PausePhaseTimeoutMillis int
	TimeoutSeconds          int
}

// AgentTuning is the operator-configurable timing (all in milliseconds) the
// agent executes during a pause-kill switch. Zero means "use the default":
// DrainMillis=0 is read as the 1500ms default (set a small non-zero value like
// 1 for a near-immediate kill).
type AgentTuning struct {
	DrainMillis             int
	PausePhaseTimeoutMillis int
}

// BlueGreenSwitch is the bulk decision for a confirmed switchover: every
// deployment's backend moves to its green counterpart coordinate.
type BlueGreenSwitch struct {
	Confirmed bool
	Reason    string
	// Targets maps blue instance name -> green coordinate (host) to publish.
	Targets map[string]string
	// TargetPorts maps blue instance name -> green port. Missing entries mean
	// the consumer keeps the instance's existing port.
	TargetPorts map[string]int32
}

// Decision is the composed desired state of one reconcile round.
type Decision struct {
	// Reader membership, traffic, fallback, and lifecycle come from the
	// inherited v0.2 planner unchanged.
	Planner Output

	Writer    WriterTarget
	BlueGreen BlueGreenSwitch

	// FailoverWindow is the effective failover protection window this decision
	// computed (seeded, then recomputed against the planned writer). The runtime
	// projects it into status; nothing else recomputes it.
	FailoverWindow v1alpha1.FailoverWindowStatus
}

type Input struct {
	Resource         *v1alpha1.PgBouncerAurora
	DiscoveryTrusted bool
	Discovered       []domain.InstanceObservation
	Health           map[string]domain.HealthStatus
	CachedHealth     bool
	MissingInstances []v1alpha1.MissingInstanceStatus
	RDSMetadataFresh bool
	RDSMetadata      []domain.RDSMetadataObservation
	// ReadyCounts is the observed ready-pod count per instance, used by the
	// failover fast-path to promote a new writer only once its pod is Ready.
	ReadyCounts map[string]int32
	Now         metav1.Time
}

type Output struct {
	Instances         []domain.InstancePlan
	Membership        domain.ServiceMembership
	ReaderServiceMode ReaderServiceMode
	TrafficForceTrue  []string
	TrafficForceNone  []string
	Frozen            bool
	Reasons           []string

	ReaderFallbackSuppressed       bool
	ReaderFallbackSuppressedReason string
}

type ReaderServiceMode string

const (
	ReaderServiceModeNormal      ReaderServiceMode = "normal"
	ReaderServiceModeFallbackAny ReaderServiceMode = "fallback-any"
)
