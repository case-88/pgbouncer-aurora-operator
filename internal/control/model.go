// model.go defines the Aurora topology control input snapshot and output
// shapes: the Snapshot every scenario reads, the reader-membership Output, the
// composed Decision (Output + writer target + blue/green), and the writer
// target / blue/green types.
package control

import (
	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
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

	// BlueGreen carries the prepared-mode observations (derived by observe).
	// Zero value means no blue/green deployment is known for this cluster.
	BlueGreen observe.BlueGreenObservation

	// AgentTuning is the CR-configured drain/T1 timing the writer and reader
	// slot decisions stamp into the desired config. Zero fields default.
	AgentTuning AgentTuning
}

// WriterTarget is the desired state of the fixed <cr>-writer deployment's
// backend, consumed by apply to publish the desired ConfigMap.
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
	// CommittedPhysicalTarget identifies the database behind the coordinate.
	// It is used to distinguish an address representation change from a target
	// change during a blue/green settle.
	CommittedPhysicalTarget string
	CommittedCoordinate     string
	CoordinateKind          CoordinateKind
	ReturnToSourceAllowed   bool
}

// AgentTuning is the operator-configurable timing (all in milliseconds) the
// agent executes during a pause-kill switch. Zero means "use the default":
// DrainMillis=0 is read as the 1500ms default (set a small non-zero value like
// 1 for a near-immediate kill).
type AgentTuning struct {
	DrainMillis             int
	PausePhaseTimeoutMillis int
	// SoftDrainMillis, when non-zero, replaces DrainMillis for blue/green host
	// switches (writer and reader) so long transactions drain before a kill.
	SoftDrainMillis int
}

// BlueGreenSwitch is the bulk decision for a confirmed switchover: every
// deployment's backend moves to its green counterpart coordinate.
type BlueGreenSwitch struct {
	Confirmed bool
	// Suspected opens only the short fast-mode window. It never authorizes a
	// green jump or suppresses failover.
	Suspected bool
	Reason    string
	// MetadataPolicy identifies the only decision RDS evidence may affect in
	// this phase. A confirmed switch with no targets holds BackendJump only.
	MetadataPolicy MetadataScenarioPolicy
	// Targets maps blue instance name -> the raw green coordinate signals for
	// that member. The consumer, which knows the deployment's current backend
	// host, resolves the coordinate to publish (and applies the ridge freeze)
	// via ResolveGreenCoordinate — the switch does not pre-collapse IP vs name.
	Targets map[string]GreenTarget
}

// BlueGreenVerdict is the complete blue/green decision for one observation.
// It owns both switch evidence and the fixed-writer action so the composer
// does not calculate a failover writer and then let a second function mutate
// that decision through a partially composed Decision.
type BlueGreenVerdict struct {
	Switch        BlueGreenSwitch
	Writer        WriterTarget
	FailoverOwned bool
}

// ReaderLifecycleVerdict is the complete reader-side topology result for one
// observation. Plan contains membership, traffic and fallback intent; State
// classifies missing readers into preserve, detach and deletion phases for
// consumers that execute cleanup and traffic actions.
type ReaderLifecycleVerdict struct {
	Plan  Output
	State InstanceLifecycleState
}

// TopologyTransitionEvent is the operator-facing classification of a change
// between the last applied membership and the current control plan.
type TopologyTransitionEvent string

const (
	TopologyTransitionNone          TopologyTransitionEvent = ""
	TopologyTransitionFailover      TopologyTransitionEvent = "failover"
	TopologyTransitionReaderChanged TopologyTransitionEvent = "reader_membership_changed"
	TopologyTransitionReaderAdded   TopologyTransitionEvent = "reader_added"
	TopologyTransitionReaderRemoved TopologyTransitionEvent = "reader_removed"
)

// TopologyTransitionVerdict is the complete topology-change classification for
// one decision. Runtime uses it for logging and apply narration; it must not
// reconstruct the event from the plan a second time.
type TopologyTransitionVerdict struct {
	Event          TopologyTransitionEvent
	OldWriter      string
	NewWriter      string
	AddedReaders   []string
	RemovedReaders []string
}

// TopologyInstanceChange contains raw before/after facts for one instance.
// Runtime may format these facts for logs, but does not decide what changed.
type TopologyInstanceChange struct {
	InstanceName     string
	PreviousRole     v1alpha1.Role
	CurrentRole      v1alpha1.Role
	PreviousEndpoint string
	CurrentEndpoint  string
	PreviousPort     int32
	CurrentPort      int32
	PreviousAZ       string
	CurrentAZ        string
	PreviousDbiID    string
	CurrentDbiID     string
}

// DiscoveryTopologyVerdict is the pure diff between the last known topology
// and the current SQL discovery result. It is also the single trigger fact for
// topology-change logging, health refresh, and early RDS metadata refresh.
type DiscoveryTopologyVerdict struct {
	Changed          bool
	PreviousWriter   string
	CurrentWriter    string
	OldWriterMissing bool
	Added            []string
	Removed          []string
	JoinedReaders    []string
	MissingReaders   []string
	JoinedWriters    []string
	MissingWriters   []string
	ChangedInstances []TopologyInstanceChange
	WriterCount      int
	ReaderCount      int
}

// GreenTarget carries a blue instance's green counterpart's raw coordinate
// signals so the consumer can pick the host to publish and apply the ridge
// freeze from the deployment's current backend host.
type GreenTarget struct {
	// PhysicalIdentity is the role-aware green member identity, independent of
	// whether the published coordinate is its IP or endpoint name.
	PhysicalIdentity string
	// IP is the green member's discovered VPC-internal IP ("" if none yet).
	IP string
	// IPReachable is whether that IP answered a direct probe this pass.
	IPReachable bool
	// Name is the green endpoint DNS name — the pre-jump / degraded coordinate.
	Name string
	// Port is the green member's port (0 keeps the instance's existing port).
	Port int32
}

type CoordinateKind string

const (
	CoordinateCanonical CoordinateKind = "canonical"
	CoordinateDirectIP  CoordinateKind = "direct-ip"
	CoordinateDNS       CoordinateKind = "dns"
)

// Decision is the composed desired state of one reconcile round.
type Decision struct {
	Reader            ReaderLifecycleVerdict
	Topology          TopologyTransitionVerdict
	DiscoveryTopology DiscoveryTopologyVerdict

	Writer    WriterTarget
	BlueGreen BlueGreenSwitch

	// FailoverWindow is the effective failover protection window this decision
	// computed (seeded, then recomputed against the planned writer). The runtime
	// projects it into status; nothing else recomputes it.
	FailoverWindow v1alpha1.FailoverWindowStatus
	// FailoverOwned prevents an ambiguous blue/green fallback from overriding
	// a trusted writer change. Explicit Source 0/green-RW signals clear this
	// ownership before the blue/green decision is composed.
	FailoverOwned bool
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
	// AgentCompatibility carries the observe-derived contract lifecycle facts
	// into topology planning without making runtime re-derive traffic policy.
	AgentCompatibility AgentCompatibilityDecision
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
