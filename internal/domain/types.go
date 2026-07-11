package domain

import (
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
)

type Role = v1alpha1.Role

const (
	RoleWriter = v1alpha1.RoleWriter
	RoleReader = v1alpha1.RoleReader
)

type InstanceObservation struct {
	Name             string
	Endpoint         string
	Port             int32
	Role             Role
	AvailabilityZone string
	DbiResourceId    string
}

type DiscoveryResult struct {
	Trusted                bool
	Instances              []InstanceObservation
	Reason                 string
	BlueGreenAliasDetected bool
	RDSMetadataFresh       bool
	// RDSMetadataRefreshStartedAt is captured at the START of the refresh,
	// before the AWS describe calls run — a lower bound on the snapshot's
	// freshness, not its completion time. Gates compare it against their own
	// StartedAt, so a refresh that began before the gate can never satisfy
	// it; the conservative failure mode is delayed satisfaction, never a
	// false accept with pre-trigger data.
	RDSMetadataRefreshStartedAt time.Time
	RDSMetadata                 []RDSMetadataObservation
}

type RDSMetadataObservation struct {
	InstanceName       string
	AvailabilityZone   string
	DbiResourceId      string
	Status             string
	InstanceArn        string
	ClusterArn         string
	IsClusterWriter    bool
	ClusterWriterKnown bool
}

// GreenProbe is the tolerant probe result for one green-side blue/green
// instance. Unlike the blue-side role probe it accepts the read-only-writer
// state a green instance holds before the switch.
type GreenProbe struct {
	Reachable bool
	// ReadWrite is true once the instance accepts writes (not in recovery and
	// not read-only) — the green writer's switch-open signal.
	ReadWrite bool
	// Address/Port are the instance's own coordinate (inet_server_addr /
	// inet_server_port). This is a VPC-internal IP, valid only from inside the
	// cluster's VPC; an empty address means callers fall back to the green
	// endpoint name.
	Address string
	Port    int32
	// IPReachable reports whether Address answered a direct IP:port probe this
	// pass (Tier 2). It is a detection signal only — the coordinate judgment
	// (prefer IP, fall back to the green name, or freeze on the IP) lives in
	// topology, not here. False when Address is empty or the direct probe did
	// not answer.
	IPReachable bool
}

type HealthStatus struct {
	Healthy       bool
	FailureKind   string
	Reason        string
	ReadyReplicas int32
	// PodsReady reports whether every desired PgBouncer pod for the instance is
	// Ready. Observed at the monitor boundary; not folded into Healthy, which
	// stays probe-only.
	PodsReady bool
	// ReadOnly is the probed transaction_read_only value. It is orthogonal to
	// role: pg_is_in_recovery names the WAL emitter (the writer) as an invariant,
	// so a writer reporting read_only=true is a real, legal state — an instance
	// whose writes were deliberately disabled, which is what a blue/green
	// cutover does to the source before completing. It is not a health failure.
	ReadOnly bool
	// ReadOnlyKnown distinguishes a fresh probe result from a cached or failed
	// probe where the bool value has no evidentiary meaning.
	ReadOnlyKnown bool
}

// FailureKind* classify why a backend health check did not pass. They are set
// by the monitor (see internal/monitor/probe.go) and logged verbatim as
// "failureKind"; keep the string values stable since operators grep them.
const (
	// FailureKindPodNotReady: the PgBouncer Pod backing the instance is not
	// Ready, so no database probe was attempted against it.
	FailureKindPodNotReady = "pod-not-ready"
	// FailureKindConnectFailed: the probe could not establish a connection to the
	// backend (failed to connect, connection refused/reset, dial/DNS error, or
	// timeout / deadline exceeded).
	FailureKindConnectFailed = "connect-failed"
	// FailureKindRoleMismatch: the backend answered but reported a different role
	// than expected. Typically a transient state during an in-progress failover,
	// before discovery re-settles Writer/Reader roles.
	FailureKindRoleMismatch = "role-mismatch"
	// FailureKindQueryFailed: the connection succeeded but the health/role probe
	// query itself returned an error.
	FailureKindQueryFailed = "query-failed"
)

type InstancePlan struct {
	InstanceObservation
	// ReplacementToken identifies one physical-reader replacement episode. It
	// is rendered into the Pod template so a new token causes one rollout.
	ReplacementToken     string
	Healthy              bool
	ReadOnly             bool
	ReadOnlyKnown        bool
	ProbeObserved        bool
	RawHealthy           bool
	Disabled             bool
	FailureKind          string
	Reason               string
	Replicas             int32
	ReadyReplicas        int32
	PodsReady            bool
	ConsecutiveFailures  int32
	ConsecutiveSuccesses int32
}

type ServiceMembership struct {
	Writer []string
	Reader []string
}
