package domain

import v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"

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
	RDSMetadata            []RDSMetadataObservation
}

type RDSMetadataObservation struct {
	InstanceName       string
	Status             string
	InstanceArn        string
	ClusterArn         string
	IsClusterWriter    bool
	ClusterWriterKnown bool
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
	Healthy              bool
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
