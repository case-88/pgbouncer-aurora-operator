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
}

const (
	FailureKindPodNotReady   = "pod-not-ready"
	FailureKindConnectFailed = "connect-failed"
	FailureKindRoleMismatch  = "role-mismatch"
	FailureKindQueryFailed   = "query-failed"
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
	ConsecutiveFailures  int32
	ConsecutiveSuccesses int32
}

type ServiceMembership struct {
	Writer []string
	Reader []string
}
