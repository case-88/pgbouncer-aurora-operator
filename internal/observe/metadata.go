// Package metadata holds the RDS-metadata-side observation state shared
// between the central refresh worker (writer) and the reconcile loop
// (reader). Today that is the blue/green deployment cache; the refresh
// worker itself moves here when the pipeline migration completes.
package observe

import (
	"strings"
	"sync"
	"time"
)

// BlueGreenState is the cached view of one cluster's blue/green deployment:
// the raw deployment metadata plus the resolved member mapping the planner
// consumes. Blue and green member sets may differ (users can scale green
// before switching), so unmapped green members are first-class here.
type BlueGreenState struct {
	Deployment BlueGreenDeploymentMetadata
	// GreenClusterName is the target cluster's identifier parsed from its ARN.
	GreenClusterName string
	// SourceWriter and GreenWriter are the current role owners from fresh RDS
	// cluster metadata. SwitchoverDetails pairs are static and do not follow a
	// failover on either side, so writer decisions must use these fields.
	SourceWriter string
	GreenWriter  string
	// PairsByBlueInstance maps the current source roles to current target roles.
	// The worker starts from SwitchoverDetails, then normalizes writer-to-writer
	// and reader-to-reader using fresh cluster metadata.
	PairsByBlueInstance map[string]string
	// GreenMembers is every green cluster member name (mapped or not), from
	// describing the green cluster directly.
	GreenMembers []string
	// GreenMemberPorts is each green member's endpoint port from RDS, used to
	// probe and route to a green cluster that listens on a non-default port.
	// Missing entries fall back to the CR's discovery port.
	GreenMemberPorts map[string]int32
	UpdatedAt        time.Time
	// RefreshFailed marks the last control-plane refresh as unusable. Existing
	// coordinates remain available for direct probes, but cached switchover
	// status must not be promoted to a new confirmation until a refresh succeeds.
	RefreshFailed bool
}

// BlueGreenDeploymentStatusUsable reports whether a deployment can still feed
// the switch decision. Deleting and terminal historical objects must not keep
// their old member pairs alive after the AWS object is being removed.
func BlueGreenDeploymentStatusUsable(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "PROVISIONING", "AVAILABLE", "SWITCHOVER_IN_PROGRESS", "SWITCHOVER_FAILED":
		return true
	default:
		return false
	}
}

// UsableForDecision keeps a failed switchover visible long enough for the
// window state machine to hand ownership back to failover.
func (s BlueGreenState) UsableForDecision() bool {
	return BlueGreenDeploymentStatusUsable(s.Deployment.Status) && !s.SwitchoverCompleted()
}

// UsableForProbe excludes terminal failure from green-side probing while the
// decision layer can still consume it as a failure signal.
func (s BlueGreenState) UsableForProbe() bool {
	switch strings.ToUpper(strings.TrimSpace(s.Deployment.Status)) {
	case "PROVISIONING", "AVAILABLE", "SWITCHOVER_IN_PROGRESS":
		return true
	default:
		return false
	}
}

// SwitchoverInProgress reports whether the deployment (or any member pair)
// says the switchover started.
func (s BlueGreenState) SwitchoverInProgress() bool {
	if strings.Contains(strings.ToUpper(s.Deployment.Status), "SWITCHOVER_IN_PROGRESS") {
		return true
	}
	for _, detail := range s.Deployment.SwitchoverDetails {
		if strings.Contains(strings.ToUpper(detail.Status), "SWITCHOVER_IN_PROGRESS") {
			return true
		}
	}
	return false
}

// SwitchoverFailed reports the terminal failed/aborted status from either the
// deployment summary or an instance-level switchover detail.
func (s BlueGreenState) SwitchoverFailed() bool {
	if strings.Contains(strings.ToUpper(s.Deployment.Status), "SWITCHOVER_FAILED") {
		return true
	}
	for _, detail := range s.Deployment.SwitchoverDetails {
		if strings.Contains(strings.ToUpper(detail.Status), "SWITCHOVER_FAILED") {
			return true
		}
	}
	return false
}

// SwitchoverCompleted reports whether the deployment finished switching, at
// which point the state describes history rather than an upcoming switch.
func (s BlueGreenState) SwitchoverCompleted() bool {
	return strings.Contains(strings.ToUpper(s.Deployment.Status), "SWITCHOVER_COMPLETED")
}

// UnmappedGreenMembers returns green members with no blue source: instances
// the user added on the green side, which survive the switch under their own
// names and need pre-created standby deployments.
func (s BlueGreenState) UnmappedGreenMembers() []string {
	mapped := make(map[string]bool, len(s.PairsByBlueInstance))
	for _, green := range s.PairsByBlueInstance {
		mapped[green] = true
	}
	var unmapped []string
	for _, member := range s.GreenMembers {
		if !mapped[member] {
			unmapped = append(unmapped, member)
		}
	}
	return unmapped
}

// BlueGreenCache shares blue/green states between the metadata worker and
// the reconcile loop, keyed by the blue (source) cluster name.
type BlueGreenCache struct {
	mu        sync.RWMutex
	byCluster map[string]BlueGreenState
}

func NewBlueGreenCache() *BlueGreenCache {
	return &BlueGreenCache{byCluster: map[string]BlueGreenState{}}
}

func (c *BlueGreenCache) Set(clusterName string, state BlueGreenState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	state.RefreshFailed = false
	c.byCluster[clusterName] = state
}

// MarkRefreshFailed preserves the last coordinate map for probing while
// fencing stale deployment status from the confirmation path.
func (c *BlueGreenCache) MarkRefreshFailed(clusterName string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state, ok := c.byCluster[clusterName]
	if !ok {
		return
	}
	state.RefreshFailed = true
	state.UpdatedAt = time.Now()
	c.byCluster[clusterName] = state
}

// Clear removes the state, recording that no blue/green deployment exists
// for the cluster anymore (deleted or cancelled).
func (c *BlueGreenCache) Clear(clusterName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.byCluster, clusterName)
}

func (c *BlueGreenCache) Get(clusterName string) (BlueGreenState, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	state, ok := c.byCluster[clusterName]
	return state, ok
}

// RDS ARN resource types carrying the identifiers this cache resolves.
const (
	arnInstanceMarker = ":db:"
	arnClusterMarker  = ":cluster:"
)

// InstanceNameFromARN extracts the instance identifier from an RDS instance
// ARN (arn:aws:rds:region:account:db:<identifier>), "" for other ARN kinds.
func InstanceNameFromARN(arn string) string {
	return nameAfterMarker(arn, arnInstanceMarker)
}

// ClusterNameFromARN extracts the cluster identifier from an RDS cluster ARN.
func ClusterNameFromARN(arn string) string {
	return nameAfterMarker(arn, arnClusterMarker)
}

func nameAfterMarker(arn string, marker string) string {
	index := strings.LastIndex(arn, marker)
	if index < 0 {
		return ""
	}
	name := arn[index+len(marker):]
	if name == "" || strings.Contains(name, ":") {
		return ""
	}
	return name
}
