package control

import (
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// reduceBlueGreenStartSnapshot advances the one deployment-scoped baseline.
// It only consumes a complete Prepared observation; a Suspected or decisive
// pass can freeze the prior baseline but can never manufacture one from its
// own potentially post-switch facts.
func reduceBlueGreenStartSnapshot(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if verdict == nil || s.Resource == nil || verdict.DeploymentIdentifier == "" {
		return
	}
	priorStatus := s.Resource.Status.BlueGreen
	prior := startSnapshotForDeployment(priorStatus.StartSnapshot, verdict.DeploymentIdentifier)
	current := currentBlueGreenStartSnapshot(s, verdict.DeploymentIdentifier)

	switch verdict.Phase {
	case v1alpha1.BlueGreenPrepared:
		verdict.SnapshotIncomplete = false
		switch {
		case prior != nil && prior.State == v1alpha1.BlueGreenSnapshotFrozen:
			verdict.StartSnapshot = prior
			verdict.SnapshotIncomplete = priorStatus.SnapshotIncomplete
		case prior != nil && prior.State == v1alpha1.BlueGreenSnapshotTentative:
			verdict.StartSnapshot = resumeMutableStartSnapshot(prior, current)
		default:
			verdict.StartSnapshot = mutableStartSnapshot(prior, current)
		}
	case v1alpha1.BlueGreenSuspected:
		verdict.StartSnapshot = tentativeStartSnapshot(prior, s.Now)
		verdict.SnapshotIncomplete = verdict.StartSnapshot == nil || priorStatus.SnapshotIncomplete
	case v1alpha1.BlueGreenConfirmed,
		v1alpha1.BlueGreenSwitching,
		v1alpha1.BlueGreenHolding,
		v1alpha1.BlueGreenResuming,
		v1alpha1.BlueGreenWaiting,
		v1alpha1.BlueGreenSettling,
		v1alpha1.BlueGreenCompleted:
		verdict.StartSnapshot = frozenStartSnapshot(prior, s.Now)
		verdict.SnapshotIncomplete = verdict.StartSnapshot == nil || priorStatus.SnapshotIncomplete
	}
}

// currentBlueGreenStartSnapshot returns a baseline only when both lanes are
// complete in the same pass; partial facts can never replace a prior baseline.
func currentBlueGreenStartSnapshot(s observe.Snapshot, deploymentID string) *v1alpha1.BlueGreenStartSnapshotStatus {
	source, sourceOK := buildStartSnapshotLane(
		v1alpha1.BlueGreenLaneSource,
		s.Discovery,
		s.CanonicalMonitor,
		"",
		s.Now,
	)
	target, targetOK := buildStartSnapshotLane(
		v1alpha1.BlueGreenLaneTarget,
		s.BlueGreenTargetDiscovery,
		s.BlueGreenTargetMonitor,
		deploymentID,
		s.Now,
	)
	if !sourceOK || !targetOK {
		return nil
	}
	observedAt := metav1.NewTime(s.Now)
	return &v1alpha1.BlueGreenStartSnapshotStatus{
		DeploymentIdentifier: deploymentID,
		State:                v1alpha1.BlueGreenSnapshotMutable,
		ObservedAt:           &observedAt,
		Lanes:                []v1alpha1.BlueGreenLaneSnapshotStatus{source, target},
	}
}

// buildStartSnapshotLane joins one live SQL role set with that lane's direct
// monitor facts and rejects the entire lane if any observed member is missing.
func buildStartSnapshotLane(lane v1alpha1.BlueGreenLane, discovery observe.DiscoveryObservation, monitor observe.MonitorObservation, deploymentID string, now time.Time) (v1alpha1.BlueGreenLaneSnapshotStatus, bool) {
	if !discovery.DiscoveryLive() || discovery.ObservedAt.IsZero() || discovery.Writer == "" ||
		!monitor.Ran || (deploymentID != "" && discovery.DeploymentIdentifier != deploymentID) {
		return v1alpha1.BlueGreenLaneSnapshotStatus{}, false
	}

	roles := map[string]v1alpha1.BlueGreenSQLRole{discovery.Writer: v1alpha1.BlueGreenSQLRoleWriter}
	for _, name := range discovery.Readers {
		if name != "" && name != discovery.Writer {
			roles[name] = v1alpha1.BlueGreenSQLRoleReader
		}
	}
	names := make([]string, 0, len(roles))
	for name := range roles {
		names = append(names, name)
	}
	sort.Strings(names)

	members := make([]v1alpha1.BlueGreenSnapshotMemberStatus, 0, len(names))
	for _, name := range names {
		endpoint := discovery.Endpoints[name]
		check, checked := monitor.Hosts[name]
		if endpoint == "" || !checked || check.Err != "" || !check.Reachable ||
			check.Identity != name || check.Address == "" || check.Port <= 0 ||
			(discovery.Port > 0 && check.Port != discovery.Port) {
			return v1alpha1.BlueGreenLaneSnapshotStatus{}, false
		}
		members = append(members, v1alpha1.BlueGreenSnapshotMemberStatus{
			ObservedLabel:    name,
			Endpoint:         endpoint,
			Address:          check.Address,
			Port:             check.Port,
			Role:             roles[name],
			Reachable:        true,
			IdentityVerified: true,
			AddressVerified:  check.AddressVerified,
			ReadOnly:         check.ReadOnly,
			InRecovery:       check.InRecovery,
		})
	}

	observedAt := metav1.NewTime(now)
	return v1alpha1.BlueGreenLaneSnapshotStatus{
		Lane:       lane,
		Complete:   true,
		ObservedAt: &observedAt,
		Members:    members,
	}, true
}

// mutableStartSnapshot advances only on a complete changed observation and
// preserves the old timestamps when the facts are identical or incomplete.
func mutableStartSnapshot(prior, current *v1alpha1.BlueGreenStartSnapshotStatus) *v1alpha1.BlueGreenStartSnapshotStatus {
	if current == nil {
		if prior != nil && prior.State == v1alpha1.BlueGreenSnapshotMutable {
			return prior
		}
		return nil
	}
	if prior != nil && prior.State == v1alpha1.BlueGreenSnapshotMutable && sameStartSnapshotFacts(prior, current) {
		return prior
	}
	current.State = v1alpha1.BlueGreenSnapshotMutable
	current.FrozenAt = nil
	return current
}

// resumeMutableStartSnapshot discards the tentative lifecycle state without
// throwing away its last complete Prepared facts. A complete current pass may
// replace them immediately; a partial pass keeps them mutable until it can.
func resumeMutableStartSnapshot(prior, current *v1alpha1.BlueGreenStartSnapshotStatus) *v1alpha1.BlueGreenStartSnapshotStatus {
	if prior != nil && prior.State == v1alpha1.BlueGreenSnapshotTentative {
		prior.State = v1alpha1.BlueGreenSnapshotMutable
		prior.FrozenAt = nil
	}
	return mutableStartSnapshot(prior, current)
}

// tentativeStartSnapshot freezes the last complete Prepared baseline at the
// first suspicion without recollecting the suspicion pass.
func tentativeStartSnapshot(prior *v1alpha1.BlueGreenStartSnapshotStatus, now time.Time) *v1alpha1.BlueGreenStartSnapshotStatus {
	if prior == nil {
		return nil
	}
	if prior.State == v1alpha1.BlueGreenSnapshotTentative || prior.State == v1alpha1.BlueGreenSnapshotFrozen {
		return prior
	}
	prior.State = v1alpha1.BlueGreenSnapshotTentative
	frozenAt := metav1.NewTime(now)
	prior.FrozenAt = &frozenAt
	return prior
}

// frozenStartSnapshot promotes a tentative baseline without changing its
// original freeze instant, or freezes a directly confirmed Prepared baseline.
func frozenStartSnapshot(prior *v1alpha1.BlueGreenStartSnapshotStatus, now time.Time) *v1alpha1.BlueGreenStartSnapshotStatus {
	if prior == nil {
		return nil
	}
	if prior.State == v1alpha1.BlueGreenSnapshotFrozen {
		return prior
	}
	prior.State = v1alpha1.BlueGreenSnapshotFrozen
	if prior.FrozenAt == nil {
		frozenAt := metav1.NewTime(now)
		prior.FrozenAt = &frozenAt
	}
	return prior
}

// startSnapshotForDeployment rejects snapshots from an older deployment epoch
// and returns a private copy for the pure reducer to mutate.
func startSnapshotForDeployment(snapshot *v1alpha1.BlueGreenStartSnapshotStatus, deploymentID string) *v1alpha1.BlueGreenStartSnapshotStatus {
	if snapshot == nil || snapshot.DeploymentIdentifier != deploymentID {
		return nil
	}
	return copyBlueGreenStartSnapshot(snapshot)
}

// copyBlueGreenStartSnapshot deep-copies every pointer and nested collection
// carried by the lifecycle record.
func copyBlueGreenStartSnapshot(snapshot *v1alpha1.BlueGreenStartSnapshotStatus) *v1alpha1.BlueGreenStartSnapshotStatus {
	if snapshot == nil {
		return nil
	}
	out := *snapshot
	if snapshot.ObservedAt != nil {
		out.ObservedAt = snapshot.ObservedAt.DeepCopy()
	}
	if snapshot.FrozenAt != nil {
		out.FrozenAt = snapshot.FrozenAt.DeepCopy()
	}
	if snapshot.Lanes != nil {
		out.Lanes = make([]v1alpha1.BlueGreenLaneSnapshotStatus, len(snapshot.Lanes))
		copy(out.Lanes, snapshot.Lanes)
		for i := range out.Lanes {
			if snapshot.Lanes[i].ObservedAt != nil {
				out.Lanes[i].ObservedAt = snapshot.Lanes[i].ObservedAt.DeepCopy()
			}
			out.Lanes[i].Members = append([]v1alpha1.BlueGreenSnapshotMemberStatus(nil), snapshot.Lanes[i].Members...)
		}
	}
	return &out
}

// sameStartSnapshotFacts compares baseline facts while deliberately ignoring
// lifecycle state and observation/freeze timestamps.
func sameStartSnapshotFacts(a, b *v1alpha1.BlueGreenStartSnapshotStatus) bool {
	left := copyBlueGreenStartSnapshot(a)
	right := copyBlueGreenStartSnapshot(b)
	if left == nil || right == nil {
		return left == nil && right == nil
	}
	left.State, right.State = "", ""
	left.ObservedAt, right.ObservedAt = nil, nil
	left.FrozenAt, right.FrozenAt = nil, nil
	for i := range left.Lanes {
		left.Lanes[i].ObservedAt = nil
	}
	for i := range right.Lanes {
		right.Lanes[i].ObservedAt = nil
	}
	return equality.Semantic.DeepEqual(left, right)
}
