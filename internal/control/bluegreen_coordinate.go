package control

import (
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

type blueGreenCoordinateLaneView struct {
	lane              v1alpha1.BlueGreenLane
	discovery         observe.DiscoveryObservation
	monitor           observe.MonitorObservation
	coordinateMonitor observe.BlueGreenCoordinateMonitorObservation
	roles             map[string]v1alpha1.BlueGreenSQLRole
}

// reduceBlueGreenCoordinates advances only the durable coordinate lifecycle.
// G4 and G5 consume this state for role/membership and atomic publication; G3
// deliberately leaves the existing writer and reader desired payloads alone.
func reduceBlueGreenCoordinates(s observe.Snapshot, verdict *BlueGreenVerdict) {
	if verdict == nil || s.Resource == nil || verdict.DeploymentIdentifier == "" {
		return
	}

	prior := copyBlueGreenCoordinateSet(s.Resource.Status.BlueGreen.Coordinates)
	if (prior == nil || len(prior.Members) == 0) && !blueGreenCoordinateBootstrapReady(s, verdict.DeploymentIdentifier) {
		return
	}
	if prior == nil {
		prior = &v1alpha1.BlueGreenCoordinateSetStatus{}
	}
	prior.Members = coordinatesForDeployment(prior.Members, verdict.DeploymentIdentifier)

	members := prior.Members
	for _, lane := range blueGreenCoordinateLaneViews(s, verdict.DeploymentIdentifier) {
		if len(lane.roles) == 0 {
			continue
		}
		members = reduceBlueGreenCoordinateLane(s, verdict.DeploymentIdentifier, members, lane)
	}
	sortBlueGreenCoordinates(members)
	if len(members) == 0 {
		verdict.Coordinates = nil
		return
	}
	verdict.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: members}
}

// blueGreenCoordinateBootstrapReady prevents a partial migration pass from
// creating one lane while the other is unobserved. Once the set exists, each
// lane advances independently and a partial pass preserves every absent fact.
func blueGreenCoordinateBootstrapReady(s observe.Snapshot, deploymentID string) bool {
	source := newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneSource, s.Discovery, s.CanonicalMonitor, observe.BlueGreenCoordinateMonitorObservation{}, "")
	target := newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneTarget, s.BlueGreenTargetDiscovery, s.BlueGreenTargetMonitor, s.BlueGreenCoordinateMonitor, deploymentID)
	return len(source.roles) > 0 && source.monitor.Ran && len(target.roles) > 0 && target.monitor.Ran
}

func blueGreenCoordinateLaneViews(s observe.Snapshot, deploymentID string) []blueGreenCoordinateLaneView {
	return []blueGreenCoordinateLaneView{
		newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneSource, s.Discovery, s.CanonicalMonitor, observe.BlueGreenCoordinateMonitorObservation{}, ""),
		newBlueGreenCoordinateLaneView(v1alpha1.BlueGreenLaneTarget, s.BlueGreenTargetDiscovery, s.BlueGreenTargetMonitor, s.BlueGreenCoordinateMonitor, deploymentID),
	}
}

func newBlueGreenCoordinateLaneView(lane v1alpha1.BlueGreenLane, discovery observe.DiscoveryObservation, monitor observe.MonitorObservation, coordinateMonitor observe.BlueGreenCoordinateMonitorObservation, deploymentID string) blueGreenCoordinateLaneView {
	view := blueGreenCoordinateLaneView{lane: lane, discovery: discovery, monitor: monitor, coordinateMonitor: coordinateMonitor}
	if !discovery.DiscoveryAvailable() || discovery.Writer == "" ||
		(deploymentID != "" && discovery.DeploymentIdentifier != deploymentID) {
		return view
	}
	view.roles = map[string]v1alpha1.BlueGreenSQLRole{discovery.Writer: v1alpha1.BlueGreenSQLRoleWriter}
	for _, name := range discovery.Readers {
		if name != "" && name != discovery.Writer {
			view.roles[name] = v1alpha1.BlueGreenSQLRoleReader
		}
	}
	return view
}

func reduceBlueGreenCoordinateLane(s observe.Snapshot, deploymentID string, prior []v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView) []v1alpha1.BlueGreenMemberCoordinateStatus {
	consumed := make(map[int]bool)
	names := make([]string, 0, len(view.roles))
	for name := range view.roles {
		names = append(names, name)
	}
	sort.Strings(names)

	out := make([]v1alpha1.BlueGreenMemberCoordinateStatus, 0, len(prior)+len(names))
	for _, name := range names {
		endpoint := view.discovery.Endpoints[name]
		if endpoint == "" {
			continue
		}
		port := blueGreenDiscoveryPort(s, view.discovery)
		check, checked := view.monitor.Hosts[name]
		probes := view.coordinateMonitor.Hosts[name]
		index := coordinateIndexByLabel(prior, consumed, view.lane, name)
		if index < 0 && checked {
			index = coordinateAliasIndex(prior, consumed, view, name, check, port)
		}

		var previous v1alpha1.BlueGreenMemberCoordinateStatus
		hasPrevious := index >= 0
		if hasPrevious {
			consumed[index] = true
			previous = copyBlueGreenMemberCoordinate(prior[index])
		}
		coordinateClaimed := coordinateClaimedByCurrentMember(prior, view, name, check, port)
		next := advanceBlueGreenMemberCoordinate(s, previous, hasPrevious, deploymentID, view.lane, name, endpoint, port, view.roles[name], check, checked, probes, coordinateClaimed)
		out = append(out, next)
	}

	// A partial or one-pass SQL omission cannot delete coordinate state. G4 owns
	// the durable missing gate and removes only after its count and duration pass.
	for index, member := range prior {
		if !consumed[index] {
			out = append(out, copyBlueGreenMemberCoordinate(member))
		}
	}
	return out
}

func advanceBlueGreenMemberCoordinate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus, hasPrevious bool, deploymentID string, lane v1alpha1.BlueGreenLane, label, endpoint string, port int32, role v1alpha1.BlueGreenSQLRole, check observe.HostCheck, checked bool, probes observe.BlueGreenMemberCoordinateObservation, coordinateClaimed bool) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := previous
	next.DeploymentIdentifier = deploymentID
	next.Lane = lane
	next.ObservedLabel = label
	next.Endpoint = endpoint
	next.Port = port

	if !checked {
		return next
	}
	proposal, proposalChecked := blueGreenCoordinateProposal(lane, label, endpoint, port, role, check, checked, probes)
	identityVerified := blueGreenMonitorIdentityVerified(label, port, check)
	addressVerified := identityVerified && check.AddressVerified && check.Address != ""
	memberReachable := identityVerified && check.Reachable

	next.Reachable = memberReachable
	next.IdentityVerified = identityVerified
	next.AddressVerified = addressVerified
	next.ReadOnly = check.ReadOnly
	next.InRecovery = check.InRecovery

	failureThreshold, recoveryThreshold := healthPolicy(s)
	demotionFloor, recoveryFloor := unhealthyAfter(s), healthyAfter(s)
	hadActive := hasPrevious && previous.ActiveCoordinate != ""
	if !hadActive && proposalChecked && proposal.verified && !coordinateClaimed {
		next.Address = proposal.check.Address
		if lane == v1alpha1.BlueGreenLaneSource {
			next.ActiveCoordinate = endpoint
			next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
		} else {
			next.ActiveCoordinate = proposal.check.Address
			next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
		}
		next.Candidate = nil
		next.MemberHealth = confirmedHealthyStatus(recoveryThreshold, s.Now)
		if lane == v1alpha1.BlueGreenLaneTarget {
			next.AddressHealth = confirmedHealthyStatus(recoveryThreshold, s.Now)
		}
		stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
		return next
	}

	previousMemberHealth := next.MemberHealth
	next.MemberHealth = advanceHealth(previousMemberHealth, memberReachable, failureThreshold, recoveryThreshold, demotionFloor, recoveryFloor, s.Now)
	refreshInstanceHealthObservation(&next.MemberHealth, previousMemberHealth, s.Now, s.MonitorInterval)

	activeObserved, activeReachable := blueGreenActiveAddressObservation(label, port, role, previous, check, checked, probes, proposal, proposalChecked)
	if hadActive && previous.Address != "" {
		previousAddressHealth := next.AddressHealth
		if activeObserved {
			next.AddressHealth = advanceHealth(previousAddressHealth, activeReachable, failureThreshold, recoveryThreshold, demotionFloor, recoveryFloor, s.Now)
			refreshInstanceHealthObservation(&next.AddressHealth, previousAddressHealth, s.Now, s.MonitorInterval)
		}
	}

	candidateSucceeded := false
	switch {
	case proposalChecked && proposal.verified && previous.Address != "" && proposal.check.Address == previous.Address:
		next.Address = previous.Address
		if next.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && next.AddressHealth.Phase == v1alpha1.HealthHealthy {
			next.ActiveCoordinate = previous.Address
			next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
		}
	case proposalChecked && proposal.verified && proposal.check.Address != previous.Address:
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, label, endpoint, proposal.check, true, s.Now, s.MonitorInterval, failureThreshold, recoveryThreshold, demotionFloor)
		candidateSucceeded = true
	}
	if !candidateSucceeded && probes.Candidate.Checked && next.Candidate != nil {
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, label, endpoint, probes.Candidate.Check, false, s.Now, s.MonitorInterval, failureThreshold, recoveryThreshold, demotionFloor)
	}

	if hadActive && next.AddressHealth.Phase == v1alpha1.HealthUnhealthy && memberReachable && endpoint != "" {
		next.ActiveCoordinate = endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSFallback
	}
	if next.CoordinatePhase == "" {
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
	}
	stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
	return next
}

type blueGreenCoordinateProposalObservation struct {
	check    observe.HostCheck
	verified bool
}

func blueGreenCoordinateProposal(lane v1alpha1.BlueGreenLane, label, endpoint string, port int32, role v1alpha1.BlueGreenSQLRole, fallback observe.HostCheck, fallbackChecked bool, probes observe.BlueGreenMemberCoordinateObservation) (blueGreenCoordinateProposalObservation, bool) {
	ordered := []struct {
		probe      observe.BlueGreenCoordinateProbeObservation
		discovered bool
	}{
		{probe: probes.Discovered, discovered: true},
		{probe: probes.Candidate},
		{probe: probes.Active},
	}
	for _, item := range ordered {
		probe := item.probe
		if !probe.Checked {
			continue
		}
		check := probe.Check
		verified := check.Reachable && check.AddressVerified && blueGreenMonitorIdentityVerified(label, port, check) && blueGreenMonitorRoleMatches(role, check)
		if item.discovered {
			verified = verified && probes.DNS.Checked && probes.DNS.Dialed == endpoint &&
				probes.DNS.Check.Err == "" && probes.DNS.Check.Reachable && probes.DNS.Check.Address == probe.Dialed
		}
		if verified {
			return blueGreenCoordinateProposalObservation{check: check, verified: true}, true
		}
	}
	if !fallbackChecked {
		return blueGreenCoordinateProposalObservation{}, false
	}
	verified := blueGreenMonitorIdentityVerified(label, port, fallback) && blueGreenMonitorRoleMatches(role, fallback) &&
		(lane == v1alpha1.BlueGreenLaneSource || fallback.AddressVerified)
	return blueGreenCoordinateProposalObservation{check: fallback, verified: verified}, true
}

func blueGreenActiveAddressObservation(label string, port int32, role v1alpha1.BlueGreenSQLRole, previous v1alpha1.BlueGreenMemberCoordinateStatus, fallback observe.HostCheck, fallbackChecked bool, probes observe.BlueGreenMemberCoordinateObservation, proposal blueGreenCoordinateProposalObservation, proposalChecked bool) (bool, bool) {
	if probes.Active.Checked {
		check := probes.Active.Check
		return true, check.Reachable && check.AddressVerified && check.Address == previous.Address &&
			blueGreenMonitorIdentityVerified(label, port, check) && blueGreenMonitorRoleMatches(role, check)
	}
	if previous.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && proposalChecked && proposal.check.Address == previous.Address {
		return true, proposal.verified
	}
	if fallbackChecked {
		if fallback.AddressVerified && fallback.Address == previous.Address {
			return true, blueGreenMonitorIdentityVerified(label, port, fallback) && blueGreenMonitorRoleMatches(role, fallback)
		}
		if fallback.AddressVerified && fallback.Address != previous.Address {
			return true, false
		}
	}
	return false, false
}

func advanceBlueGreenCoordinateCandidate(previous *v1alpha1.BlueGreenCoordinateCandidateStatus, label, endpoint string, check observe.HostCheck, success bool, now time.Time, monitorInterval time.Duration, failureThreshold, recoveryThreshold int32, failureFloor time.Duration) *v1alpha1.BlueGreenCoordinateCandidateStatus {
	if previous == nil && !success {
		return nil
	}
	sameCandidate := previous != nil && (!success || (previous.Address == check.Address && previous.Port == check.Port))
	var next v1alpha1.BlueGreenCoordinateCandidateStatus
	if sameCandidate {
		next = copyBlueGreenCoordinateCandidate(*previous)
	} else {
		next.FirstObservedAt = metav1.NewTime(now)
	}
	next.ObservedLabel = label
	next.Endpoint = endpoint
	if success {
		next.Address = check.Address
		next.Port = check.Port
	}
	next.Reachable = success && check.Reachable
	next.IdentityVerified = check.Identity == label && check.Err == ""
	next.RoleVerified = success
	next.ReadOnly = check.ReadOnly
	next.InRecovery = check.InRecovery

	beforeGate := next.Gate
	if success {
		next.Gate.FailureStreak = 0
		next.Gate.FailingSince = nil
		if next.Gate.SucceedingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.SucceedingSince = &value
		}
		next.Gate.SuccessStreak = cappedIncrement(next.Gate.SuccessStreak, recoveryThreshold)
	} else {
		next.Gate.SuccessStreak = 0
		next.Gate.SucceedingSince = nil
		if next.Gate.FailingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.FailingSince = &value
		}
		next.Gate.FailureStreak = cappedIncrement(next.Gate.FailureStreak, failureThreshold)
	}
	if candidateGateChanged(beforeGate, next.Gate) || shouldRefreshHealthTimestamp(beforeGate.LastObservedAt, now, monitorInterval) {
		value := metav1.NewTime(now)
		next.Gate.LastObservedAt = &value
	}
	if !sameCandidate || !sameBlueGreenCandidateFacts(*previous, next) {
		value := metav1.NewTime(now)
		next.ObservedAt = &value
	}
	if !success && next.Gate.FailureStreak >= failureThreshold && next.Gate.FailingSince != nil && now.Sub(next.Gate.FailingSince.Time) >= failureFloor {
		return nil
	}
	return &next
}

// blueGreenCoordinateCandidateReady is the sole recovery authorization for a
// replacement coordinate. The candidate must retain both its count and elapsed
// time across reconcile and process restarts before G4 may commit it.
func blueGreenCoordinateCandidateReady(s observe.Snapshot, candidate *v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	if candidate == nil || !candidate.Reachable || !candidate.IdentityVerified || !candidate.RoleVerified || candidate.Gate.SucceedingSince == nil {
		return false
	}
	_, recoveryThreshold := healthPolicy(s)
	return candidate.Gate.SuccessStreak >= recoveryThreshold && s.Now.Sub(candidate.Gate.SucceedingSince.Time) >= healthyAfter(s)
}

func coordinateIndexByLabel(members []v1alpha1.BlueGreenMemberCoordinateStatus, consumed map[int]bool, lane v1alpha1.BlueGreenLane, label string) int {
	for index := range members {
		if !consumed[index] && members[index].Lane == lane && members[index].ObservedLabel == label {
			return index
		}
	}
	return -1
}

func coordinateAliasIndex(members []v1alpha1.BlueGreenMemberCoordinateStatus, consumed map[int]bool, view blueGreenCoordinateLaneView, label string, check observe.HostCheck, port int32) int {
	if !blueGreenMonitorIdentityVerified(label, port, check) || !blueGreenMonitorRoleMatches(view.roles[label], check) || check.Address == "" {
		return -1
	}
	candidate := -1
	for index := range members {
		member := members[index]
		if consumed[index] || member.Lane != view.lane || member.Address != check.Address || member.Port != check.Port {
			continue
		}
		if _, stillObserved := view.roles[member.ObservedLabel]; stillObserved {
			return -1
		}
		if candidate >= 0 {
			return -1
		}
		candidate = index
	}
	return candidate
}

func coordinateClaimedByCurrentMember(members []v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView, label string, check observe.HostCheck, port int32) bool {
	if check.Address == "" || check.Port != port {
		return false
	}
	for _, member := range members {
		if member.Lane != view.lane || member.ObservedLabel == label || member.Address != check.Address || member.Port != check.Port {
			continue
		}
		if _, current := view.roles[member.ObservedLabel]; current {
			return true
		}
	}
	return false
}

func blueGreenMonitorIdentityVerified(label string, port int32, check observe.HostCheck) bool {
	return check.Err == "" && check.Reachable && check.Identity == label && check.Address != "" && check.Port > 0 && (port <= 0 || check.Port == port)
}

func blueGreenMonitorRoleMatches(role v1alpha1.BlueGreenSQLRole, check observe.HostCheck) bool {
	switch role {
	case v1alpha1.BlueGreenSQLRoleWriter:
		return !check.ReadOnly && !check.InRecovery
	case v1alpha1.BlueGreenSQLRoleReader:
		return check.InRecovery
	default:
		return false
	}
}

func blueGreenDiscoveryPort(s observe.Snapshot, discovery observe.DiscoveryObservation) int32 {
	if discovery.Port > 0 {
		return discovery.Port
	}
	if s.Resource != nil && s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

func confirmedHealthyStatus(recoveryThreshold int32, now time.Time) v1alpha1.InstanceHealthStatus {
	value := metav1.NewTime(now)
	return v1alpha1.InstanceHealthStatus{
		Phase:           v1alpha1.HealthHealthy,
		RecoveryStreak:  recoveryThreshold,
		RecoveringSince: &value,
		LastObservedAt:  value.DeepCopy(),
	}
}

func refreshInstanceHealthObservation(next *v1alpha1.InstanceHealthStatus, previous v1alpha1.InstanceHealthStatus, now time.Time, interval time.Duration) {
	if healthStateChanged(previous, *next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, now, interval) {
		value := metav1.NewTime(now)
		next.LastObservedAt = &value
	}
}

func stampBlueGreenCoordinateObservation(next *v1alpha1.BlueGreenMemberCoordinateStatus, previous v1alpha1.BlueGreenMemberCoordinateStatus, hadPrevious bool, now time.Time) {
	before := copyBlueGreenMemberCoordinate(previous)
	after := copyBlueGreenMemberCoordinate(*next)
	before.ObservedAt = nil
	after.ObservedAt = nil
	if !hadPrevious || !equality.Semantic.DeepEqual(before, after) {
		value := metav1.NewTime(now)
		next.ObservedAt = &value
	} else {
		next.ObservedAt = previous.ObservedAt
	}
}

func candidateGateChanged(a, b v1alpha1.BlueGreenCandidateGateStatus) bool {
	left, right := a, b
	left.LastObservedAt, right.LastObservedAt = nil, nil
	return !equality.Semantic.DeepEqual(left, right)
}

func sameBlueGreenCandidateFacts(a, b v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	left, right := a, b
	left.ObservedAt, right.ObservedAt = nil, nil
	return equality.Semantic.DeepEqual(left, right)
}

func coordinatesForDeployment(members []v1alpha1.BlueGreenMemberCoordinateStatus, deploymentID string) []v1alpha1.BlueGreenMemberCoordinateStatus {
	out := make([]v1alpha1.BlueGreenMemberCoordinateStatus, 0, len(members))
	for _, member := range members {
		if member.DeploymentIdentifier == deploymentID {
			out = append(out, copyBlueGreenMemberCoordinate(member))
		}
	}
	return out
}

func sortBlueGreenCoordinates(members []v1alpha1.BlueGreenMemberCoordinateStatus) {
	sort.Slice(members, func(i, j int) bool {
		if members[i].Lane != members[j].Lane {
			return members[i].Lane < members[j].Lane
		}
		if members[i].ObservedLabel != members[j].ObservedLabel {
			return members[i].ObservedLabel < members[j].ObservedLabel
		}
		if members[i].Address != members[j].Address {
			return members[i].Address < members[j].Address
		}
		return members[i].Port < members[j].Port
	})
}

func copyBlueGreenCoordinateSet(input *v1alpha1.BlueGreenCoordinateSetStatus) *v1alpha1.BlueGreenCoordinateSetStatus {
	if input == nil {
		return nil
	}
	out := &v1alpha1.BlueGreenCoordinateSetStatus{Members: make([]v1alpha1.BlueGreenMemberCoordinateStatus, len(input.Members))}
	for index := range input.Members {
		out.Members[index] = copyBlueGreenMemberCoordinate(input.Members[index])
	}
	return out
}

func copyBlueGreenMemberCoordinate(input v1alpha1.BlueGreenMemberCoordinateStatus) v1alpha1.BlueGreenMemberCoordinateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.MemberHealth = copyInstanceHealthStatus(input.MemberHealth)
	out.AddressHealth = copyInstanceHealthStatus(input.AddressHealth)
	if input.Candidate != nil {
		candidate := copyBlueGreenCoordinateCandidate(*input.Candidate)
		out.Candidate = &candidate
	}
	if input.Missing != nil {
		missing := *input.Missing
		out.Missing = &missing
	}
	out.WriterRoleGate.WritableSince = copyMetaTime(input.WriterRoleGate.WritableSince)
	out.WriterRoleGate.NonWritableSince = copyMetaTime(input.WriterRoleGate.NonWritableSince)
	out.WriterRoleGate.LastObservedAt = copyMetaTime(input.WriterRoleGate.LastObservedAt)
	return out
}

func copyBlueGreenCoordinateCandidate(input v1alpha1.BlueGreenCoordinateCandidateStatus) v1alpha1.BlueGreenCoordinateCandidateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.Gate.SucceedingSince = copyMetaTime(input.Gate.SucceedingSince)
	out.Gate.FailingSince = copyMetaTime(input.Gate.FailingSince)
	out.Gate.LastObservedAt = copyMetaTime(input.Gate.LastObservedAt)
	return out
}

func copyInstanceHealthStatus(input v1alpha1.InstanceHealthStatus) v1alpha1.InstanceHealthStatus {
	out := input
	out.FailingSince = copyMetaTime(input.FailingSince)
	out.RecoveringSince = copyMetaTime(input.RecoveringSince)
	out.LastObservedAt = copyMetaTime(input.LastObservedAt)
	return out
}

func copyMetaTime(input *metav1.Time) *metav1.Time {
	if input == nil {
		return nil
	}
	return input.DeepCopy()
}
