// Blue/green member coordinates, health, and role gates.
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
	member            string
	coordinate        string
	discovery         observe.DiscoveryObservation
	monitor           observe.MonitorObservation
	coordinateMonitor observe.BlueGreenCoordinateMonitorObservation
	roles             map[string]v1alpha1.BlueGreenSQLRole
}

// reduceBlueGreenCoordinates advances only durable coordinate state. Routing
// changes remain owned by the phase decision below.
func reduceBlueGreenCoordinates(s observe.Snapshot, verdict *BlueGreenVerdict, promote bool) {
	if verdict == nil || s.Resource == nil || verdict.DeploymentIdentifier == "" {
		return
	}

	var members []v1alpha1.BlueGreenMemberCoordinateStatus
	if saved := s.Resource.Status.BlueGreen.Coordinates; saved != nil {
		for _, member := range saved.Members {
			if member.DeploymentIdentifier == verdict.DeploymentIdentifier {
				members = append(members, copyBlueGreenMemberCoordinate(member))
			}
		}
	}
	for _, sample := range s.DirectEdges {
		var lane v1alpha1.BlueGreenLane
		var discovery observe.DiscoveryObservation
		viewDeploymentID := verdict.DeploymentIdentifier
		switch sample.Key.Lane {
		case observe.DirectLaneSource:
			lane, discovery = v1alpha1.BlueGreenLaneSource, s.Discovery
			// Source discovery is the original cluster topology and does not
			// carry the target deployment identifier.
			viewDeploymentID = ""
		case observe.DirectLaneTarget:
			lane, discovery = v1alpha1.BlueGreenLaneTarget, s.BlueGreenTargetDiscovery
		default:
			continue
		}
		// A direct edge advances one semantic member only. Keep the complete
		// role map for alias/address ownership, but do not reinterpret every
		// other member as missing once per independent wire result.
		discovery.Source = observe.DiscoverySourceCached
		check := sample.ProjectedCheck()
		monitor := observe.MonitorObservation{Ran: true, Hosts: map[string]observe.HostCheck{}}
		coordinates := observe.BlueGreenCoordinateMonitorObservation{}
		if lane == v1alpha1.BlueGreenLaneTarget {
			probe := observe.BlueGreenCoordinateProbeObservation{Checked: true, Dialed: sample.Endpoint, Check: check}
			if sample.Key.Coordinate != "dns" && check.Reachable && check.Address == sample.Endpoint {
				probe.Check.AddressVerified = true
			}
			if sample.Key.Coordinate == "active" || sample.Key.Coordinate == "dns" {
				monitor.Hosts[sample.Key.Member] = probe.Check
			}
			member := observe.BlueGreenMemberCoordinateObservation{}
			switch sample.Key.Coordinate {
			case "active":
				member.Active = probe
			case "candidate":
				member.Candidate = probe
			case "dns":
				member.DNS = probe
			case "discovered":
				member.Discovered = probe
				if dns, dnsSample, ok := s.DirectLevels.Projected(observe.DirectLaneTarget, sample.Key.Member, "dns"); ok &&
					dns.Reachable && dns.Address == sample.Endpoint {
					member.DNS = observe.BlueGreenCoordinateProbeObservation{
						Checked: true,
						Dialed:  dnsSample.Endpoint,
						Check:   dns,
					}
				}
			default:
				continue
			}
			coordinates = observe.BlueGreenCoordinateMonitorObservation{Ran: true, Hosts: map[string]observe.BlueGreenMemberCoordinateObservation{sample.Key.Member: member}}
		} else {
			monitor.Hosts[sample.Key.Member] = check
		}
		view := newBlueGreenCoordinateLaneView(lane, discovery, monitor, coordinates, viewDeploymentID)
		view.member = sample.Key.Member
		view.coordinate = sample.Key.Coordinate
		if _, ok := view.roles[sample.Key.Member]; !ok {
			for _, prior := range members {
				if prior.Lane != lane || prior.ObservedLabel != sample.Key.Member {
					continue
				}
				if view.roles == nil {
					view.roles = map[string]v1alpha1.BlueGreenSQLRole{}
				}
				role := v1alpha1.BlueGreenSQLRoleReader
				if lane == v1alpha1.BlueGreenLaneTarget && blueGreenMemberHasHost(prior, committedBlueGreenCoordinate(s)) {
					role = v1alpha1.BlueGreenSQLRoleWriter
				}
				view.roles[sample.Key.Member] = role
				endpoints := make(map[string]string, len(view.discovery.Endpoints)+1)
				for name, endpoint := range view.discovery.Endpoints {
					endpoints[name] = endpoint
				}
				endpoints[sample.Key.Member] = prior.Endpoint
				view.discovery.Endpoints = endpoints
				break
			}
		}
		if len(view.roles) == 0 {
			continue
		}
		edgeSnapshot := s
		if !sample.ObservedAt.IsZero() {
			edgeSnapshot.Now = sample.ObservedAt
		}
		members = reduceBlueGreenCoordinateLane(edgeSnapshot, verdict.DeploymentIdentifier, members, view)
	}
	if promote {
		members = promoteReadyBlueGreenCoordinates(s, verdict.DeploymentIdentifier, members)
	}
	sortBlueGreenCoordinates(members)
	if len(members) == 0 {
		verdict.Coordinates = nil
		return
	}
	verdict.Coordinates = &v1alpha1.BlueGreenCoordinateSetStatus{Members: members}
}

// newBlueGreenCoordinateLaneView builds one lane view only from usable discovery for the active deployment.
func newBlueGreenCoordinateLaneView(lane v1alpha1.BlueGreenLane, discovery observe.DiscoveryObservation, monitor observe.MonitorObservation, coordinateMonitor observe.BlueGreenCoordinateMonitorObservation, deploymentID string) blueGreenCoordinateLaneView {
	view := blueGreenCoordinateLaneView{lane: lane, discovery: discovery, monitor: monitor, coordinateMonitor: coordinateMonitor}
	if !discovery.DiscoveryAvailable() || discovery.Writer == "" ||
		(deploymentID != "" && discovery.DeploymentIdentifier != deploymentID) {
		return view
	}
	view.roles = sqlRoleMap(discovery.Writer, discovery.Readers)
	return view
}

// sqlRoleMap turns one discovery result into the writer/reader role map.
func sqlRoleMap(writer string, readers []string) map[string]v1alpha1.BlueGreenSQLRole {
	roles := map[string]v1alpha1.BlueGreenSQLRole{writer: v1alpha1.BlueGreenSQLRoleWriter}
	for _, name := range readers {
		if name != "" && name != writer {
			roles[name] = v1alpha1.BlueGreenSQLRoleReader
		}
	}
	return roles
}

// reduceBlueGreenCoordinateLane folds one discovery and monitor pass into durable member coordinates.
func reduceBlueGreenCoordinateLane(s observe.Snapshot, deploymentID string, prior []v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView) []v1alpha1.BlueGreenMemberCoordinateStatus {
	consumed := make(map[int]bool)
	names := make([]string, 0, len(view.roles))
	if view.member != "" {
		if _, ok := view.roles[view.member]; ok {
			names = append(names, view.member)
		}
	} else {
		for name := range view.roles {
			names = append(names, name)
		}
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
		if index >= 0 && checked && prior[index].Address == "" {
			// A placeholder born from an unchecked first pass after a rename
			// must not shadow the member's real coordinate forever: absorb it
			// and inherit the unique unobserved same-address coordinate.
			consumed[index] = true
			if legacy := coordinateAliasIndex(prior, consumed, view, name, check, port); legacy >= 0 {
				index = legacy
			}
		}
		if index < 0 && checked {
			index = coordinateAliasIndex(prior, consumed, view, name, check, port)
		}

		var previous v1alpha1.BlueGreenMemberCoordinateStatus
		hasPrevious := index >= 0
		if hasPrevious {
			consumed[index] = true
			previous = copyBlueGreenMemberCoordinate(prior[index])
		}
		candidateLost := view.coordinate == "dns" && probes.DNS.Checked && probes.DNS.Check.Address == previous.Address ||
			view.coordinate == "discovered" && probes.Discovered.Checked && probes.Discovered.Check.Address == previous.Address
		if hasPrevious && previous.Candidate != nil && candidateLost {
			// DNS returned to the serving address, so the replacement candidate
			// lost continuity even if its own independent wire just answered.
			probes.Candidate = observe.BlueGreenCoordinateProbeObservation{
				Checked: true,
				Check:   observe.HostCheck{Err: "DNS resolved to the active coordinate"},
			}
		}
		obs := memberObservation{
			deploymentID:  deploymentID,
			lane:          view.lane,
			label:         name,
			coordinate:    view.coordinate,
			endpoint:      endpoint,
			port:          port,
			role:          view.roles[name],
			discoveryLive: view.discovery.DiscoveryLive(),
			check:         check,
			checked:       checked,
			probes:        probes,
			claimed:       coordinateClaimedByCurrentMember(prior, view, name, check, port),
		}
		next := advanceBlueGreenMemberCoordinate(s, previous, hasPrevious, obs)
		if hasPrevious && previous.ActiveCoordinate != "" && view.lane == v1alpha1.BlueGreenLaneTarget &&
			(view.coordinate == "candidate" || view.coordinate == "discovered") {
			// A replacement-wire sample advances its candidate and writer-open
			// gates only; it cannot rewrite the serving coordinate's health.
			next.Reachable = previous.Reachable
			next.IdentityVerified = previous.IdentityVerified
			next.AddressVerified = previous.AddressVerified
			next.ReadOnly = previous.ReadOnly
			next.InRecovery = previous.InRecovery
			next.MemberHealth = copyInstanceHealthStatus(previous.MemberHealth)
			next.AddressHealth = copyInstanceHealthStatus(previous.AddressHealth)
		}
		out = append(out, next)
	}

	// A live target omission advances its own gate. Partial, cached, source-lane,
	// and watch-only passes preserve the prior member exactly.
	for index, member := range prior {
		if !consumed[index] {
			out = append(out, advanceMissingBlueGreenMemberCoordinate(s, member, view))
		}
	}
	return out
}

// memberObservation is one member's complete input for one reducer pass:
// the identity the discovery observed, this pass's direct check, and the
// coordinate probes, bundled so the reducer chain reads one name.
type memberObservation struct {
	deploymentID  string
	lane          v1alpha1.BlueGreenLane
	label         string
	coordinate    string
	endpoint      string
	port          int32
	role          v1alpha1.BlueGreenSQLRole
	discoveryLive bool
	check         observe.HostCheck
	checked       bool
	probes        observe.BlueGreenMemberCoordinateObservation
	claimed       bool
}

// restampMemberIdentity carries the durable coordinate into this pass under
// its current identity, clearing a confirmed removal's health history when
// the member reappears.
func restampMemberIdentity(previous v1alpha1.BlueGreenMemberCoordinateStatus, obs memberObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := previous
	next.DeploymentIdentifier = obs.deploymentID
	next.Lane = obs.lane
	next.ObservedLabel = obs.label
	next.Endpoint = obs.endpoint
	next.Port = obs.port
	return next
}

// seedEmptyCoordinate promotes a same-pass verified proposal into a brand-new
// active coordinate. Only a true cold start may do this; an existing active
// always goes through the candidate gate instead.
func seedEmptyCoordinate(s observe.Snapshot, next, previous v1alpha1.BlueGreenMemberCoordinateStatus, hasPrevious bool, obs memberObservation, proposal blueGreenCoordinateProposalObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	_, healthyThreshold := healthPolicy(s)
	next.Address = proposal.check.Address
	if obs.lane == v1alpha1.BlueGreenLaneSource {
		next.ActiveCoordinate = obs.endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
	} else {
		next.ActiveCoordinate = proposal.check.Address
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
	}
	next.Candidate = nil
	next.MemberHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	if obs.lane == v1alpha1.BlueGreenLaneTarget {
		next.AddressHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(s, next.WriterRoleGate, obs.role, previous, next, obs.check, obs.checked, obs.probes, obs.coordinate)
	}
	stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
	return next
}

// advanceBlueGreenMemberCoordinate advances one member's identity, health, coordinate, and writer-role evidence.
func advanceBlueGreenMemberCoordinate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus, hasPrevious bool, obs memberObservation) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := restampMemberIdentity(previous, obs)

	if !obs.checked && !obs.probes.Active.Checked && !obs.probes.Candidate.Checked &&
		!obs.probes.DNS.Checked && !obs.probes.Discovered.Checked {
		stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
		return next
	}
	proposal, proposalChecked := blueGreenCoordinateProposal(obs)
	identityVerified := blueGreenMonitorIdentityVerified(obs.label, obs.port, obs.check)
	addressVerified := identityVerified && obs.check.AddressVerified && obs.check.Address != ""
	memberReachable := identityVerified && obs.check.Reachable

	next.Reachable = memberReachable
	next.AddressVerified = addressVerified
	if identityVerified {
		next.IdentityVerified = true
		next.ReadOnly = obs.check.ReadOnly
		next.InRecovery = obs.check.InRecovery
	} else if !hasPrevious || previous.ActiveCoordinate == "" {
		next.IdentityVerified = false
	}

	hadActive := hasPrevious && previous.ActiveCoordinate != ""
	if !hadActive && !proposal.verified && obs.lane == v1alpha1.BlueGreenLaneTarget &&
		obs.role == v1alpha1.BlueGreenSQLRoleWriter && addressVerified && !obs.check.InRecovery {
		// A prepared target writer is intentionally read-only. Its verified IP
		// may seed an empty coordinate, but it cannot replace an existing one.
		proposal = blueGreenCoordinateProposalObservation{check: obs.check, verified: true}
		proposalChecked = true
	}
	if !hadActive && proposalChecked && proposal.verified && !obs.claimed {
		return seedEmptyCoordinate(s, next, previous, hasPrevious, obs, proposal)
	}

	advanceCoordinateHealth(s, &next.MemberHealth, memberReachable)

	activeObserved, activeReachable := blueGreenActiveAddressObservation(previous, obs, proposal, proposalChecked)
	if hadActive && previous.Address != "" && activeObserved {
		advanceCoordinateHealth(s, &next.AddressHealth, activeReachable)
	}

	advanceCoordinatePhase(s, &next, previous, obs, proposal, proposalChecked, hadActive, memberReachable)
	if obs.lane == v1alpha1.BlueGreenLaneTarget {
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(s, next.WriterRoleGate, obs.role, previous, next, obs.check, obs.checked, obs.probes, obs.coordinate)
	}
	stampBlueGreenCoordinateObservation(&next, previous, hasPrevious, s.Now)
	return next
}

// advanceCoordinatePhase chooses between the active address, a gated candidate, and DNS fallback.
func advanceCoordinatePhase(s observe.Snapshot, next *v1alpha1.BlueGreenMemberCoordinateStatus, previous v1alpha1.BlueGreenMemberCoordinateStatus, obs memberObservation, proposal blueGreenCoordinateProposalObservation, proposalChecked, hadActive, memberReachable bool) {
	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	demotionFloor := unhealthyAfter(s)
	candidateSucceeded := false
	switch {
	case proposalChecked && proposal.verified && previous.Address != "" && proposal.check.Address == previous.Address:
		// The same physical address is a representation recovery, not a move.
		next.Address = previous.Address
		if next.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && next.AddressHealth.Phase == v1alpha1.HealthHealthy {
			next.ActiveCoordinate = previous.Address
			next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
		}
	case proposalChecked && proposal.verified && proposal.check.Address != previous.Address:
		// A different address cannot replace the serving wire until its own
		// health gate converges.
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, obs.label, obs.endpoint, proposal.check, true, s.Now, s.MonitorInterval, unhealthyThreshold, healthyThreshold, demotionFloor)
		candidateSucceeded = true
	}
	if !candidateSucceeded && obs.probes.Candidate.Checked && next.Candidate != nil {
		next.Candidate = advanceBlueGreenCoordinateCandidate(next.Candidate, obs.label, obs.endpoint, obs.probes.Candidate.Check, false, s.Now, s.MonitorInterval, unhealthyThreshold, healthyThreshold, demotionFloor)
	}
	if hadActive && next.AddressHealth.Phase == v1alpha1.HealthUnhealthy && memberReachable && obs.endpoint != "" {
		next.ActiveCoordinate = obs.endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSFallback
	}
	if next.CoordinatePhase == "" {
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSUnverified
	}
}

// promoteReadyBlueGreenCoordinates advances candidates that do not require a
// wire-side atomic decision. Readers may advance after their own recovery gate;
// a target writer may advance only before any Green writer is serving.
func promoteReadyBlueGreenCoordinates(s observe.Snapshot, deploymentID string, members []v1alpha1.BlueGreenMemberCoordinateStatus) []v1alpha1.BlueGreenMemberCoordinateStatus {
	if s.Resource == nil {
		return members
	}
	roles := newBlueGreenCoordinateLaneView(
		v1alpha1.BlueGreenLaneTarget,
		s.BlueGreenTargetDiscovery,
		observe.MonitorObservation{},
		observe.BlueGreenCoordinateMonitorObservation{},
		deploymentID,
	).roles
	servingGreen := s.Resource.Status.BlueGreen.Source != "" &&
		s.Resource.Status.BlueGreen.CommittedCoordinate != ""
	for index := range members {
		member := members[index]
		if member.Lane != v1alpha1.BlueGreenLaneTarget || member.Candidate == nil ||
			!blueGreenCoordinateCandidateReady(s, member.Candidate) {
			continue
		}
		switch roles[member.ObservedLabel] {
		case v1alpha1.BlueGreenSQLRoleReader:
			members[index] = promoteBlueGreenCoordinateCandidate(s, member)
		case v1alpha1.BlueGreenSQLRoleWriter:
			if servingGreen || targetWriterCandidateSplitBrain(s, member) ||
				!blueGreenWriterNonWritableReady(s, member.WriterRoleGate) ||
				!blueGreenWriterWritableReady(s, member.WriterRoleGate) {
				continue
			}
			members[index] = promoteBlueGreenCoordinateCandidate(s, member)
		}
	}
	return members
}

// promoteBlueGreenCoordinateCandidate is the one candidate-to-active state
// transition. The candidate's completed gate starts fresh health on its IP.
func promoteBlueGreenCoordinateCandidate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus) v1alpha1.BlueGreenMemberCoordinateStatus {
	if previous.Candidate == nil {
		return previous
	}
	next := copyBlueGreenMemberCoordinate(previous)
	candidate := copyBlueGreenCoordinateCandidate(*previous.Candidate)
	next.ObservedLabel = candidate.ObservedLabel
	if candidate.Endpoint != "" {
		next.Endpoint = candidate.Endpoint
	}
	next.Address = candidate.Address
	next.Port = candidate.Port
	next.ActiveCoordinate = candidate.Address
	next.CoordinatePhase = v1alpha1.BlueGreenCoordinateIPVerified
	next.Reachable = candidate.Reachable
	next.IdentityVerified = candidate.IdentityVerified
	next.AddressVerified = true
	next.ReadOnly = candidate.ReadOnly
	next.InRecovery = candidate.InRecovery
	_, healthyThreshold := healthPolicy(s)
	next.MemberHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	next.AddressHealth = confirmedHealthyStatus(healthyThreshold, s.Now)
	next.Candidate = nil
	stampBlueGreenCoordinateObservation(&next, previous, true, s.Now)
	return next
}

// advanceMissingBlueGreenMemberCoordinate preserves an omitted member while advancing only fresh target-side evidence.
func advanceMissingBlueGreenMemberCoordinate(s observe.Snapshot, previous v1alpha1.BlueGreenMemberCoordinateStatus, view blueGreenCoordinateLaneView) v1alpha1.BlueGreenMemberCoordinateStatus {
	next := copyBlueGreenMemberCoordinate(previous)
	if previous.Lane != view.lane || view.lane != v1alpha1.BlueGreenLaneTarget || !view.discovery.DiscoveryLive() {
		return next
	}
	check, checked := view.monitor.Hosts[next.ObservedLabel]
	if checked {
		advanceMissingBlueGreenCoordinateHealth(s, &next, check, view.coordinateMonitor.Hosts[next.ObservedLabel])
	}
	committedWriter := blueGreenMemberHasHost(next, committedBlueGreenCoordinate(s))
	if committedWriter {
		next.WriterRoleGate = advanceBlueGreenWriterRoleGate(
			s, next.WriterRoleGate, v1alpha1.BlueGreenSQLRoleWriter,
			previous, next, check, checked, view.coordinateMonitor.Hosts[next.ObservedLabel], view.coordinate,
		)
	}

	// Discovery absence deliberately mutates nothing here: a replica status
	// row can go silent while the instance lives, so a coordinate is never
	// reset or dropped for being unlisted. Health owns serving; the window
	// close owns cleanup.
	stampBlueGreenCoordinateObservation(&next, previous, true, s.Now)
	return next
}

// advanceCoordinateHealth moves one health record by one observation and
// keeps its observation freshness — the pair every health field advances
// through, in both the observed and the missing paths.
func advanceCoordinateHealth(s observe.Snapshot, health *v1alpha1.InstanceHealthStatus, ok bool) {
	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	demotionFloor, recoveryFloor := unhealthyAfter(s), healthyAfter(s)
	previous := *health
	*health = advanceHealth(previous, ok, unhealthyThreshold, healthyThreshold, demotionFloor, recoveryFloor, s.Now)
	refreshInstanceHealthObservation(health, previous, s.Now, s.MonitorInterval)
}

// advanceMissingBlueGreenCoordinateHealth advances health for a durable coordinate omitted from live target discovery.
func advanceMissingBlueGreenCoordinateHealth(s observe.Snapshot, next *v1alpha1.BlueGreenMemberCoordinateStatus, check observe.HostCheck, probes observe.BlueGreenMemberCoordinateObservation) {
	identityVerified := blueGreenMonitorIdentityVerified(next.ObservedLabel, next.Port, check)
	memberReachable := identityVerified && check.Reachable
	advanceCoordinateHealth(s, &next.MemberHealth, memberReachable)

	activeObserved, activeReachable := false, false
	if probes.Active.Checked {
		activeObserved = true
		active := probes.Active.Check
		activeReachable = blueGreenMonitorIdentityVerified(next.ObservedLabel, next.Port, active) &&
			active.AddressVerified && active.Address == next.Address
	} else if check.AddressVerified {
		activeObserved = true
		activeReachable = identityVerified && check.Address == next.Address
	}
	if activeObserved && next.Address != "" {
		advanceCoordinateHealth(s, &next.AddressHealth, activeReachable)
	}
	if next.AddressHealth.Phase == v1alpha1.HealthUnhealthy && memberReachable && next.Endpoint != "" {
		next.ActiveCoordinate = next.Endpoint
		next.CoordinatePhase = v1alpha1.BlueGreenCoordinateDNSFallback
	}
}

// advanceBlueGreenWriterRoleGate tracks writable and non-writable evidence for target writer handoff.
func advanceBlueGreenWriterRoleGate(s observe.Snapshot, previous v1alpha1.BlueGreenWriterRoleGateStatus, role v1alpha1.BlueGreenSQLRole, prior, current v1alpha1.BlueGreenMemberCoordinateStatus, fallback observe.HostCheck, fallbackChecked bool, probes observe.BlueGreenMemberCoordinateObservation, coordinate string) v1alpha1.BlueGreenWriterRoleGateStatus {
	next := previous
	// Closing evidence belongs to the active address; opening evidence belongs
	// to the candidate when one exists.
	active, activeChecked := blueGreenRoleProbe(prior.Port, prior.Address, fallback, fallbackChecked, probes.Active)
	var proposed observe.HostCheck
	proposedChecked := false
	if current.Candidate == nil {
		proposed, proposedChecked = active, activeChecked
	} else if probes.Candidate.Checked && probes.Candidate.Check.Address == current.Candidate.Address {
		proposed, proposedChecked = probes.Candidate.Check, true
	} else if probes.Discovered.Checked && probes.Discovered.Check.Address == current.Candidate.Address {
		proposed, proposedChecked = probes.Discovered.Check, true
	} else if fallbackChecked && fallback.AddressVerified && fallback.Address == current.Candidate.Address {
		proposed, proposedChecked = fallback, true
	}

	proposedWritable := proposedChecked && targetWriterCheckWritable(current, proposed)
	nonWritableObserved := activeChecked
	nonWritable := false
	if activeChecked {
		nonWritable = !targetWriterCheckWritable(current, active)
	} else if coordinate == "" && current.MemberHealth.Phase == v1alpha1.HealthUnhealthy {
		// Legacy batched observations could carry durable member health without
		// naming one coordinate. Ordered direct edges must not count that same
		// durable fact again for every candidate/discovered wire.
		nonWritableObserved = true
		nonWritable = true
	}
	writableObserved := proposedChecked
	if role == v1alpha1.BlueGreenSQLRoleReader && !activeChecked {
		writableObserved = false
	}

	unhealthyThreshold, healthyThreshold := healthPolicy(s)
	next.WritableStreak, next.WritableSince = advanceBlueGreenRoleCounter(
		next.WritableStreak, next.WritableSince, writableObserved, proposedWritable, healthyThreshold, s.Now,
	)
	next.NonWritableStreak, next.NonWritableSince = advanceBlueGreenRoleCounter(
		next.NonWritableStreak, next.NonWritableSince, nonWritableObserved, nonWritable, unhealthyThreshold, s.Now,
	)
	if writableObserved || nonWritableObserved {
		if !equality.Semantic.DeepEqual(previous, next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, s.Now, s.MonitorInterval) {
			observedAt := metav1.NewTime(s.Now)
			next.LastObservedAt = &observedAt
		}
	}
	return next
}

// blueGreenRoleProbe selects a dedicated coordinate probe or a compatible member probe.
func blueGreenRoleProbe(port int32, activeAddress string, fallback observe.HostCheck, fallbackChecked bool, dedicated observe.BlueGreenCoordinateProbeObservation) (observe.HostCheck, bool) {
	if dedicated.Checked {
		return dedicated.Check, true
	}
	if !fallbackChecked || (port > 0 && fallback.Port > 0 && fallback.Port != port) {
		return observe.HostCheck{}, false
	}
	if activeAddress != "" && fallback.AddressVerified && fallback.Address != activeAddress {
		return observe.HostCheck{}, false
	}
	return fallback, true
}

// advanceBlueGreenRoleCounter advances one role streak only when the role was actually observed.
func advanceBlueGreenRoleCounter(streak int32, since *metav1.Time, observed, success bool, threshold int32, now time.Time) (int32, *metav1.Time) {
	if !observed {
		return streak, copyMetaTime(since)
	}
	if !success {
		return 0, nil
	}
	if since == nil {
		value := metav1.NewTime(now)
		since = &value
	}
	return cappedIncrement(streak, threshold), copyMetaTime(since)
}

// blueGreenWriterWritableReady reports whether writable evidence crossed its count, time, and freshness gates.
func blueGreenWriterWritableReady(s observe.Snapshot, gate v1alpha1.BlueGreenWriterRoleGateStatus) bool {
	_, threshold := healthPolicy(s)
	return gate.WritableStreak >= threshold && gate.WritableSince != nil && healthFresh(s, gate.LastObservedAt) &&
		s.Now.Sub(gate.WritableSince.Time) >= healthyAfter(s)
}

// blueGreenWriterNonWritableReady reports whether non-writable evidence crossed its count, time, and freshness gates.
func blueGreenWriterNonWritableReady(s observe.Snapshot, gate v1alpha1.BlueGreenWriterRoleGateStatus) bool {
	threshold, _ := healthPolicy(s)
	return gate.NonWritableStreak >= threshold && gate.NonWritableSince != nil && healthFresh(s, gate.LastObservedAt) &&
		s.Now.Sub(gate.NonWritableSince.Time) >= unhealthyAfter(s)
}

type blueGreenCoordinateProposalObservation struct {
	check    observe.HostCheck
	verified bool
}

// blueGreenCoordinateProposal selects the first identity- and role-verified coordinate proposal.
func blueGreenCoordinateProposal(obs memberObservation) (blueGreenCoordinateProposalObservation, bool) {
	lane, label, endpoint, port, role := obs.lane, obs.label, obs.endpoint, obs.port, obs.role
	fallback, fallbackChecked, probes := obs.check, obs.checked, obs.probes
	// Prefer the endpoint-bound discovery probe, then an existing candidate,
	// then the active wire. The generic member check is the last fallback.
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

// blueGreenActiveAddressObservation derives whether the current active address was observed and remained reachable.
func blueGreenActiveAddressObservation(previous v1alpha1.BlueGreenMemberCoordinateStatus, obs memberObservation, proposal blueGreenCoordinateProposalObservation, proposalChecked bool) (bool, bool) {
	label, port := obs.label, obs.port
	fallback, fallbackChecked, probes := obs.check, obs.checked, obs.probes
	if probes.Active.Checked {
		check := probes.Active.Check
		return true, check.Reachable && check.AddressVerified && check.Address == previous.Address &&
			blueGreenMonitorIdentityVerified(label, port, check)
	}
	if previous.CoordinatePhase == v1alpha1.BlueGreenCoordinateDNSFallback && proposalChecked && proposal.check.Address == previous.Address {
		return true, proposal.check.AddressVerified && proposal.check.Address == previous.Address &&
			blueGreenMonitorIdentityVerified(label, port, proposal.check)
	}
	if fallbackChecked {
		if fallback.AddressVerified && fallback.Address == previous.Address {
			return true, blueGreenMonitorIdentityVerified(label, port, fallback)
		}
		if fallback.AddressVerified && fallback.Address != previous.Address {
			return true, false
		}
	}
	return false, false
}

// advanceBlueGreenCoordinateCandidate debounces a replacement address without disturbing the serving coordinate.
func advanceBlueGreenCoordinateCandidate(previous *v1alpha1.BlueGreenCoordinateCandidateStatus, label, endpoint string, check observe.HostCheck, success bool, now time.Time, monitorInterval time.Duration, unhealthyThreshold, healthyThreshold int32, failureFloor time.Duration) *v1alpha1.BlueGreenCoordinateCandidateStatus {
	if previous == nil && !success {
		return nil
	}
	// A changed address starts a new gate; failures without a replacement
	// address continue debouncing the existing candidate.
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
		// Success and failure streaks are mutually exclusive so stale evidence
		// cannot satisfy both promotion and removal.
		next.Gate.FailureStreak = 0
		next.Gate.FailingSince = nil
		if next.Gate.SucceedingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.SucceedingSince = &value
		}
		next.Gate.SuccessStreak = cappedIncrement(next.Gate.SuccessStreak, healthyThreshold)
	} else {
		next.Gate.SuccessStreak = 0
		next.Gate.SucceedingSince = nil
		if next.Gate.FailingSince == nil {
			value := metav1.NewTime(now)
			next.Gate.FailingSince = &value
		}
		next.Gate.FailureStreak = cappedIncrement(next.Gate.FailureStreak, unhealthyThreshold)
	}
	if candidateGateChanged(beforeGate, next.Gate) || shouldRefreshHealthTimestamp(beforeGate.LastObservedAt, now, monitorInterval) {
		value := metav1.NewTime(now)
		next.Gate.LastObservedAt = &value
	}
	if !sameCandidate || !sameBlueGreenCandidateFacts(*previous, next) {
		value := metav1.NewTime(now)
		next.ObservedAt = &value
	}
	if !success && next.Gate.FailureStreak >= unhealthyThreshold && next.Gate.FailingSince != nil && now.Sub(next.Gate.FailingSince.Time) >= failureFloor {
		return nil
	}
	return &next
}

// blueGreenCoordinateCandidateReady requires both the saved count and elapsed
// time before a replacement coordinate can be used.
func blueGreenCoordinateCandidateReady(s observe.Snapshot, candidate *v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	if candidate == nil || !candidate.Reachable || !candidate.IdentityVerified || !candidate.RoleVerified ||
		candidate.Gate.SucceedingSince == nil || !healthFresh(s, candidate.Gate.LastObservedAt) {
		return false
	}
	_, healthyThreshold := healthPolicy(s)
	return candidate.Gate.SuccessStreak >= healthyThreshold && s.Now.Sub(candidate.Gate.SucceedingSince.Time) >= healthyAfter(s)
}

// coordinateIndexByLabel finds the unused durable coordinate carrying the same lane and label.
func coordinateIndexByLabel(members []v1alpha1.BlueGreenMemberCoordinateStatus, consumed map[int]bool, lane v1alpha1.BlueGreenLane, label string) int {
	for index := range members {
		if !consumed[index] && members[index].Lane == lane && members[index].ObservedLabel == label {
			return index
		}
	}
	return -1
}

// coordinateAliasIndex finds the unique unused prior alias at the same verified address and port.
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

// coordinateClaimedByCurrentMember reports whether another current member already owns the observed address.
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

// blueGreenMonitorIdentityVerified requires a clean probe from the expected member and port.
func blueGreenMonitorIdentityVerified(label string, port int32, check observe.HostCheck) bool {
	return check.Err == "" && check.Reachable && check.Identity == label && check.Address != "" && check.Port > 0 && (port <= 0 || check.Port == port)
}

// blueGreenMonitorRoleMatches requires the probe's writable state to match the discovered SQL role.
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

// blueGreenDiscoveryPort chooses the discovery port and falls back to the CR database port.
func blueGreenDiscoveryPort(s observe.Snapshot, discovery observe.DiscoveryObservation) int32 {
	if discovery.Port > 0 {
		return discovery.Port
	}
	if s.Resource != nil && s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

// confirmedHealthyStatus creates a durable health value already beyond the recovery threshold.
func confirmedHealthyStatus(healthyThreshold int32, now time.Time) v1alpha1.InstanceHealthStatus {
	value := metav1.NewTime(now)
	return v1alpha1.InstanceHealthStatus{
		Phase:           v1alpha1.HealthHealthy,
		RecoveryStreak:  healthyThreshold,
		RecoveringSince: &value,
		LastObservedAt:  value.DeepCopy(),
	}
}

// refreshInstanceHealthObservation refreshes health observation time only at the shared monitor boundary.
func refreshInstanceHealthObservation(next *v1alpha1.InstanceHealthStatus, previous v1alpha1.InstanceHealthStatus, now time.Time, interval time.Duration) {
	if healthStateChanged(previous, *next) || shouldRefreshHealthTimestamp(previous.LastObservedAt, now, interval) {
		value := metav1.NewTime(now)
		next.LastObservedAt = &value
	}
}

// stampBlueGreenCoordinateObservation stamps a coordinate only when its durable facts changed or became stale.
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

// candidateGateChanged compares the candidate's debouncing counters and timestamps.
func candidateGateChanged(a, b v1alpha1.BlueGreenCandidateGateStatus) bool {
	left, right := a, b
	left.LastObservedAt, right.LastObservedAt = nil, nil
	return !equality.Semantic.DeepEqual(left, right)
}

// sameBlueGreenCandidateFacts compares candidate facts while ignoring observation timestamp churn.
func sameBlueGreenCandidateFacts(a, b v1alpha1.BlueGreenCoordinateCandidateStatus) bool {
	left, right := a, b
	left.ObservedAt, right.ObservedAt = nil, nil
	return equality.Semantic.DeepEqual(left, right)
}

// sortBlueGreenCoordinates orders coordinates deterministically by lane, label, and endpoint.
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

// copyBlueGreenMemberCoordinate deep-copies one durable member coordinate and nested status values.
func copyBlueGreenMemberCoordinate(input v1alpha1.BlueGreenMemberCoordinateStatus) v1alpha1.BlueGreenMemberCoordinateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.MemberHealth = copyInstanceHealthStatus(input.MemberHealth)
	out.AddressHealth = copyInstanceHealthStatus(input.AddressHealth)
	if input.Candidate != nil {
		candidate := copyBlueGreenCoordinateCandidate(*input.Candidate)
		out.Candidate = &candidate
	}
	out.WriterRoleGate.WritableSince = copyMetaTime(input.WriterRoleGate.WritableSince)
	out.WriterRoleGate.NonWritableSince = copyMetaTime(input.WriterRoleGate.NonWritableSince)
	out.WriterRoleGate.LastObservedAt = copyMetaTime(input.WriterRoleGate.LastObservedAt)
	return out
}

// copyBlueGreenCoordinateCandidate deep-copies a replacement coordinate candidate.
func copyBlueGreenCoordinateCandidate(input v1alpha1.BlueGreenCoordinateCandidateStatus) v1alpha1.BlueGreenCoordinateCandidateStatus {
	out := input
	out.ObservedAt = copyMetaTime(input.ObservedAt)
	out.Gate.SucceedingSince = copyMetaTime(input.Gate.SucceedingSince)
	out.Gate.FailingSince = copyMetaTime(input.Gate.FailingSince)
	out.Gate.LastObservedAt = copyMetaTime(input.Gate.LastObservedAt)
	return out
}

// copyInstanceHealthStatus deep-copies one durable health status.
func copyInstanceHealthStatus(input v1alpha1.InstanceHealthStatus) v1alpha1.InstanceHealthStatus {
	out := input
	out.FailingSince = copyMetaTime(input.FailingSince)
	out.RecoveringSince = copyMetaTime(input.RecoveringSince)
	out.LastObservedAt = copyMetaTime(input.LastObservedAt)
	return out
}

// copyMetaTime copies a Kubernetes timestamp pointer without aliasing it.
func copyMetaTime(input *metav1.Time) *metav1.Time {
	if input == nil {
		return nil
	}
	return input.DeepCopy()
}

// findBlueGreenRoles converts current cluster role facts into the only
// writer/reader grouping used by the Blue/Green state machine. AWS identity
// relations are deliberately absent: source and target member counts and
// roles are independent.
func findBlueGreenRoles(s observe.Snapshot, evidence EvidenceVerdict, view observe.BlueGreenObservation, coordinates *v1alpha1.BlueGreenCoordinateSetStatus) blueGreenRoles {
	blueWriter := evidence.Writer
	blueReaders := append([]string(nil), evidence.Readers...)
	if blueWriter == "" && s.Resource != nil {
		blueWriter = s.Resource.Status.Topology.Writer
		blueReaders = append([]string(nil), s.Resource.Status.Topology.Readers...)
	}

	targetWriter := view.TargetWriter
	writerCoordinate, writerFound := targetCoordinateByLabel(coordinates, targetWriter)
	certain := targetWriter != "" && writerFound && targetWriterCoordinateUsable(s, writerCoordinate)

	greenReaders := make([]string, 0, len(view.TargetMembers))
	for name := range view.TargetMembers {
		if name == targetWriter {
			continue
		}
		if member, ok := targetCoordinateByLabel(coordinates, name); ok && targetReaderCoordinateUsable(s, member) {
			greenReaders = append(greenReaders, name)
		}
	}
	// A live one-pass omission may keep only a reader already serving on the
	// Green wire. Current SQL still owns every new admission.
	if coordinates != nil {
		for _, member := range coordinates.Members {
			if member.Lane != v1alpha1.BlueGreenLaneTarget || member.ObservedLabel == targetWriter ||
				!targetReaderCoordinateUsable(s, member) ||
				!publishedReaderHasCoordinate(s, member) || containsString(greenReaders, member.ObservedLabel) {
				continue
			}
			greenReaders = append(greenReaders, member.ObservedLabel)
		}
	}
	blueReaders = uniqueSortedNamesExcluding(blueReaders, blueWriter)
	sort.Strings(greenReaders)

	groups := BlueGreenRoleGroups{
		Reader: BlueGreenRoleGroup{Blue: blueReaders, Green: greenReaders},
	}
	if blueWriter != "" {
		groups.Writer.Blue = []string{blueWriter}
	}
	if targetWriter != "" {
		groups.Writer.Green = []string{targetWriter}
	}
	return blueGreenRoles{Groups: groups, TargetWriter: targetWriter, Certain: certain}
}

// targetCoordinateByLabel finds a target-lane coordinate by observed member label.
func targetCoordinateByLabel(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, label string) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil || label == "" {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	for _, member := range coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneTarget && member.ObservedLabel == label {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}

// targetCoordinateByHost finds a target-lane coordinate by any serving host representation.
func targetCoordinateByHost(coordinates *v1alpha1.BlueGreenCoordinateSetStatus, host string) (v1alpha1.BlueGreenMemberCoordinateStatus, bool) {
	if coordinates == nil || host == "" {
		return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
	}
	for _, member := range coordinates.Members {
		if member.Lane == v1alpha1.BlueGreenLaneTarget && blueGreenMemberHasHost(member, host) {
			return member, true
		}
	}
	return v1alpha1.BlueGreenMemberCoordinateStatus{}, false
}

// blueGreenMemberHasHost reports whether a member exposes the supplied active, endpoint, or address host.
func blueGreenMemberHasHost(member v1alpha1.BlueGreenMemberCoordinateStatus, host string) bool {
	return host != "" && (host == member.ActiveCoordinate || host == member.Address || host == member.Endpoint)
}

// committedBlueGreenCoordinate returns the coordinate currently committed by durable blue/green status.
func committedBlueGreenCoordinate(s observe.Snapshot) string {
	if s.Resource == nil {
		return ""
	}
	return s.Resource.Status.BlueGreen.CommittedCoordinate
}

// targetCoordinateHost returns the member's active coordinate with endpoint fallback.
func targetCoordinateHost(member v1alpha1.BlueGreenMemberCoordinateStatus) string {
	if member.ActiveCoordinate != "" {
		return member.ActiveCoordinate
	}
	return member.Endpoint
}

// targetCoordinateUsable is the shared core of both role predicates: a
// routable host, a verified identity, and durably fresh member health. The
// role wrappers add only what distinguishes a writer from a reader.
func targetCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return targetCoordinateHost(member) != "" && member.IdentityVerified &&
		healthPhaseFresh(s, member.MemberHealth, v1alpha1.HealthHealthy)
}

// targetWriterCoordinateUsable applies writer-specific recovery rules to a usable target coordinate.
func targetWriterCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return member.Candidate == nil && targetCoordinateUsable(s, member) && !member.InRecovery
}

// targetReaderCoordinateUsable applies reader-specific candidate rules to a usable target coordinate.
func targetReaderCoordinateUsable(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	return targetCoordinateUsable(s, member) && member.InRecovery
}

// publishedReaderHasCoordinate reports whether the published reader wire already contains the coordinate.
func publishedReaderHasCoordinate(s observe.Snapshot, member v1alpha1.BlueGreenMemberCoordinateStatus) bool {
	for _, host := range s.Published.Reader.Desired.BackendHosts {
		if host == member.ActiveCoordinate || host == member.Address || host == member.Endpoint {
			return true
		}
	}
	return false
}

// uniqueSortedNamesExcluding deduplicates and sorts names while excluding one member.
func uniqueSortedNamesExcluding(names []string, excluded string) []string {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		if name != "" && name != excluded {
			set[name] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for name := range set {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
