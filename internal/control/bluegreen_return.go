// Blue/green completion and source-name return.
package control

import (
	"net"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// terminalCompletionSource keeps a real terminal observation ahead of a
// prior source and uses the caller's fallback only when this pass has none.
func terminalCompletionSource(signals blueGreenSignals, current, fallback string) string {
	switch {
	case signals.metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted:
		return completionMetadataFunc
	case signals.completed && signals.immediateRDS:
		return completionImmediateRDS
	case current != "":
		return current
	default:
		return fallback
	}
}

// completionEvidenceAt returns only a conclusive, deployment-scoped terminal
// observation. MetadataFunc is authoritative when available; the one-shot RDS
// result supplies the timestamp only when that function abstained.
func completionEvidenceAt(s observe.Snapshot, signals blueGreenSignals) time.Time {
	metadata := signals.metadata
	if metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted {
		return metadata.ObservedAt
	}
	if !signals.immediateRDS {
		return time.Time{}
	}
	if !s.RDS.ObservedAt.IsZero() {
		return s.RDS.ObservedAt
	}
	if s.Resource != nil && s.Resource.Status.RDS.BluegreenRefreshedAt != nil {
		return s.Resource.Status.RDS.BluegreenRefreshedAt.Time
	}
	return time.Time{}
}

// returnToSource is the post-completion name cleanup. The core SQL
// checkpoint must be newer than completion and every source endpoint must
// pass identity, role, and durable health validation. The old direct IP is
// diagnostic state, not a return gate: a legitimate address change must not
// strand traffic on the temporary Green coordinate.
func returnToSource(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) BlueGreenVerdict {
	if verdict.Committed == "" {
		// Completed without us ever moving: nothing to clean up.
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted, CompletionSource: verdict.CompletionSource}
	}
	writer, reader, _, ok := sourceReturnTargets(s, verdict, health, completedAt)
	if !ok {
		verdict.Phase = v1alpha1.BlueGreenSettling
		verdict.Target = reloadWriterTarget(s, verdict.Committed)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict
	}
	verdict.Phase = v1alpha1.BlueGreenSettling
	verdict.ReturnMode = v1alpha1.BlueGreenReturnReload
	verdict.Source = writer.Desired.BackendHosts[0]
	verdict.Target = writer
	verdict.Reader = reader
	return verdict
}

// sourceReturnTargets starts source-name return only after endpoint handoff and a newer SQL checkpoint.
func sourceReturnTargets(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, completedAt time.Time) (RoleTarget, RoleTarget, bool, bool) {
	writerAnswer, writerSample, answered := s.DirectLevels.Projected(observe.DirectLaneHandoff, clusterWriterProbeName, "cluster")
	// Completion starts inspection; the cluster writer endpoint must also
	// answer from the committed Green group before names may return.
	if !answered || !jumpTwoSampleFresh(s, writerSample, completedAt) || !writable(writerAnswer) ||
		!publishedGroupAddress(s, []string{verdict.Committed}, writerAnswer) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	// The source names are accepted only from SQL observed after completion,
	// never from the checkpoint that preceded the switchover.
	if s.Resource == nil || completedAt.IsZero() || s.Resource.Status.Topology.LastDiscovery.ObservedAt == nil ||
		!s.Resource.Status.Topology.LastDiscovery.ObservedAt.Time.After(completedAt) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	// The monitor still reflects the durable checkpoint when live SQL changes
	// in this pass. Save that SQL first, then validate both roles next pass.
	if sourceTopologyChangedThisPass(s) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	return checkpointReturnTargets(s, health, true)
}

// checkpointReturnTargets builds source writer and reader targets from
// durable discovery. Normal completion verifies the current monitor and
// health facts; the hard timeout deliberately skips those gates before
// handing an instance-endpoint wire back to ordinary control.
func checkpointReturnTargets(s observe.Snapshot, health HealthVerdict, verify bool) (RoleTarget, RoleTarget, bool, bool) {
	if s.Resource == nil {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	checkpoint := s.Resource.Status.Topology.LastDiscovery
	writerEndpoint := checkpoint.Endpoints[checkpoint.Writer]
	if checkpoint.Writer == "" || writerEndpoint == "" {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	writer := reloadWriterTarget(s, writerEndpoint)
	if !verify {
		readers := map[string]string{}
		for _, name := range checkpoint.Readers {
			if name != "" && name != checkpoint.Writer && checkpoint.Endpoints[name] != "" {
				readers[name] = checkpoint.Endpoints[name]
			}
		}
		return writer, readerTargetFromHosts(s, sortedHosts(readers), writer), true, true
	}
	check, sample, ok := s.DirectLevels.Projected(observe.DirectLaneSource, checkpoint.Writer, "instance")
	if !ok || !jumpTwoSampleFresh(s, sample, time.Time{}) || !check.Reachable || check.ReadOnly || check.InRecovery ||
		!health.Healthy(s, checkpoint.Writer) {
		return RoleTarget{}, RoleTarget{}, false, false
	}
	reader, settled := returnReaderTarget(s, checkpoint, writer, health)
	return writer, reader, settled, true
}

// returnReaderTarget is the whole reader return in one decision, from
// durable inputs only — the post-completion checkpoint and the floored
// health verdicts — so a restart replays the exact same answer. Two proofs,
// one jump. First, the reader endpoint (cluster-ro) must answer from a
// coordinate proved by the serving Green group or the restored source
// reader group: the cluster endpoints are the owner-designated proof that
// AWS finished the endpoint handoff, so an answer outside both groups means
// the old world is still routing. Second,
// every restored reader name must have resolved by the durable health law
// alone — Healthy joins, Unhealthy is excluded, anything else holds the
// published green wire whole; reads keep flowing on the healthy IPs. A
// writer answering the reader endpoint is conclusive only when the
// restored group resolved to nothing — the true no-reader cluster. An
// extra reload onto the writer is never free: a reconnect storm, skewed
// balancing, and load on the busiest backend.
func returnReaderTarget(s observe.Snapshot, checkpoint v1alpha1.DiscoveryStatus, writer RoleTarget, health HealthVerdict) (RoleTarget, bool) {
	answer, answerSample, answered := s.DirectLevels.Projected(observe.DirectLaneHandoff, clusterReaderProbeName, "cluster-ro")
	if !answered || !jumpTwoSampleFresh(s, answerSample, time.Time{}) || !answer.Reachable {
		return keepPublished(s.Published.Reader), false
	}
	restored := map[string]string{}
	unresolved := false
	for _, name := range checkpoint.Readers {
		if name == "" || name == checkpoint.Writer || checkpoint.Endpoints[name] == "" {
			continue
		}
		switch {
		case health.Healthy(s, name):
			restored[name] = checkpoint.Endpoints[name]
		case health.Unhealthy(s, name):
			// Confirmedly dead: the durable law resolved it out.
		default:
			unresolved = true
		}
	}
	if !answer.InRecovery {
		if !unresolved && len(restored) == 0 {
			target := readerTargetFromHosts(s, nil, writer)
			if slices.Equal(s.Published.Reader.Desired.BackendHosts, target.Desired.BackendHosts) ||
				publishedGroupAddress(s, s.Published.Reader.Desired.BackendHosts, answer) {
				return target, true
			}
		}
		return keepPublished(s.Published.Reader), false
	}
	if unresolved || len(restored) == 0 {
		return keepPublished(s.Published.Reader), false
	}
	target := readerTargetFromHosts(s, sortedHosts(restored), writer)
	if slices.Equal(s.Published.Reader.Desired.BackendHosts, target.Desired.BackendHosts) {
		// The jump already happened; replaying the same answer settles it.
		return target, true
	}
	endpointReady := publishedGroupAddress(s, s.Published.Reader.Desired.BackendHosts, answer)
	for name := range restored {
		check, sample, ok := s.DirectLevels.Projected(observe.DirectLaneSource, name, "instance")
		endpointReady = endpointReady || ok && jumpTwoSampleFresh(s, sample, time.Time{}) && check.Reachable && check.InRecovery &&
			check.Address == answer.Address && check.Port == answer.Port
	}
	if !endpointReady {
		return keepPublished(s.Published.Reader), false
	}
	return target, true
}

// publishedGroupAddress reports whether an endpoint answered from a coordinate
// the given wire group serves now. DNS representations use only this pass's
// verified target probe; durable candidates cannot prove endpoint handoff.
func publishedGroupAddress(s observe.Snapshot, hosts []string, answer observe.HostCheck) bool {
	if !answer.Reachable || answer.Address == "" || answer.Port <= 0 {
		return false
	}
	published := map[string]bool{}
	for _, host := range hosts {
		if bare, _, err := net.SplitHostPort(host); err == nil {
			host = bare
		}
		published[host] = true
	}
	if published[answer.Address] && answer.Port == backendPort(s) {
		return true
	}
	if s.Resource == nil || s.Resource.Status.BlueGreen.Coordinates == nil {
		return false
	}
	for _, member := range s.Resource.Status.BlueGreen.Coordinates.Members {
		if member.Lane != v1alpha1.BlueGreenLaneTarget {
			continue
		}
		host := targetCoordinateHost(member)
		if bare, _, err := net.SplitHostPort(host); err == nil {
			host = bare
		}
		if !published[host] {
			continue
		}
		for _, slot := range []string{"active", "candidate", "discovered", "dns"} {
			if check, _, ok := s.DirectLevels.Projected(observe.DirectLaneTarget, member.ObservedLabel, slot); ok &&
				check.Reachable && check.Address == answer.Address && check.Port == answer.Port {
				return true
			}
		}
	}
	return false
}

// sourceTopologyChangedThisPass reports a topology fact change while ignoring observation timestamps.
func sourceTopologyChangedThisPass(s observe.Snapshot) bool {
	if s.Resource == nil {
		return false
	}
	prior := s.Resource.Status.Topology.LastDiscovery
	current := reportDiscoveryCheckpoint(s)
	prior.ObservedAt = nil
	current.ObservedAt = nil
	return !equality.Semantic.DeepEqual(prior, current)
}

// continueSourceReturn replays the durable return command through publish, exact ack, and terminal evidence.
func continueSourceReturn(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict, signals blueGreenSignals) BlueGreenVerdict {
	var writer, reader RoleTarget
	var readerSettled, ok bool
	switch verdict.ReturnMode {
	case v1alpha1.BlueGreenReturnReload:
		// ReturnMode and LastDiscovery first land in the same checkpoint. A
		// live topology change lands before its monitor pass, so hold both roles
		// until the next pass can validate and replace the whole return command.
		if !sourceTopologyChangedThisPass(s) {
			writer, reader, readerSettled, ok = checkpointReturnTargets(
				s, health, verdict.CompletionSource != completionSwitchTimeout,
			)
		}
		if ok {
			verdict.Source = writer.Desired.BackendHosts[0]
		}
	case v1alpha1.BlueGreenReturnSwitch:
		writer = switchWriterTarget(s, verdict.Source)
		if s.Resource != nil && writer.Publish {
			reader, readerSettled = returnReaderTarget(s, s.Resource.Status.Topology.LastDiscovery, writer, health)
			ok = true
		}
	default:
		// Unknown durable commands fail closed: keep ownership and the current
		// wire rather than guessing which connection semantics were intended.
		verdict.Phase = v1alpha1.BlueGreenWaiting
		return verdict
	}

	if !ok {
		// ReturnMode is the durable Jump 2 command. A partial asynchronous
		// snapshot cannot move that cursor backward; keep the published Green
		// routes while the remaining canonical endpoint facts arrive.
		verdict.Phase = v1alpha1.BlueGreenSettling
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		return verdict
	}
	// The reader must have jumped — a held wire never closes the record,
	// and no timer may close it before the jump published: closing early
	// would hand the migration to the ordinary machine as extra reloads.
	// The wire keeps serving on green either way; only observation waits.
	if !readerSettled {
		verdict.Target = writer
		verdict.Reader = reader
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	// Payload equality proves both roles were published as one return decision;
	// generation and contract dialect are intentionally compared elsewhere.
	writerMatches := publishedDesiredMatches(s.Published.Writer, writer)
	readerMatches := publishedDesiredMatches(s.Published.Reader, reader)
	if !writerMatches || !readerMatches {
		verdict.Target = writer
		verdict.Reader = reader
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	// Exact Pod acknowledgements close the apply barrier. A matching ConfigMap
	// alone is not enough to end the window.
	if !roleWorkloadConverged(s.Published.Writer, s.Workloads.Writer) ||
		!roleWorkloadConverged(s.Published.Reader, s.Workloads.Reader) {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	// Keep the window durable until the terminal source still agrees after all
	// wire and acknowledgement checks.
	if !signals.completed && verdict.CompletionSource != completionSwitchTimeout {
		verdict.Target = keepPublished(s.Published.Writer)
		verdict.Reader = keepPublished(s.Published.Reader)
		verdict.Phase = v1alpha1.BlueGreenSettling
		return verdict
	}
	if verdict.CompletionSource == completionSwitchTimeout {
		// The hard deadline already chose the terminal source. Preserve it
		// after the forced name payload reaches every Pod.
	} else {
		verdict.CompletionSource = terminalCompletionSource(signals, verdict.CompletionSource, "")
	}
	verdict.Phase = v1alpha1.BlueGreenSettled
	verdict.Target = RoleTarget{}
	verdict.Reader = RoleTarget{}
	return verdict
}

// publishedDesiredMatches compares routing payloads while excluding generation and negotiated dialect.
func publishedDesiredMatches(published observe.RolePublished, target RoleTarget) bool {
	if !published.Exists || !target.Publish {
		return false
	}
	current := published.Desired
	want := target.Desired
	current.DesiredGeneration = 0
	want.DesiredGeneration = 0
	// Scenario targets are built before the negotiated contract dialect is
	// attached by Decide. The return state machine owns routing/config equality;
	// upgrade planning owns dialect changes. Compare against the dialect already
	// on the durable published payload, then require its exact agent ack below.
	want.ContractVersion = current.ContractVersion
	return equality.Semantic.DeepEqual(current, want)
}

// failedWindow implements the FAILED transition:
//   - before any commit: stop — nothing moved, close the window;
//   - after the commit: wait until the source observes healthy, then go
//     back to it physically (pause-kill-reload-resume, unlike the
//     completed-path name cleanup) and finish;
//   - the return itself closes the window, so a FAILED echo afterwards
//     never reaches this code — the window is already gone.
func failedWindow(s observe.Snapshot, verdict BlueGreenVerdict, health HealthVerdict) BlueGreenVerdict {
	if verdict.Committed == "" {
		return BlueGreenVerdict{Phase: v1alpha1.BlueGreenCompleted}
	}
	if !sourceHealthy(s, verdict.Source, health) {
		verdict.Phase = v1alpha1.BlueGreenWaiting
		return verdict
	}
	verdict.Phase = v1alpha1.BlueGreenSettling
	verdict.ReturnMode = v1alpha1.BlueGreenReturnSwitch
	verdict.Target = switchWriterTarget(s, verdict.Source)
	return verdict
}

// sourceHealthy requires saved health and a current writable check. Health
// alone only debounces reachability and cannot prove write capability.
func sourceHealthy(s observe.Snapshot, sourceHost string, health HealthVerdict) bool {
	name := instanceNameOf(sourceHost)
	check, _, ok := s.DirectLevels.Projected(observe.DirectLaneSource, name, "instance")
	return health.Healthy(s, name) && ok && writable(check)
}

// jumpTwoSampleFresh rejects any direct fact older than terminal completion
// or the post-completion source discovery checkpoint, whichever is later.
func jumpTwoSampleFresh(s observe.Snapshot, sample observe.DirectSample, completedAt time.Time) bool {
	floor := completedAt
	if s.Resource != nil {
		if discovered := s.Resource.Status.Topology.LastDiscovery.ObservedAt; discovered != nil && discovered.Time.After(floor) {
			floor = discovered.Time
		}
		if metadata := s.Resource.Status.BlueGreen.MetadataFunc; metadata != nil &&
			metadata.State == v1alpha1.BlueGreenMetadataFuncCompleted && metadata.ObservedAt != nil && metadata.ObservedAt.Time.After(floor) {
			floor = metadata.ObservedAt.Time
		}
		if s.Resource.Status.BlueGreen.CompletionSource != "" && s.Resource.Status.RDS.BluegreenRefreshedAt != nil &&
			s.Resource.Status.RDS.BluegreenRefreshedAt.Time.After(floor) {
			floor = s.Resource.Status.RDS.BluegreenRefreshedAt.Time
		}
	}
	return !floor.IsZero() && !sample.ObservedAt.Before(floor)
}
