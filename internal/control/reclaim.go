// T2 recovery for serving Pods that do not converge to a published generation.
package control

import (
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// defaultPodReclaim is T2: how long after a publish a serving Pod has to
// converge before the operator deletes it (spec.agent.podReclaimTimeout).
const defaultPodReclaim = 30 * time.Second

// decideReclaim names the Pods to delete: a serving (non-deleting) Pod that
// has NOT acked the published generation for its role (no ack, an older
// generation, or an error ack), once T2 has elapsed since BOTH the Pod was
// created AND the generation was published. A stuck pause phase shows up here
// as non-convergence; a holding ack IS convergence and is left alone.
//
// T2 runs from the later of Pod creation and generation-publish time:
// measuring from Pod age alone would reclaim an hour-old, still-serving Pod
// the instant a new generation is published. A missing publish timestamp
// cannot start this destructive clock.
//
// ReclaimTarget identifies a Pod to delete for T2 reclaim. The UID makes the
// delete safe against a same-name replacement: apply deletes only if the UID
// still matches, so a Pod already replaced is never mistakenly torn down.
type ReclaimTarget struct {
	Name string
	UID  string
	Role string
}

// decideReclaim returns the Pods to delete this pass and the soonest time
// until an unconverged Pod crosses T2 (0 = none pending), so control can
// requeue right after the deadline even when the discovery interval is longer.
//
// T2 reclaim is a destructive action, so it is deliberately conservative:
//   - fail-closed: a role with no known publish time is skipped entirely — the
//     T2 clock cannot be trusted, so nothing is reclaimed.
//   - availability: at least one Ready Pod is kept serving per role, so a
//     common failure (every agent stuck) never tears the whole role down.
func decideReclaim(s observe.Snapshot) ([]ReclaimTarget, time.Duration) {
	t2 := s.Resource.Spec.Agent.PodReclaimTimeout.Duration
	if t2 <= 0 {
		t2 = defaultPodReclaim
	}
	var reclaim []ReclaimTarget
	var nextDeadline time.Duration
	roles := []struct {
		name      string
		published observe.RolePublished
		workload  observe.RoleWorkload
	}{
		{contract.RoleWriter, s.Published.Writer, s.Workloads.Writer},
		{contract.RoleReader, s.Published.Reader, s.Workloads.Reader},
	}
	for _, role := range roles {
		if !role.published.Exists {
			continue
		}
		// Fail-closed: without a publish time the destructive T2 gate cannot be
		// trusted, so nothing in this role is reclaimed.
		if role.published.PublishedAt.IsZero() {
			continue
		}
		generation := role.published.Desired.DesiredGeneration
		// Count the Ready, non-deleting Pods so removing a stuck one never
		// drops the role to zero Ready.
		readyRemaining := 0
		for _, pod := range role.workload.Pods {
			if pod.Ready && !pod.Deleting {
				readyRemaining++
			}
		}
		for _, pod := range role.workload.Pods {
			if pod.Deleting {
				continue
			}
			converged := pod.HasAck &&
				pod.Ack.AppliedGeneration == generation &&
				pod.Ack.State != contract.AckStateError
			if converged {
				continue
			}
			// Grace runs from the later of creation and publish.
			grace := laterOf(pod.CreatedAt, role.published.PublishedAt)
			if elapsed := s.Now.Sub(grace); elapsed < t2 {
				// Not yet expired: remember when it will, so control requeues
				// right after the deadline.
				if remaining := t2 - elapsed; nextDeadline == 0 || remaining < nextDeadline {
					nextDeadline = remaining
				}
				continue
			}
			// Expired and stuck. Keep the last Ready Pod: deleting a serving
			// Pod with no healthy sibling would drop the role to zero Ready.
			if pod.Ready && readyRemaining <= 1 {
				continue
			}
			if pod.Ready {
				readyRemaining--
			}
			reclaim = append(reclaim, ReclaimTarget{Name: pod.Name, UID: pod.UID, Role: role.name})
		}
	}
	return reclaim, nextDeadline
}

// laterOf returns the later of two times; a zero time loses to any set time.
func laterOf(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
