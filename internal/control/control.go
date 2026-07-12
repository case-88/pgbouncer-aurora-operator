// The single decision entrypoint and the only place scenario priority
// lives. Decide takes one Snapshot and returns one complete Decision;
// scenario files never read or override each other's results.
//
// Priority: blue/green confirmed > failover > reader fallback >
// reader delete > reader add > steady state. A lower-priority scenario is
// not lost — it is recomputed from the same facts once the higher one ends.
package control

import (
	"sort"
	"time"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// RoleTarget is one role's complete outcome: whether to publish and the
// full payload (without a generation — apply owns that bookkeeping).
type RoleTarget struct {
	Publish bool
	Desired contract.Desired
}

// Decision is the complete verdict of one pass: role targets, the status
// projection, and the requeue pace. apply and runtime execute it without
// recomputing any of it (invariant 10).
type Decision struct {
	Evidence EvidenceVerdict
	Writer   RoleTarget
	Reader   RoleTarget
	// ManageWorkloads asks apply to converge the two fixed Deployments
	// and Services (their shape depends only on the spec).
	ManageWorkloads bool
	// Status is the full projection to copy onto the CR. apply stamps the
	// published generations on top (they are apply's bookkeeping facts).
	Status       v1alpha1.PgBouncerAuroraStatus
	RequeueAfter time.Duration
}

// Decide runs every topology decision against one snapshot. Pure: no
// clients, no clock reads, no side effects.
//
// Phase 1 scope: the steady state. Confirmed or Probable evidence
// publishes both role payloads as plain reloads; Conflict and Unknown
// keep the last known good (nothing publishes). The failover, blue/green,
// reader, and upgrade scenarios take this over in later phases.
func Decide(s observe.Snapshot) Decision {
	d := Decision{
		Evidence:        DecideEvidence(s),
		ManageWorkloads: s.Resource != nil,
		RequeueAfter:    requeueAfter(s),
	}
	if s.Resource == nil {
		return d
	}

	if d.Evidence.Confidence == ConfidenceConfirmed || d.Evidence.Confidence == ConfidenceProbable {
		if writerHost, ok := endpointOf(s, d.Evidence.Writer); ok {
			d.Writer = RoleTarget{
				Publish: true,
				Desired: contract.Desired{
					Role:         contract.RoleWriter,
					BackendHosts: []string{writerHost},
					BackendPort:  backendPort(s),
					ApplyMode:    contract.ApplyModeReload,
					Settings:     mergedSettings(s.Resource, contract.RoleWriter),
					Database:     mergedDatabase(s.Resource, contract.RoleWriter),
				},
			}
			d.Reader = readerTarget(s, d.Evidence, writerHost)
		}
	}

	d.Status = projectStatus(s, d)
	return d
}

// readerTarget builds the reader payload: the evidence readers' endpoints
// in name order, or the writer itself when no reader remains and fallback
// is enabled (default on).
func readerTarget(s observe.Snapshot, evidence EvidenceVerdict, writerHost string) RoleTarget {
	names := append([]string(nil), evidence.Readers...)
	sort.Strings(names)
	hosts := make([]string, 0, len(names))
	for _, name := range names {
		if endpoint, ok := endpointOf(s, name); ok {
			hosts = append(hosts, endpoint)
		}
	}
	if len(hosts) == 0 {
		if !fallbackEnabled(s.Resource) {
			return RoleTarget{}
		}
		hosts = []string{writerHost}
	}
	return RoleTarget{
		Publish: true,
		Desired: contract.Desired{
			Role:         contract.RoleReader,
			BackendHosts: hosts,
			BackendPort:  backendPort(s),
			ApplyMode:    contract.ApplyModeReload,
			Settings:     mergedSettings(s.Resource, contract.RoleReader),
			Database:     mergedDatabase(s.Resource, contract.RoleReader),
		},
	}
}

func endpointOf(s observe.Snapshot, name string) (string, bool) {
	if name == "" {
		return "", false
	}
	if endpoint, ok := s.Discovery.Endpoints[name]; ok && endpoint != "" {
		return endpoint, true
	}
	if instance, ok := s.RDS.Instances[name]; ok && instance.Endpoint != "" {
		return instance.Endpoint, true
	}
	return "", false
}

func backendPort(s observe.Snapshot) int32 {
	if s.Discovery.Port > 0 {
		return s.Discovery.Port
	}
	if s.Resource.Spec.Discovery.Port > 0 {
		return s.Resource.Spec.Discovery.Port
	}
	return 5432
}

func fallbackEnabled(cr *v1alpha1.PgBouncerAurora) bool {
	if cr.Spec.TopologyPolicy.ReaderFallbackToWriter == nil {
		return true
	}
	return *cr.Spec.TopologyPolicy.ReaderFallbackToWriter
}

// mergedSettings merges the [pgbouncer] section common -> role override
// (plan section 4.3).
func mergedSettings(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	override := cr.Spec.PgBouncer.Writer.Config.PgBouncer
	if role == contract.RoleReader {
		override = cr.Spec.PgBouncer.Reader.Config.PgBouncer
	}
	return mergeMaps(cr.Spec.PgBouncer.Config.PgBouncer, override)
}

// mergedDatabase merges the wildcard database options common -> role.
func mergedDatabase(cr *v1alpha1.PgBouncerAurora, role string) map[string]string {
	override := cr.Spec.PgBouncer.Writer.Config.Database
	if role == contract.RoleReader {
		override = cr.Spec.PgBouncer.Reader.Config.Database
	}
	return mergeMaps(cr.Spec.PgBouncer.Config.Database, override)
}

func mergeMaps(common, override map[string]string) map[string]string {
	if len(common) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(common)+len(override))
	for k, v := range common {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}

// projectStatus builds the status projection from the snapshot and this
// pass's decision. Copy-only downstream: apply stamps the generations.
func projectStatus(s observe.Snapshot, d Decision) v1alpha1.PgBouncerAuroraStatus {
	status := v1alpha1.PgBouncerAuroraStatus{
		ObservedGeneration: s.Resource.Generation,
		Topology: v1alpha1.TopologyStatus{
			Confidence: d.Evidence.Confidence,
			Writer:     d.Evidence.Writer,
			Readers:    append([]string(nil), d.Evidence.Readers...),
			Conflicts:  append([]string(nil), d.Evidence.Conflicts...),
		},
		Desired: v1alpha1.RolePairStatus{
			Writer: v1alpha1.RoleDesiredStatus{Hosts: append([]string(nil), d.Writer.Desired.BackendHosts...)},
			Reader: v1alpha1.RoleDesiredStatus{Hosts: append([]string(nil), d.Reader.Desired.BackendHosts...)},
		},
		Applied: v1alpha1.AppliedPairStatus{
			Writer: appliedFor(s.Workloads.Writer, s.Published.Writer),
			Reader: appliedFor(s.Workloads.Reader, s.Published.Reader),
		},
		RDSObservation: v1alpha1.RDSOutcomeStatus{Outcome: s.RDS.Outcome},
	}
	return status
}

func appliedFor(workload observe.RoleWorkload, published observe.RolePublished) v1alpha1.RoleAppliedStatus {
	applied := v1alpha1.RoleAppliedStatus{ReadyPods: workload.ReadyReplicas}
	for _, pod := range workload.Pods {
		if pod.Deleting || !pod.HasAck {
			continue
		}
		if published.Exists && pod.Ack.AppliedGeneration == published.Desired.DesiredGeneration {
			applied.AcknowledgedPods++
		}
	}
	return applied
}

func requeueAfter(s observe.Snapshot) time.Duration {
	if s.Resource != nil && s.Resource.Spec.Discovery.Interval.Duration > 0 {
		return s.Resource.Spec.Discovery.Interval.Duration
	}
	return 3 * time.Second
}
