// PgBouncerAurora CR persistence. All status writes live in this file.
package apply

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

const statusSaveAttempts = 5

// RDSCacheWrite is the narrow status.rds write result used by RDS logging.
type RDSCacheWrite struct {
	Prior   v1alpha1.RDSCacheStatus
	Next    v1alpha1.RDSCacheStatus
	Changed bool
}

type appliedStatusSave struct {
	report v1alpha1.PgBouncerAuroraStatus
	writer PublishReport
	reader PublishReport
}

type rdsCacheSave struct {
	observation observe.RDSObservation
}

type statusSaveRequest struct {
	checkpoint *control.ControlCheckpoint
	applied    *appliedStatusSave
	rds        *rdsCacheSave
	claim      *v1alpha1.OperatorClaimStatus
}

type statusSaveResult struct {
	rds RDSCacheWrite
}

// SaveControlCheckpoint stores only the durable control inputs that must
// survive before apply performs child-resource side effects.
func SaveControlCheckpoint(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, checkpoint control.ControlCheckpoint) error {
	_, err := saveStatus(ctx, c, cr, statusSaveRequest{checkpoint: &checkpoint})
	return err
}

// SaveAppliedStatus stores the complete control report after apply succeeds,
// stamping only generations published by this pass.
func SaveAppliedStatus(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, report v1alpha1.PgBouncerAuroraStatus, writer, reader PublishReport) error {
	_, err := saveStatus(ctx, c, cr, statusSaveRequest{applied: &appliedStatusSave{
		report: report,
		writer: writer,
		reader: reader,
	}})
	return err
}

// SaveRDSCache stores only a successful live RDS observation. Cached, denied,
// and failed observations never refresh the durable cache.
func SaveRDSCache(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, observation observe.RDSObservation) (RDSCacheWrite, error) {
	if observation.Outcome != observe.RDSOutcomeSuccess || observation.FromCache {
		return RDSCacheWrite{Prior: cr.Status.RDS, Next: cr.Status.RDS}, nil
	}
	result, err := saveStatus(ctx, c, cr, statusSaveRequest{rds: &rdsCacheSave{observation: observation}})
	return result.rds, err
}

// SaveOperatorClaim stores the human-facing ownership fact. The Lease remains
// the source of truth and is managed by runtime.
func SaveOperatorClaim(ctx context.Context, c client.Client, cr *v1alpha1.PgBouncerAurora, claim v1alpha1.OperatorClaimStatus) error {
	_, err := saveStatus(ctx, c, cr, statusSaveRequest{claim: &claim})
	return err
}

// saveStatus is the one CR status write primitive. It performs a fresh read,
// UID fence, owned-field projection, optimistic patch, and bounded retry.
func saveStatus(ctx context.Context, c client.Client, observed *v1alpha1.PgBouncerAurora, request statusSaveRequest) (statusSaveResult, error) {
	if err := request.validate(); err != nil {
		return statusSaveResult{}, err
	}
	key := types.NamespacedName{Namespace: observed.Namespace, Name: observed.Name}
	for attempt := 0; attempt < statusSaveAttempts; attempt++ {
		fresh := &v1alpha1.PgBouncerAurora{}
		if err := c.Get(ctx, key, fresh); err != nil {
			return statusSaveResult{}, fmt.Errorf("read cr for status save: %w", err)
		}
		if err := ensureSameResource(observed, fresh); err != nil {
			return statusSaveResult{}, err
		}

		next, result := request.next(fresh.Status)
		if equality.Semantic.DeepEqual(fresh.Status, next) {
			return result, nil
		}
		base := fresh.DeepCopy()
		fresh.Status = next
		patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
		if err := c.Status().Patch(ctx, fresh, patch); err != nil {
			if apierrors.IsConflict(err) && attempt+1 < statusSaveAttempts {
				continue
			}
			return statusSaveResult{}, fmt.Errorf("patch cr status: %w", err)
		}
		if request.rds != nil {
			result.rds.Changed = true
		}
		return result, nil
	}
	return statusSaveResult{}, fmt.Errorf("patch cr status: conflict retry exhausted")
}

func (r statusSaveRequest) validate() error {
	count := 0
	for _, set := range []bool{r.checkpoint != nil, r.applied != nil, r.rds != nil, r.claim != nil} {
		if set {
			count++
		}
	}
	if count != 1 {
		return fmt.Errorf("status save requires exactly one typed payload")
	}
	return nil
}

func (r statusSaveRequest) next(current v1alpha1.PgBouncerAuroraStatus) (v1alpha1.PgBouncerAuroraStatus, statusSaveResult) {
	next := current
	result := statusSaveResult{}
	switch {
	case r.checkpoint != nil:
		next = applyControlCheckpoint(next, *r.checkpoint)
	case r.applied != nil:
		next = applyAppliedStatus(next, *r.applied)
	case r.rds != nil:
		result.rds.Prior = current.RDS
		result.rds.Next = observe.CacheFromObservation(current.RDS, r.rds.observation, time.Now())
		next.RDS = result.rds.Next
	case r.claim != nil:
		next.OperatorClaim = *r.claim
	}
	return next, result
}

func applyControlCheckpoint(current v1alpha1.PgBouncerAuroraStatus, checkpoint control.ControlCheckpoint) v1alpha1.PgBouncerAuroraStatus {
	next := current
	next.Topology.LastDiscovery = checkpoint.LastDiscovery
	next.Topology.Health = checkpoint.Health
	next.Topology.Streaks = checkpoint.Streaks

	// Display phases belong to SaveAppliedStatus and advance only after side
	// effects succeed; the checkpoint owns the remaining durable facts.
	failoverPhase := next.Failover.Phase
	next.Failover = checkpoint.Failover
	next.Failover.Phase = failoverPhase

	blueGreenPhase := next.BlueGreen.Phase
	sameEpoch := next.BlueGreen.DeploymentIdentifier == checkpoint.BlueGreen.DeploymentIdentifier
	next.BlueGreen = checkpoint.BlueGreen
	if sameEpoch {
		next.BlueGreen.Phase = blueGreenPhase
	} else {
		next.BlueGreen.Phase = ""
	}
	next.AgentUpgrade = checkpoint.AgentUpgrade
	return next
}

func applyAppliedStatus(current v1alpha1.PgBouncerAuroraStatus, applied appliedStatusSave) v1alpha1.PgBouncerAuroraStatus {
	next := current
	report := applied.report
	next.ObservedGeneration = report.ObservedGeneration
	next.Topology.Confidence = report.Topology.Confidence
	next.Topology.Writer = report.Topology.Writer
	next.Topology.Readers = report.Topology.Readers
	next.Topology.PendingReaders = report.Topology.PendingReaders
	next.Topology.Conflicts = report.Topology.Conflicts
	next.Failover.Phase = report.Failover.Phase
	next.BlueGreen.Phase = report.BlueGreen.Phase
	next.ReaderSet = report.ReaderSet
	next.Transition = report.Transition
	next.Fallback = report.Fallback
	next.Desired = report.Desired
	next.Desired.Writer.Generation = stampGeneration(applied.writer, current.Desired.Writer.Generation)
	next.Desired.Reader.Generation = stampGeneration(applied.reader, current.Desired.Reader.Generation)
	next.Applied = report.Applied
	next.RDSObservation = report.RDSObservation
	next.Conditions = report.Conditions
	return next
}

func ensureSameResource(observed, fresh *v1alpha1.PgBouncerAurora) error {
	if observed.UID == fresh.UID {
		return nil
	}
	return fmt.Errorf("pgbounceraurora replaced during reconcile: observed uid %q, current uid %q", observed.UID, fresh.UID)
}

func stampGeneration(report PublishReport, lastKnownGood int64) int64 {
	if report.Generation > 0 {
		return report.Generation
	}
	return lastKnownGood
}
