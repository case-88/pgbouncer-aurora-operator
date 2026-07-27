// Runtime ownership claims and operator Deployment identity resolution.
package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

const (
	// DefaultClaimTTL / DefaultClaimRenew match the previous operator's
	// proven values; minimums keep a misconfigured flag from flapping.
	DefaultClaimTTL   = 60 * time.Second
	DefaultClaimRenew = 10 * time.Second
	minClaimTTL       = 10 * time.Second
	minClaimRenew     = time.Second
	claimLabel        = "pgbouncer-aurora.io/claim"
)

// OperatorClaims acquires, renews, and takes over per-CR claim Leases and
// answers the narrow runtime permit both the reconcile pump and the scheduler
// gate on. It performs no topology judgment: allowed transitions are
// Absent->Claimed, HeldByOther->Skipped, Expired->TakenOver, Renewed->Claimed.
type OperatorClaims struct {
	// Client must be an UNCACHED client: holder and expiry judgments on a
	// stale Lease read could run two writers concurrently.
	Client client.Client
	// OperatorID is the Deployment identity (<pod namespace>/<deployment>).
	OperatorID string
	Now        func() time.Time
	TTL        time.Duration
	Renew      time.Duration

	mu sync.Mutex
	// Every local claim fact carries the CR UID. A same-name CR recreation
	// must never inherit a held or foreign result from the deleted object.
	held        map[types.NamespacedName]claimRecord
	denied      map[types.NamespacedName]claimRecord
	lastAttempt map[types.NamespacedName]claimRecord
}

type claimRecord struct {
	uid types.UID
	at  time.Time
}

// ClaimFilterResult preserves the ownership tri-state per CR.
type ClaimFilterResult struct {
	Held    []v1alpha1.PgBouncerAurora
	Foreign []types.UID
	Unknown []types.UID
}

func (c *OperatorClaims) ttl() time.Duration {
	ttl := c.TTL
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	if ttl < minClaimTTL {
		ttl = minClaimTTL
	}
	return ttl
}

func (c *OperatorClaims) renewInterval() time.Duration {
	renew := c.Renew
	if renew <= 0 {
		renew = DefaultClaimRenew
	}
	if renew < minClaimRenew {
		renew = minClaimRenew
	}
	// A renew slower than half the TTL could let a healthy holder expire
	// between heartbeats; clamp rather than fail.
	if half := c.ttl() / 2; renew > half {
		renew = half
	}
	return renew
}

// ClaimLeaseName is the deterministic per-CR claim Lease name: a DNS label,
// hash-suffixed when the CR name would push it past 63 characters.
func ClaimLeaseName(crName string) string {
	full := crName + "-claim"
	if len(full) <= 63 {
		return full
	}
	sum := sha256.Sum256([]byte(crName))
	return full[:48] + "-" + hex.EncodeToString(sum[:4]) + "-claim"
}

// Permit answers whether this operator currently holds the CR's claim,
// acquiring/renewing/taking it over as the Lease allows. A fresh local renew
// short-circuits (no API read per fast-tick pass): within the TTL nobody else
// may take the Lease, so the local fact is safe. Every API failure is
// fail-closed — the caller must skip observe/RDS/apply for this CR.
func (c *OperatorClaims) Permit(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (bool, error) {
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	now := c.Now()
	c.mu.Lock()
	held, isHeld := c.held[key]
	denied, isDenied := c.denied[key]
	c.mu.Unlock()
	if isHeld && held.uid == cr.UID && now.Sub(held.at) < c.renewInterval() {
		return true, nil
	}
	// A valid foreign holder cannot change before its lease expires. Remember
	// that negative result for one renew interval so watch-driven reconciles do
	// not turn into an uncached Lease GET storm. Errors are deliberately not
	// cached: an unreadable Lease remains a fail-closed error to the caller.
	if isDenied && denied.uid == cr.UID && now.Sub(denied.at) < c.renewInterval() {
		return false, nil
	}
	return c.claim(ctx, cr, now)
}

// StillHeld is the pre-apply recheck: the last successful renew is younger
// than the TTL, so no other operator can have taken the Lease yet.
func (c *OperatorClaims) StillHeld(key types.NamespacedName, uid types.UID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	held, isHeld := c.held[key]
	return isHeld && held.uid == uid && c.Now().Sub(held.at) < c.ttl()
}

// SyncDue reports whether the scheduler should spend an API round on this
// CR's claim this tick — at most once per renew interval, held or not.
func (c *OperatorClaims) SyncDue(key types.NamespacedName, uid types.UID, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	last, ok := c.lastAttempt[key]
	return !ok || last.uid != uid || now.Sub(last.at) >= c.renewInterval()
}

// FilterHeld is the scheduler-facing claim boundary. It keeps Lease
// synchronization, fail-closed handling, and the local claim cache in the
// ownership subsystem so scheduler only works with the CRs it may schedule.
// Complete is false when any claim could not be read; a valid foreign claim is
// a completed decision and simply excludes that CR.
func (c *OperatorClaims) FilterHeld(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) ClaimFilterResult {
	c.ForgetUnseen(crs)
	result := ClaimFilterResult{Held: make([]v1alpha1.PgBouncerAurora, 0, len(crs))}
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if c.SyncDue(key, cr.UID, now) {
			ok, err := c.Permit(ctx, cr)
			if err != nil {
				// Fail-closed: an unreadable Lease stops this CR's workers.
				log.Log.WithName("runtime.ownership").Error(err, "schedule: claim sync", "cr", cr.Name)
				result.Unknown = append(result.Unknown, cr.UID)
				continue
			}
			if !ok {
				result.Foreign = append(result.Foreign, cr.UID)
				continue
			}
		} else if !c.StillHeld(key, cr.UID) {
			if c.recentlyDenied(key, cr.UID, now) {
				result.Foreign = append(result.Foreign, cr.UID)
			} else {
				result.Unknown = append(result.Unknown, cr.UID)
			}
			continue
		}
		result.Held = append(result.Held, *cr)
	}
	return result
}

func (c *OperatorClaims) recentlyDenied(key types.NamespacedName, uid types.UID, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	denied, ok := c.denied[key]
	return ok && denied.uid == uid && now.Sub(denied.at) < c.renewInterval()
}

// ForgetUnseen removes local claim facts for deleted CRs and for a same-name
// replacement with a new UID. The Lease remains the source of truth; this
// only prevents process memory from retaining a dead object's cache entry.
func (c *OperatorClaims) ForgetUnseen(crs []v1alpha1.PgBouncerAurora) {
	seen := make(map[types.NamespacedName]types.UID, len(crs))
	for i := range crs {
		cr := &crs[i]
		seen[types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}] = cr.UID
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, record := range c.held {
		if uid, exists := seen[key]; !exists || uid != record.uid {
			delete(c.held, key)
		}
	}
	for key, record := range c.denied {
		if uid, exists := seen[key]; !exists || uid != record.uid {
			delete(c.denied, key)
		}
	}
	for key, record := range c.lastAttempt {
		if uid, exists := seen[key]; !exists || uid != record.uid {
			delete(c.lastAttempt, key)
		}
	}
}

// claim is the one Lease round: read, then create/renew/take over per the
// allowed transitions. Update conflicts get one bounded retry; any remaining
// API error is fail-closed.
func (c *OperatorClaims) claim(ctx context.Context, cr *v1alpha1.PgBouncerAurora, now time.Time) (bool, error) {
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	c.mu.Lock()
	if c.lastAttempt == nil {
		c.lastAttempt = map[types.NamespacedName]claimRecord{}
	}
	c.lastAttempt[key] = claimRecord{uid: cr.UID, at: now}
	c.mu.Unlock()

	held, err := c.claimOnce(ctx, cr, now)
	if apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) {
		held, err = c.claimOnce(ctx, cr, now)
	}
	c.mu.Lock()
	if err != nil {
		delete(c.held, key)
		delete(c.denied, key)
	} else if !held {
		delete(c.held, key)
		if c.denied == nil {
			c.denied = map[types.NamespacedName]claimRecord{}
		}
		c.denied[key] = claimRecord{uid: cr.UID, at: now}
	} else {
		if c.held == nil {
			c.held = map[types.NamespacedName]claimRecord{}
		}
		c.held[key] = claimRecord{uid: cr.UID, at: now}
		delete(c.denied, key)
	}
	c.mu.Unlock()
	return held, err
}

func (c *OperatorClaims) claimOnce(ctx context.Context, cr *v1alpha1.PgBouncerAurora, now time.Time) (bool, error) {
	leaseName := ClaimLeaseName(cr.Name)
	lease := &coordinationv1.Lease{}
	err := c.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: leaseName}, lease)
	switch {
	case apierrors.IsNotFound(err):
		// Absent -> Claimed.
		if err := c.Client.Create(ctx, c.newLease(cr, leaseName, now)); err != nil {
			return false, err
		}
		c.recordClaim(ctx, cr, leaseName, now)
		return true, nil
	case err != nil:
		return false, err
	}

	holder := ""
	if lease.Spec.HolderIdentity != nil {
		holder = *lease.Spec.HolderIdentity
	}
	staleOwner := !ownedByCR(lease, cr)
	if holder == c.OperatorID && !staleOwner {
		// Renewed -> Claimed: heartbeat only, no status churn.
		lease.Spec.RenewTime = &metav1.MicroTime{Time: now}
		if err := c.Client.Update(ctx, lease); err != nil {
			return false, err
		}
		return true, nil
	}
	if !staleOwner && !leaseExpired(lease, now, c.ttl()) {
		// HeldByOther -> Skipped.
		return false, nil
	}
	// Expired (or a stale Lease left by a same-name, different-UID CR)
	// -> TakenOver: replace the holder in place.
	transitions := int32(1)
	if lease.Spec.LeaseTransitions != nil {
		transitions = *lease.Spec.LeaseTransitions + 1
	}
	c.fillLeaseSpec(lease, cr, now)
	lease.Spec.LeaseTransitions = &transitions
	if err := c.Client.Update(ctx, lease); err != nil {
		return false, err
	}
	c.recordClaim(ctx, cr, leaseName, now)
	return true, nil
}

func (c *OperatorClaims) newLease(cr *v1alpha1.PgBouncerAurora, name string, now time.Time) *coordinationv1.Lease {
	lease := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: cr.Namespace,
			Name:      name,
			Labels:    map[string]string{claimLabel: "true"},
		},
	}
	c.fillLeaseSpec(lease, cr, now)
	return lease
}

func (c *OperatorClaims) fillLeaseSpec(lease *coordinationv1.Lease, cr *v1alpha1.PgBouncerAurora, now time.Time) {
	holder := c.OperatorID
	ttlSeconds := int32(c.ttl() / time.Second)
	lease.Spec.HolderIdentity = &holder
	lease.Spec.LeaseDurationSeconds = &ttlSeconds
	lease.Spec.AcquireTime = &metav1.MicroTime{Time: now}
	lease.Spec.RenewTime = &metav1.MicroTime{Time: now}
	if lease.Labels == nil {
		lease.Labels = map[string]string{}
	}
	lease.Labels[claimLabel] = "true"
	controller := true
	lease.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1alpha1.GroupVersion.String(),
		Kind:       "PgBouncerAurora",
		Name:       cr.Name,
		UID:        cr.UID,
		Controller: &controller,
	}}
}

// recordClaim writes the human-facing acquire/takeover record. Best effort:
// the Lease is the source of truth, so a failed status write never blocks the
// claim — the next acquire/takeover writes it again.
func (c *OperatorClaims) recordClaim(ctx context.Context, cr *v1alpha1.PgBouncerAurora, leaseName string, now time.Time) {
	claim := v1alpha1.OperatorClaimStatus{
		OperatorID: c.OperatorID,
		LeaseName:  leaseName,
		ClaimedAt:  &metav1.Time{Time: now},
	}
	if err := apply.SaveOperatorClaim(ctx, c.Client, cr, claim); err != nil {
		log.Log.WithName("runtime.ownership").Error(err, "claim: record status.operatorClaim", "cr", cr.Name)
	}
	logging.Emit(log.Log.WithName("runtime.ownership").WithValues("cr", cr.Name), []logging.Event{{
		Source:  logging.SourceOwnership,
		Summary: "claim acquired",
		Detail:  "write ownership acquired",
		Attrs:   []any{"operatorID", c.OperatorID, "lease", leaseName},
	}})
}

func ownedByCR(lease *coordinationv1.Lease, cr *v1alpha1.PgBouncerAurora) bool {
	for _, ref := range lease.OwnerReferences {
		if ref.UID == cr.UID {
			return true
		}
	}
	return false
}

func leaseExpired(lease *coordinationv1.Lease, now time.Time, fallbackTTL time.Duration) bool {
	renew := lease.Spec.RenewTime
	if renew == nil {
		return true
	}
	ttl := fallbackTTL
	if lease.Spec.LeaseDurationSeconds != nil && *lease.Spec.LeaseDurationSeconds > 0 {
		ttl = time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second
	}
	return now.Sub(renew.Time) >= ttl
}

// ResolveOperatorIdentity derives the Deployment identity from the running
// Pod's owner chain (Pod -> ReplicaSet -> Deployment) with a direct reader.
// Rolling-update Pods of one Deployment resolve to the same identity, so a
// claim survives updates without handoff. Any gap in the chain is an error —
// the caller must then require both explicit override flags (fail-closed,
// never a shared fallback identity).
func ResolveOperatorIdentity(ctx context.Context, reader client.Reader, namespace, podName string) (operatorID, leaderElectionID string, err error) {
	if namespace == "" || podName == "" {
		return "", "", errors.New("POD_NAMESPACE/POD_NAME are not set")
	}
	pod := &corev1.Pod{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, pod); err != nil {
		return "", "", fmt.Errorf("read own pod: %w", err)
	}
	rsRef := controllerRef(pod.OwnerReferences, "ReplicaSet")
	if rsRef == nil {
		return "", "", errors.New("own pod has no ReplicaSet controller owner")
	}
	rs := &appsv1.ReplicaSet{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: rsRef.Name}, rs); err != nil {
		return "", "", fmt.Errorf("read own replicaset: %w", err)
	}
	deployRef := controllerRef(rs.OwnerReferences, "Deployment")
	if deployRef == nil {
		return "", "", errors.New("own replicaset has no Deployment controller owner")
	}
	return namespace + "/" + deployRef.Name, deployRef.Name + "-pgbouncer-aurora-leader", nil
}

func controllerRef(refs []metav1.OwnerReference, kind string) *metav1.OwnerReference {
	for i := range refs {
		ref := &refs[i]
		if ref.Kind == kind && ref.Controller != nil && *ref.Controller {
			return ref
		}
	}
	return nil
}
