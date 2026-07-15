// The home of registration growth: the controller watch chain and every
// runnable (web server, scheduler) via mgr.Add. main.go stays a thin wiring
// file. This file registers only: no judgment, scenario logic, or observation
// lives here.
package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/web"
)

// SetupWithManager registers the reconciler, its watches, and the
// scheduler runnable. A new owned type or runnable is one line here,
// never a line in main.go.
func (r *Reconciler) SetupWithManager(manager ctrl.Manager) error {
	workers := r.Workers
	if workers <= 0 {
		workers = 4
	}
	b := ctrl.NewControllerManagedBy(manager).
		// --watch-names: the For predicate trims CR events early, but the
		// real boundary is scopedReconciler below — Owns events (an
		// excluded CR's pre-existing workloads replayed on cache sync) and
		// RequeueAfter re-enqueues bypass watch predicates entirely, so
		// only a request-name gate holds the line.
		For(&v1alpha1.PgBouncerAurora{}, builder.WithPredicates(watchNamesPredicate(r.WatchNames))).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&corev1.ConfigMap{}).
		WithOptions(reconcileControllerOptions(ctrl.Log, workers))
	// The status page is a read-only cache view, so every manager Pod serves
	// it. Its runnable owns the one CR-list refresh; registration belongs here
	// with the other manager plumbing, never in the reconcile pump.
	statusPage := web.NewServer(web.Options{
		Reader:          manager.GetClient(),
		WatchNames:      r.WatchNames,
		RefreshInterval: r.StatusRefreshInterval,
	})
	if err := manager.Add(statusPage); err != nil {
		return err
	}
	for path, handler := range statusPage.ExtraHandlers() {
		if err := manager.AddMetricsServerExtraHandler(path, handler); err != nil {
			return err
		}
	}
	if r.Scheduler != nil {
		// The central tick feeds the same workqueue as the watches. The RDS
		// worker is registered below as a separate leader-only runnable, so a
		// slow AWS call cannot delay scheduler cadence.
		b = b.WatchesRawSource(r.Scheduler.Source())
		if err := manager.Add(r.Scheduler); err != nil {
			return err
		}
	}
	if r.RDSWorker != nil {
		if err := manager.Add(r.RDSWorker); err != nil {
			return err
		}
	}
	return b.Complete(scopedReconciler(r.WatchNames, r))
}

func reconcileControllerOptions(base logr.Logger, workers int) controller.Options {
	return controller.Options{
		MaxConcurrentReconciles: workers,
		LogConstructor:          reconcileLogConstructor(base),
	}
}

// reconcileLogConstructor is the single source of reconcile log identity.
// The builder installs this logger into the request context before calling the
// reconciler, so every downstream log.FromContext call inherits both fields.
func reconcileLogConstructor(base logr.Logger) func(*reconcile.Request) logr.Logger {
	return func(request *reconcile.Request) logr.Logger {
		logger := base.WithName("runtime.reconcile")
		if request != nil {
			logger = logger.WithValues("cr", request.Name)
		}
		return logger
	}
}

// scopedReconciler drops any request whose CR name is outside
// --watch-names. The judgment-free boundary check lives here in
// registration, keeping Reconcile itself branch-free.
func scopedReconciler(names []string, inner reconcile.Reconciler) reconcile.Reconciler {
	if len(names) == 0 {
		return inner
	}
	allowed := allowedNames(names)
	return reconcile.Func(func(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
		if !allowed[req.Name] {
			return ctrl.Result{}, nil
		}
		return inner.Reconcile(ctx, req)
	})
}

// watchNamesPredicate admits every CR when names is empty, else only the
// named ones (--watch-names).
func watchNamesPredicate(names []string) predicate.Predicate {
	if len(names) == 0 {
		return predicate.NewPredicateFuncs(func(client.Object) bool { return true })
	}
	allowed := allowedNames(names)
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return allowed[obj.GetName()]
	})
}

func allowedNames(names []string) map[string]bool {
	allowed := make(map[string]bool, len(names))
	for _, name := range names {
		allowed[name] = true
	}
	return allowed
}

// ---- Runtime ownership claim ----
//
// Kubernetes resource ownership (ownerReferences) says which CR owns a child;
// the runtime ownership claim says which operator DEPLOYMENT runs a CR's
// observe workers, RDS calls, status writes, and child writes when several
// operator Deployments overlap watch scopes in one namespace. The claim Lease
// is the source of truth; status.operatorClaim is a human-facing record only.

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
func (c *OperatorClaims) FilterHeld(ctx context.Context, crs []v1alpha1.PgBouncerAurora, now time.Time) []v1alpha1.PgBouncerAurora {
	c.ForgetUnseen(crs)
	held := make([]v1alpha1.PgBouncerAurora, 0, len(crs))
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if c.SyncDue(key, cr.UID, now) {
			ok, err := c.Permit(ctx, cr)
			if err != nil {
				// Fail-closed: an unreadable Lease stops this CR's workers.
				log.Log.WithName("runtime.ownership").Error(err, "schedule: claim sync", "cr", cr.Name)
				continue
			}
			if !ok {
				continue
			}
		} else if !c.StillHeld(key, cr.UID) {
			continue
		}
		held = append(held, *cr)
	}
	return held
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
	fresh := cr.DeepCopy()
	base := fresh.DeepCopy()
	fresh.Status.OperatorClaim = v1alpha1.OperatorClaimStatus{
		OperatorID: c.OperatorID,
		LeaseName:  leaseName,
		ClaimedAt:  &metav1.Time{Time: now},
	}
	if err := c.Client.Status().Patch(ctx, fresh, client.MergeFrom(base)); err != nil {
		log.Log.WithName("runtime.ownership").Error(err, "claim: record status.operatorClaim", "cr", cr.Name)
	}
	logging.Emit(log.Log.WithName("runtime.ownership").WithValues("cr", cr.Name), []logging.Event{{
		Source:  logging.SourceOwnership,
		Summary: "claim acquired",
		Detail:  "This operator Deployment now runs the CR's workers and writes.",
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
