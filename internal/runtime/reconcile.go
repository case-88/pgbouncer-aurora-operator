// The reconcile pump: load -> claim permit -> observe -> decide -> permit
// recheck -> apply -> log -> requeue. The body stays a call sequence — no
// scenario conditionals, no host comparison, no state transitions, no retry
// policy. The claim permit is lifecycle coordination, not judgment: a CR
// another operator Deployment holds is skipped whole, never re-decided.
//
// Boundary rule: this file never grows with scenario logic.
// When a pass needs something new, it becomes a Decision field that apply
// executes — never a new branch here. If a diff adds an if-statement to
// Reconcile that mentions a scenario, host, phase, or ack, it is wrong.
package runtime

import (
	"context"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

// Reconciler is the pump. It owns call order and nothing else. Workers
// and WatchNames are registration wiring consumed by SetupWithManager
// (manager.go), not by the reconcile pass.
type Reconciler struct {
	client.Client
	// ApplyClient is the uncached client used by the initial CR read and every
	// write. Control must start from the latest durable scenario/status record:
	// a fast requeue can otherwise read informer state older than the preceding
	// direct status write and replay a transition. Tests may omit it and reuse
	// Client.
	ApplyClient client.Client
	// CRLocks serializes reconciles for the same CR while preserving global
	// worker concurrency across independent CRs. Kubernetes events can enqueue
	// one CR concurrently during an image campaign; without this boundary, two
	// passes can apply decisions from different workload observations.
	CRLocks  sync.Map
	Observer observe.Observer
	// Workers is this controller's total reconcile concurrency
	// (--workers, MaxConcurrentReconciles); zero or less means the default of 4.
	Workers int
	// WatchNames, when non-empty, restricts the controller to these CR
	// names (--watch-names).
	WatchNames []string
	// Scheduler, when set, is registered by SetupWithManager: its tick
	// source feeds the controller and its Runnable runs under the leader.
	Scheduler *Scheduler
	// RDSWorker is registered as a separate leader-only runnable. It owns the
	// complete normal RDS and Blue/Green cadence, not scheduler time.
	RDSWorker *RDSWorker
	// Claims, when set, is the per-CR runtime ownership permit:
	// the pump starts no observe/RDS/apply work for a CR whose claim Lease
	// another operator Deployment holds.
	Claims *OperatorClaims
	// StatusRefreshInterval is the status page snapshot cadence
	// (--status-refresh-interval); zero or less means the web default.
	StatusRefreshInterval time.Duration
}

// Reconcile runs one pass: observe -> decide -> apply. Judgment lives in
// control.Decide alone; observation failures are facts inside the snapshot,
// so the pass always reaches Decide.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	lock := r.crLock(req.NamespacedName.String())
	lock.Lock()
	defer lock.Unlock()

	cr := &v1alpha1.PgBouncerAurora{}
	if err := r.applyClient().Get(ctx, req.NamespacedName, cr); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Claim permit: fail-closed lifecycle coordination, before any observe
	// worker, RDS call, or write starts. A CR held by another operator
	// Deployment is a normal skip — the scheduler keeps watching the Lease
	// for expiry, so no requeue is owed here.
	if r.Claims != nil {
		held, err := r.Claims.Permit(ctx, cr)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !held {
			return ctrl.Result{}, nil
		}
	}

	snapshot, err := r.Observer.Observe(ctx, cr)
	if err != nil {
		return ctrl.Result{}, err
	}
	// The one judgment call, then the one execution call. apply.Apply runs
	// the Decision's ordered, durable steps; nothing here looks at the
	// snapshot or assembles scenario order.
	decision := control.Decide(snapshot)
	reconcileLogger := log.FromContext(ctx)
	rdsLogger := log.Log.WithName("observe.rds").WithValues("cr", cr.Name)
	cacheWrite, cacheErr := apply.SaveRDSCache(ctx, r.applyClient(), cr, snapshot.RDS)
	if cacheErr != nil {
		// RDS cache persistence is supplementary. The current observation still
		// reaches pure control, and a failure to cache it must not stall a
		// failover or Blue/Green transition.
		rdsLogger.Error(cacheErr, "write rds cache")
	}
	// Permit recheck: the decision took time — apply starts only while the
	// local renew is still inside the TTL, so two operators never write the
	// same CR's children concurrently.
	if r.Claims != nil && !r.Claims.StillHeld(req.NamespacedName, cr.UID) {
		return ctrl.Result{}, nil
	}
	if err := apply.Apply(ctx, r.applyClient(), cr, decision); err != nil {
		return ctrl.Result{}, err
	}
	if r.Scheduler != nil && (decision.Observation.DiscoveryNext || decision.Observation.TargetDiscoveryNext || decision.Observation.MonitorNext || decision.Observation.RDSImmediateNext) {
		// Arm only after the report checkpoint succeeds. In particular, the
		// immediate AWS permission cannot exist without its durable Requested record.
		r.Scheduler.ArmObservation(req.NamespacedName, observe.ObservationTrigger{
			DiscoveryDue:       decision.Observation.DiscoveryNext,
			TargetDiscoveryDue: decision.Observation.TargetDiscoveryNext,
			MonitorDue:         decision.Observation.MonitorNext,
			RDSImmediateDue:    decision.Observation.RDSImmediateNext,
			MonitorScope:       decision.Observation.MonitorScope,
			MonitorTargets:     decision.Observation.MonitorTargets,
		})
	}
	if cacheErr == nil {
		logging.Emit(rdsLogger, observe.RDSCallEvents(cacheWrite.Prior, snapshot.RDS, cacheWrite.Next))
	}
	logging.Emit(reconcileLogger, decision.Events)
	return ctrl.Result{RequeueAfter: decision.RequeueAfter}, nil
}

func (r *Reconciler) crLock(key string) *sync.Mutex {
	value, _ := r.CRLocks.LoadOrStore(key, &sync.Mutex{})
	return value.(*sync.Mutex)
}

func (r *Reconciler) applyClient() client.Client {
	if r.ApplyClient != nil {
		return r.ApplyClient
	}
	return r.Client
}
