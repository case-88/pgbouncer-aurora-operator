// Unit tests for the pump: call order, error handling, and requeue
// propagation.
package runtime

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/zapr"
	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	apitypes "k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observe"
)

func TestSharedLogFormatsExposeSourceAndCapHighLevels(t *testing.T) {
	for _, format := range []logging.Format{logging.FormatPlain, logging.FormatJSON} {
		for _, level := range []zapcore.Level{zapcore.DPanicLevel, zapcore.PanicLevel, zapcore.FatalLevel} {
			output := encodeSyntheticLogEntry(t, format, "runtime.reconcile", level)
			if format == logging.FormatPlain {
				if !strings.Contains(output, "  ERROR  runtime.reconcile  ") {
					t.Fatalf("plain %s output = %q", level, output)
				}
				continue
			}
			if !strings.Contains(output, `"level":"error"`) || !strings.Contains(output, `"source":"runtime.reconcile"`) {
				t.Fatalf("json %s output = %q", level, output)
			}
		}
	}
}

func TestReconcileControllerOptionsExposeSourceAndCR(t *testing.T) {
	for _, format := range []logging.Format{logging.FormatPlain, logging.FormatJSON} {
		output := encodeReconcileLogEntry(t, format, "pg-poc")
		if format == logging.FormatPlain {
			if !strings.Contains(output, "  INFO   runtime.reconcile    [pg-poc]  test event") {
				t.Fatalf("plain output = %q", output)
			}
			continue
		}
		if !strings.Contains(output, `"source":"runtime.reconcile"`) ||
			!strings.Contains(output, `"cr":"pg-poc"`) {
			t.Fatalf("json output = %q", output)
		}
	}
}

func TestLogEventSourceVocabularyAndOverride(t *testing.T) {
	for _, source := range logging.Sources {
		if len(source) > logging.SourceColumnWidth {
			t.Fatalf("source %q exceeds the plain column width %d", source, logging.SourceColumnWidth)
		}
	}
	paddedFailover := logging.SourceFailover + strings.Repeat(" ", logging.SourceColumnWidth-len(logging.SourceFailover))
	for _, format := range []logging.Format{logging.FormatPlain, logging.FormatJSON} {
		output := emitSourcedLogEvent(t, format)
		if strings.Contains(output, "logging.source") {
			t.Fatalf("reserved source key leaked into %s output: %q", format, output)
		}
		if format == logging.FormatPlain {
			if !strings.Contains(output, "  INFO   "+paddedFailover+"  [pg-poc]  test event") {
				t.Fatalf("plain output = %q", output)
			}
			continue
		}
		if !strings.Contains(output, `"source":"failover"`) || !strings.Contains(output, `"cr":"pg-poc"`) {
			t.Fatalf("json output = %q", output)
		}
	}
}

// emitSourcedLogEvent runs the real Emit path: the pump logger carries its own
// name, and the event's Source must replace it in the rendered line.
func emitSourcedLogEvent(t *testing.T, format logging.Format) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create log pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = writer
	logger := logging.New(format, false).WithName("runtime.reconcile").WithValues("cr", "pg-poc")
	os.Stderr = previous

	logging.Emit(logger, []logging.Event{{Source: logging.SourceFailover, Summary: "test event"}})
	if err := writer.Close(); err != nil {
		t.Fatalf("close log writer: %v", err)
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read log output: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close log reader: %v", err)
	}
	return string(raw)
}

func TestReconcileLoadsCRFromDirectClient(t *testing.T) {
	scheme := acceptanceScheme(t)
	cachedBase := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		Build()
	liveBase := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(acceptanceCR()).
		Build()

	cachedGets := 0
	cached := interceptor.NewClient(cachedBase, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.PgBouncerAurora); ok {
				cachedGets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	liveGets := 0
	live := interceptor.NewClient(liveBase, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.PgBouncerAurora); ok {
				liveGets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	r := &Reconciler{
		Client:      cached,
		ApplyClient: live,
		Observer: observe.Observer{
			Now: func() time.Time { return time.Unix(1752300000, 0) },
		},
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sample"}}
	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("reconcile from direct state: %v", err)
	}
	if cachedGets != 0 {
		t.Fatalf("reconcile loaded CR status from the informer cache %d times", cachedGets)
	}
	if liveGets == 0 {
		t.Fatal("reconcile never loaded the current CR from the direct client")
	}
}

func newCoordinatorReconcileFixture(t *testing.T) (*v1alpha1.PgBouncerAurora, client.WithWatch, *observe.ObservationCoordinator, *Reconciler, ctrl.Request) {
	t.Helper()
	now := time.Unix(1_752_300_000, 0)
	cr := acceptanceCR()
	cr.UID = types.UID("uid-checkpoint-ack")
	cr.Spec.Discovery.EndpointDomain = "example"
	observedAt := metav1.NewTime(now)
	healthySince := metav1.NewTime(now.Add(-time.Minute))
	cr.Status.Topology = v1alpha1.TopologyStatus{
		Confidence: "Confirmed",
		Writer:     "db-1",
		Readers:    []string{"db-0", "db-2"},
		LastDiscovery: v1alpha1.DiscoveryStatus{
			Writer: "db-1", Readers: []string{"db-0", "db-2"},
			Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"},
			Port:      5432, ObservedAt: &observedAt,
		},
		Health: map[string]v1alpha1.InstanceHealthStatus{},
	}
	for _, member := range []string{"db-0", "db-1", "db-2"} {
		cr.Status.Topology.Health[member] = v1alpha1.InstanceHealthStatus{
			Phase: v1alpha1.HealthHealthy, RecoveryStreak: 1,
			RecoveringSince: &healthySince, LastObservedAt: &observedAt,
		}
	}
	base := fake.NewClientBuilder().
		WithScheme(acceptanceScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()
	coordinator := observe.NewObservationCoordinator(observe.CoordinatorOptions{
		DirectWorkers: 4,
		SQLWorkers:    1,
		Clock:         func() time.Time { return now },
		DirectExecutor: func(_ context.Context, _ *v1alpha1.PgBouncerAurora, subscription observe.DirectSubscription) observe.HostCheck {
			return observe.HostCheck{
				Reachable: true, Identity: subscription.Key.Member,
				ReadOnly: subscription.Key.Member != "db-1", InRecovery: subscription.Key.Member != "db-1",
			}
		},
		SourceDiscoveryExecutor: func(context.Context, *v1alpha1.PgBouncerAurora) observe.DiscoveryObservation {
			return observe.DiscoveryObservation{
				Ran: true, Writer: "db-1", Readers: []string{"db-0", "db-2"},
				Endpoints: map[string]string{"db-0": "db-0.example", "db-1": "db-1.example", "db-2": "db-2.example"}, Port: 5432,
			}
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- coordinator.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("coordinator stopped with error: %v", err)
		}
	})
	reconciler := &Reconciler{
		Client: base,
		Observer: observe.Observer{
			Client: base, Coordinator: coordinator, Now: func() time.Time { return now },
			DiscoveryInterval: 3 * time.Second, MonitorInterval: 10 * time.Second,
		},
	}
	loaded := &v1alpha1.PgBouncerAurora{}
	key := client.ObjectKeyFromObject(cr)
	if err := base.Get(context.Background(), key, loaded); err != nil {
		t.Fatalf("load CR for coordinator plan: %v", err)
	}
	if _, err := reconciler.Observer.Observe(context.Background(), loaded); err != nil {
		t.Fatalf("register coordinator plan: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if capture := coordinator.Capture(cr.UID, now); len(capture.DirectEdges) == 3 && capture.Discovery != nil {
			return cr, base, coordinator, reconciler, ctrl.Request{NamespacedName: key}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for coordinator direct and discovery capture")
	return nil, nil, nil, nil, ctrl.Request{}
}

func TestCoordinatorReplaysPendingResultUntilCheckpointAck(t *testing.T) {
	t.Run("checkpoint failure replays capture", func(t *testing.T) {
		cr, base, coordinator, reconciler, request := newCoordinatorReconcileFixture(t)
		failing := interceptor.NewClient(base, interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
				return errors.New("injected checkpoint failure")
			},
		})
		reconciler.ApplyClient = failing
		before := coordinator.Capture(cr.UID, time.Unix(1_752_300_000, 0))
		if _, err := reconciler.Reconcile(context.Background(), request); err == nil || !strings.Contains(err.Error(), "injected checkpoint failure") {
			t.Fatalf("checkpoint failure = %v", err)
		}
		after := coordinator.Capture(cr.UID, time.Unix(1_752_300_000, 0))
		if len(after.DirectEdges) != len(before.DirectEdges) || after.Token != before.Token {
			t.Fatalf("checkpoint failure acknowledged capture: before=%#v after=%#v", before, after)
		}
	})

	t.Run("publish failure acknowledges checkpointed capture", func(t *testing.T) {
		cr, base, coordinator, reconciler, request := newCoordinatorReconcileFixture(t)
		failing := interceptor.NewClient(base, interceptor.Funcs{
			Create: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if configMap, ok := obj.(*corev1.ConfigMap); ok && configMap.Name == "sample-writer" {
					return errors.New("injected writer publish failure")
				}
				return inner.Create(ctx, obj, opts...)
			},
		})
		reconciler.ApplyClient = failing
		if _, err := reconciler.Reconcile(context.Background(), request); err == nil || !strings.Contains(err.Error(), "injected writer publish failure") {
			t.Fatalf("publish failure = %v", err)
		}
		if after := coordinator.Capture(cr.UID, time.Unix(1_752_300_000, 0)); len(after.DirectEdges) != 0 || after.Discovery != nil {
			t.Fatalf("checkpointed capture replayed after publish failure: %#v", after)
		}
	})
}

func encodeReconcileLogEntry(t *testing.T, format logging.Format, crName string) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create log pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = writer
	defer func() { os.Stderr = previous }()

	options := reconcileControllerOptions(logging.New(format, false), 4)
	if options.MaxConcurrentReconciles != 4 || options.LogConstructor == nil {
		t.Fatalf("reconcile controller options = %+v", options)
	}
	logger := options.LogConstructor(&reconcile.Request{
		NamespacedName: types.NamespacedName{Name: crName},
	})
	logger.Info("test event")
	os.Stderr = previous
	if err := writer.Close(); err != nil {
		t.Fatalf("close log writer: %v", err)
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read log output: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close log reader: %v", err)
	}
	return string(raw)
}

func encodeSyntheticLogEntry(t *testing.T, format logging.Format, source string, level zapcore.Level) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("create log pipe: %v", err)
	}
	previous := os.Stderr
	os.Stderr = writer
	logger := logging.New(format, false).WithName(source)
	os.Stderr = previous

	underlier, ok := logger.GetSink().(zapr.Underlier)
	if !ok {
		t.Fatal("shared logger does not expose its zap underlier")
	}
	underlying := underlier.GetUnderlying()
	entry := zapcore.Entry{Time: time.Unix(1752300000, 0), Level: level, LoggerName: underlying.Name(), Message: "test event"}
	if err := underlying.Core().Write(entry, nil); err != nil {
		t.Fatalf("write synthetic log entry: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close log writer: %v", err)
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read log output: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close log reader: %v", err)
	}
	return string(raw)
}

// --watch-names: an empty list admits every CR; a non-empty list admits
// exactly the named ones (the CR watch filter in SetupWithManager).
func TestWatchNamesPredicate(t *testing.T) {
	sample := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "sample"}}
	other := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Name: "other"}}

	open := watchNamesPredicate(nil)
	if !open.Generic(event.GenericEvent{Object: sample}) {
		t.Fatalf("an empty watch-names list must admit every CR")
	}
	scoped := watchNamesPredicate([]string{"sample"})
	if !scoped.Generic(event.GenericEvent{Object: sample}) {
		t.Fatalf("a named CR must be admitted")
	}
	if scoped.Generic(event.GenericEvent{Object: other}) {
		t.Fatalf("a CR outside watch-names must be filtered out")
	}
}

// recordingReconciler records which request names reached the inner
// reconciler.
type recordingReconciler struct{ names []string }

func (r *recordingReconciler) Reconcile(_ context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.names = append(r.names, req.Name)
	return ctrl.Result{}, nil
}

// scopedReconciler is the real --watch-names boundary: Owns events and
// RequeueAfter re-enqueues bypass watch predicates, so a request for an
// excluded CR must be dropped by name BEFORE it reaches the pump — else a
// single leaked event self-perpetuates via RequeueAfter.
func TestScopedReconcilerDropsExcludedRequests(t *testing.T) {
	inner := &recordingReconciler{}
	scoped := scopedReconciler([]string{"a"}, inner)

	if _, err := scoped.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "b"}}); err != nil {
		t.Fatalf("excluded request: %v", err)
	}
	if _, err := scoped.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "a"}}); err != nil {
		t.Fatalf("admitted request: %v", err)
	}
	if len(inner.names) != 1 || inner.names[0] != "a" {
		t.Fatalf("only the admitted CR may reach the pump, got %v", inner.names)
	}

	// Empty watch-names: pass-through, no wrapper.
	open := scopedReconciler(nil, inner)
	if _, err := open.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "b"}}); err != nil {
		t.Fatalf("open request: %v", err)
	}
	if len(inner.names) != 2 || inner.names[1] != "b" {
		t.Fatalf("empty watch-names must admit everything, got %v", inner.names)
	}
}

// fakeRDSObserver returns a canned periodic observation and counts offers.
type fakeRDSObserver struct {
	observation observe.RDSObservation
	offers      int
}

type batchRDSObserver struct {
	batches            int
	startupSawFreshRDS bool
}

type dueBatchRDSObserver struct {
	batchRDSObserver
	due bool
}

func (f *dueBatchRDSObserver) PeriodicDue(*v1alpha1.PgBouncerAurora) bool {
	return f.due
}

type failedStartupRDSObserver struct{ calls int }

type startupSignalRDSObserver struct {
	called chan struct{}
}

func (f *startupSignalRDSObserver) ObservePeriodic(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	return observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
}

func (f *startupSignalRDSObserver) ObservePeriodicBatch(_ context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]observe.RDSObservation {
	select {
	case f.called <- struct{}{}:
	default:
	}
	result := make(map[types.NamespacedName]observe.RDSObservation, len(crs))
	for i := range crs {
		cr := &crs[i]
		result[types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}] = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess, ObservedAt: time.Unix(1752300000, 0), Writer: "db-writer",
		}
	}
	return result
}

func (*startupSignalRDSObserver) PeriodicDue(*v1alpha1.PgBouncerAurora) bool {
	return false
}

func (f *failedStartupRDSObserver) ObservePeriodic(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	return observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
}

func (f *failedStartupRDSObserver) ObservePeriodicBatch(_ context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]observe.RDSObservation {
	f.calls++
	result := make(map[types.NamespacedName]observe.RDSObservation, len(crs))
	for i := range crs {
		cr := &crs[i]
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		result[key] = observe.RDSObservation{Outcome: observe.RDSOutcomeFailed, Err: "startup failure"}
	}
	return result
}

func (*failedStartupRDSObserver) PeriodicDue(*v1alpha1.PgBouncerAurora) bool {
	return false
}

func (f *batchRDSObserver) ObservePeriodic(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	return observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
}

func (f *batchRDSObserver) ObservePeriodicBatch(_ context.Context, crs []v1alpha1.PgBouncerAurora) map[types.NamespacedName]observe.RDSObservation {
	f.batches++
	if len(crs) > 0 {
		f.startupSawFreshRDS = crs[0].Status.RDS.RefreshedAt != nil || crs[0].Status.RDS.BluegreenRefreshedAt != nil
	}
	result := make(map[types.NamespacedName]observe.RDSObservation, len(crs))
	for i := range crs {
		cr := &crs[i]
		result[types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}] = observe.RDSObservation{
			Outcome: observe.RDSOutcomeSuccess, ObservedAt: time.Unix(1752300000, 0), Writer: "db-writer",
		}
	}
	return result
}

func (f *fakeRDSObserver) ObservePeriodic(context.Context, *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	f.offers++
	return f.observation
}

type blockingPeriodicRDS struct {
	started chan string
	release <-chan struct{}
}

func (r blockingPeriodicRDS) ObservePeriodic(_ context.Context, cr *v1alpha1.PgBouncerAurora) observe.RDSObservation {
	r.started <- cr.Name
	if cr.Name == "a" {
		<-r.release
	}
	return observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}
}

type fakeManagerSelf struct {
	observation observe.ManagerSelfObservation
}

func (f *fakeManagerSelf) ObserveSelf(context.Context) observe.ManagerSelfObservation {
	return f.observation
}

func readyManagerSelf() *fakeManagerSelf {
	return &fakeManagerSelf{observation: observe.ManagerSelfObservation{
		Observed:       true,
		Ready:          true,
		LatestRevision: true,
		Image:          "agent:operator",
	}}
}

func schedulerScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	scheme := k8sruntime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}
	return scheme
}

func TestSchedulerCoordinatorEventEnqueuesReconcile(t *testing.T) {
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	s := &Scheduler{}
	if !s.OfferObservation(key) {
		t.Fatal("coordinator event was rejected by an empty scheduler queue")
	}
	select {
	case event := <-s.channel():
		if event.Object.GetNamespace() != key.Namespace || event.Object.GetName() != key.Name {
			t.Fatalf("coordinator event = %s/%s, want %s", event.Object.GetNamespace(), event.Object.GetName(), key)
		}
	default:
		t.Fatal("coordinator event did not enqueue a reconcile")
	}
}

func TestSchedulerArmsAndConsumesOnlyRDSImmediate(t *testing.T) {
	now := time.Unix(1752300000, 0)
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	s := &Scheduler{}
	s.ArmObservation(key, observe.ObservationRequest{
		Discovery:       observe.ObservationLaneRequest{NotBefore: now},
		TargetDiscovery: observe.ObservationLaneRequest{NotBefore: now},
		Monitor: observe.MonitorLaneRequest{
			ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
			Scope:                  observe.MonitorScopeTargetsOnly,
			Targets:                map[string]string{"db-2": "db-2.example"},
			FirstTarget:            "db-2",
		},
		RDSImmediate: observe.RDSImmediateLaneRequest{
			ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
			Scope:                  observe.RDSImmediateCore,
			Reason:                 observe.RDSImmediateFailoverWriter,
			Target:                 "db-1",
		},
	})
	if trigger := s.TakeImmediateTrigger(key, now); trigger.RDSImmediate != observe.RDSImmediateCore ||
		trigger.RDSImmediateReason != observe.RDSImmediateFailoverWriter || trigger.RDSImmediateTarget != "db-1" ||
		trigger.DiscoveryDue || trigger.TargetDiscoveryDue || trigger.MonitorDue {
		t.Fatalf("scheduler retained a non-RDS lane or lost immediate provenance: %#v", trigger)
	}
	if trigger := s.TakeImmediateTrigger(key, now); trigger.RDSImmediate != observe.RDSImmediateNone {
		t.Fatalf("RDS immediate was not consumed once: %#v", trigger)
	}
}

func TestSchedulerCoalescesImmediateRDSIntoOneBroadestRequest(t *testing.T) {
	now := time.Unix(1752300000, 0)
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	s := &Scheduler{}
	s.ArmImmediate(key, observe.RDSImmediateLaneRequest{
		ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
		Scope:                  observe.RDSImmediateCore,
		Reason:                 observe.RDSImmediateFailoverWriter,
		Target:                 "db-1",
	})
	s.ArmImmediate(key, observe.RDSImmediateLaneRequest{
		ObservationLaneRequest: observe.ObservationLaneRequest{NotBefore: now},
		Scope:                  observe.RDSImmediateBlueGreen,
		Reason:                 observe.RDSImmediateBlueGreenTerminal,
	})

	if trigger := s.TakeImmediateTrigger(key, now); trigger.RDSImmediate != observe.RDSImmediateBlueGreen ||
		trigger.RDSImmediateReason != observe.RDSImmediateBlueGreenTerminal {
		t.Fatalf("coalesced immediate trigger = %#v, want BlueGreen terminal", trigger)
	}
	if trigger := s.TakeImmediateTrigger(key, now); trigger.RDSImmediate != observe.RDSImmediateNone {
		t.Fatalf("immediate request was not consumed once: %#v", trigger)
	}
}

func TestSchedulerIssuesStartupUpgradeTriggerExactlyOnce(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now)
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup {
		t.Fatalf("startup trigger = %q, want Startup", got.Kind)
	}

	// A second tick in the same process never recreates the startup trigger.
	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now.Add(time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("startup trigger repeated: %q", got.Kind)
	}
}

func TestSchedulerWaitsForAllInitialClaimChecks(t *testing.T) {
	now := time.Unix(1752300000, 0)
	first := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "first", UID: "uid-first",
	}}
	second := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "second", UID: "uid-second",
	}}
	base := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(&first, &second).Build()
	failSecond := true
	claimsClient := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isLease := obj.(*coordinationv1.Lease); isLease &&
				key.Name == ClaimLeaseName(second.Name) && failSecond {
				failSecond = false
				return errors.New("temporary lease read failure")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	claims := newClaims(claimsClient, "default/op-a", &now)
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	crs := []v1alpha1.PgBouncerAurora{first, second}

	filtered := claims.FilterHeld(context.Background(), crs, now)
	held, complete := filtered.Held, len(filtered.Unknown) == 0
	if complete || len(held) != 1 || len(filtered.Unknown) != 1 {
		t.Fatalf("partial claim pass = %#v, want one held and one unknown", filtered)
	}
	s.initializeUpgradeLifecycle(context.Background(), held, len(crs), complete, now)
	if s.lifecycle != upgradeLifecycleInitializing {
		t.Fatalf("partial claim pass closed startup lifecycle: %v", s.lifecycle)
	}
	for _, cr := range crs {
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
			t.Fatalf("partial claim pass authorized %s: %q", cr.Name, got.Kind)
		}
	}

	filtered = claims.FilterHeld(context.Background(), crs, now.Add(time.Second))
	held, complete = filtered.Held, len(filtered.Unknown) == 0
	if complete || len(held) != 1 || len(filtered.Unknown) != 1 {
		t.Fatalf("claim retry wait = %#v, want one held and one unknown", filtered)
	}
	s.initializeUpgradeLifecycle(context.Background(), held, len(crs), complete, now.Add(time.Second))
	if s.lifecycle != upgradeLifecycleInitializing {
		t.Fatalf("claim retry wait closed startup lifecycle: %v", s.lifecycle)
	}

	now = now.Add(DefaultClaimRenew + time.Second)
	filtered = claims.FilterHeld(context.Background(), crs, now)
	held, complete = filtered.Held, len(filtered.Unknown) == 0
	if !complete || len(held) != 2 {
		t.Fatalf("recovered claim pass = %#v, want two held", filtered)
	}
	s.initializeUpgradeLifecycle(context.Background(), held, len(crs), complete, now)
	if s.lifecycle != upgradeLifecycleRunning {
		t.Fatalf("complete claim pass left startup lifecycle at %v", s.lifecycle)
	}
	for _, cr := range crs {
		key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
		if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup {
			t.Fatalf("complete claim pass trigger for %s = %q, want Startup", cr.Name, got.Kind)
		}
	}
}

func TestSchedulerEmptyInitialListWaitsForFirstCR(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}

	s.initializeUpgradeLifecycle(context.Background(), nil, 0, true, now)
	if s.lifecycle != upgradeLifecycleInitializing {
		t.Fatalf("empty informer list consumed startup lifecycle: %v", s.lifecycle)
	}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now.Add(time.Second))
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup {
		t.Fatalf("first observed CR startup trigger = %q, want Startup", got.Kind)
	}
	if s.lifecycle != upgradeLifecycleRunning {
		t.Fatalf("lifecycle = %v, want Running after authorization", s.lifecycle)
	}
}

func TestSchedulerClosesStartupAfterForeignClaimsAreResolved(t *testing.T) {
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	s.initializeUpgradeLifecycle(context.Background(), nil, 1, true, time.Unix(1752300000, 0))
	if s.lifecycle != upgradeLifecycleRunning {
		t.Fatalf("resolved foreign claims left startup lifecycle at %v", s.lifecycle)
	}
}

func TestSchedulerRequiresLeaderElection(t *testing.T) {
	if !(&Scheduler{}).NeedLeaderElection() {
		t.Fatal("scheduler must run only on the elected leader")
	}
}

func TestSchedulerStartupChecksButDoesNotAuthorizeCRWithUpgradeWindow(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Agent: v1alpha1.AgentSpec{
			UpgradePolicy: v1alpha1.AgentUpgradeSmart,
			UpgradeWindow: "0 3 * * *",
		}},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf()}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartupCheck || got.AllowsStart() || !got.AllowsCheck() || !got.Manager.CanAuthorizeUpgrade() {
		t.Fatalf("windowed startup must check without campaign authority: %#v", got)
	}
}

func TestSchedulerStartupWaitsForReadyLatestManager(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	manager := readyManagerSelf()
	manager.observation.Ready = false
	s := &Scheduler{ManagerSelf: manager}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("unready manager must not authorize startup: %q", got.Kind)
	}

	manager.observation.Ready = true
	s.initializeUpgradeLifecycle(context.Background(), []v1alpha1.PgBouncerAurora{cr}, 1, true, now.Add(time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerStartup || !got.Manager.CanAuthorizeUpgrade() {
		t.Fatalf("ready latest manager must authorize startup exactly once: %#v", got)
	}
}

func TestSchedulerCronUpgradeTriggerDoesNotReplayAtRegistration(t *testing.T) {
	now := time.Date(2026, time.July, 13, 1, 0, 10, 0, time.UTC)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{
			Agent: v1alpha1.AgentSpec{
				UpgradePolicy: v1alpha1.AgentUpgradeSmart,
				UpgradeWindow: "* * * * *",
			},
		},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf(), lifecycle: upgradeLifecycleRunning}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}

	// Registering a schedule after the process is already running waits for
	// its next occurrence; it must not reinterpret the current minute as cron.
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("registration replayed cron: %q", got.Kind)
	}
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(50*time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerCron {
		t.Fatalf("cron trigger = %q, want Cron", got.Kind)
	}
	select {
	case event := <-s.channel():
		if event.Object.GetNamespace() != cr.Namespace || event.Object.GetName() != cr.Name {
			t.Fatalf("cron enqueue = %s/%s, want %s/%s", event.Object.GetNamespace(), event.Object.GetName(), cr.Namespace, cr.Name)
		}
	default:
		t.Fatal("cron trigger must enqueue an immediate reconcile")
	}
}

func TestSchedulerCronUpgradeTriggerHonorsIanaTimeZone(t *testing.T) {
	// 23:59:30 UTC is 08:59:30 in Asia/Seoul on the following local day.
	now := time.Date(2026, time.July, 13, 23, 59, 30, 0, time.UTC)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Agent: v1alpha1.AgentSpec{
			UpgradePolicy: v1alpha1.AgentUpgradeSmart,
			UpgradeWindow: "CRON_TZ=Asia/Seoul 0 9 * * *",
		}},
	}
	s := &Scheduler{ManagerSelf: readyManagerSelf(), lifecycle: upgradeLifecycleRunning}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now)
	s.enqueueCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(30*time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerCron {
		t.Fatalf("IANA-zone cron trigger = %q, want Cron", got.Kind)
	}
}

func TestSchedulerOrdinaryDueEnqueueNeverCreatesUpgradeTrigger(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	s := &Scheduler{DiscoveryInterval: time.Second}
	s.enqueueDue([]v1alpha1.PgBouncerAurora{cr}, now)
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("ordinary due enqueue created upgrade trigger: %q", got.Kind)
	}
}

func refreshRDSWorker(ctx context.Context, worker *RDSWorker, key types.NamespacedName) {
	refreshRDSWorkerBatch(ctx, worker, []types.NamespacedName{key})
}

func refreshRDSWorkerBatch(ctx context.Context, worker *RDSWorker, keys []types.NamespacedName) {
	if worker.Client == nil || worker.RDS == nil || len(keys) == 0 {
		return
	}
	current := make([]*v1alpha1.PgBouncerAurora, 0, len(keys))
	for _, key := range keys {
		cr := &v1alpha1.PgBouncerAurora{}
		if err := worker.Client.Get(ctx, key, cr); err != nil {
			continue
		}
		if !worker.claimHeld(key, cr.UID) {
			continue
		}
		current = append(current, cr)
	}
	worker.observeAndWriteBatch(ctx, current, nil)
}

// The central RDS worker folds a live Success into status.rds (a patch
// touching only the cache) and writes nothing on a cadence denial.
func TestRDSWorkerFillsStatusRDS(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample", UID: "uid-sample"},
		Status:     v1alpha1.PgBouncerAuroraStatus{Topology: v1alpha1.TopologyStatus{Writer: "db-topology"}},
	}
	c := fake.NewClientBuilder().
		WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).
		Build()

	rds := &fakeRDSObserver{observation: observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}}
	w := &RDSWorker{Client: c, RDS: rds}
	key := types.NamespacedName{Namespace: "default", Name: "sample"}

	// A skipped periodic observation does not write the cache.
	refreshRDSWorker(context.Background(), w, key)
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.RDS.RefreshedAt != nil {
		t.Fatalf("a denied offer must not write the cache: %+v", got.Status.RDS)
	}

	// Live Success: the cache fills, stamped with the observation time.
	rds.observation = observe.RDSObservation{
		Outcome: observe.RDSOutcomeSuccess, ObservedAt: now, Writer: "db-1",
		Instances: map[string]observe.RDSInstance{"db-2": {Status: "deleting", DBI: "db-RES2"}},
		BlueGreen: observe.BlueGreenObservation{Checked: true, Exists: false},
	}
	refreshRDSWorker(context.Background(), w, key)
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	cache := got.Status.RDS
	if cache.ClusterWriter != "db-1" || cache.RefreshedAt == nil {
		t.Fatalf("a live Success must fill status.rds: %+v", cache)
	}
	if got.Status.Topology.Writer != "db-topology" {
		t.Fatalf("rds cache patch must preserve unrelated status: %+v", got.Status)
	}
	if cache.Instances["db-2"].DBI != "db-RES2" || cache.Instances["db-2"].Status != "deleting" {
		t.Fatalf("instance facts must persist: %+v", cache.Instances)
	}
	if cache.BluegreenRefreshedAt == nil {
		t.Fatalf("a live B/G lookup must stamp its own window: %+v", cache)
	}
}

func TestRDSWorkerPassesCRsToOneBatchObserver(t *testing.T) {
	first := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "first"}}
	second := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "second"}}
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(first, second).Build()
	observer := &batchRDSObserver{}
	worker := &RDSWorker{Client: c, RDS: observer}
	keys := []types.NamespacedName{{Namespace: "default", Name: "first"}, {Namespace: "default", Name: "second"}}
	refreshRDSWorkerBatch(context.Background(), worker, keys)
	if observer.batches != 1 {
		t.Fatalf("batch observer calls = %d, want 1", observer.batches)
	}
	for _, key := range keys {
		cr := &v1alpha1.PgBouncerAurora{}
		if err := c.Get(context.Background(), key, cr); err != nil {
			t.Fatalf("get %s: %v", key.Name, err)
		}
		if cr.Status.RDS.ClusterWriter != "db-writer" {
			t.Fatalf("%s cache = %+v", key.Name, cr.Status.RDS)
		}
	}
}

func TestRDSWorkerCachedPrefilterSkipsUncachedGet(t *testing.T) {
	refreshed := metav1.NewTime(time.Unix(1752300000, 0))
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Status: v1alpha1.PgBouncerAuroraStatus{RDS: v1alpha1.RDSCacheStatus{
			RefreshedAt:          &refreshed,
			BluegreenRefreshedAt: &refreshed,
		}},
	}
	base := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	directGets := 0
	direct := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.PgBouncerAurora); ok {
				directGets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	observer := &dueBatchRDSObserver{due: false}
	worker := &RDSWorker{
		Client: direct,
		Reader: base,
		RDS:    observer,
		startupByUID: map[types.UID]rdsStartupPhase{
			cr.UID: rdsStartupInitialized,
		},
	}
	worker.refreshAll(context.Background())
	if directGets != 0 {
		t.Fatalf("fresh cached CR caused %d uncached GETs, want 0", directGets)
	}
	if observer.batches != 0 {
		t.Fatalf("fresh cached CR reached observer %d times, want 0", observer.batches)
	}
}

func TestRDSWorkerRefreshBatchReadsSkippedCROnce(t *testing.T) {
	cr := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"}}
	base := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	gets := 0
	direct := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*v1alpha1.PgBouncerAurora); ok {
				gets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	worker := &RDSWorker{
		Client: direct,
		RDS:    &fakeRDSObserver{observation: observe.RDSObservation{Outcome: observe.RDSOutcomeSkipped}},
	}
	refreshRDSWorkerBatch(context.Background(), worker, []types.NamespacedName{{Namespace: "default", Name: "sample"}})
	if gets != 1 {
		t.Fatalf("refreshBatch CR GETs = %d, want 1", gets)
	}
}

func TestRDSWorkerHandsFailedStartupObservationToPeriodicCadence(t *testing.T) {
	refreshed := metav1.NewTime(time.Unix(1752300000, 0))
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Status: v1alpha1.PgBouncerAuroraStatus{RDS: v1alpha1.RDSCacheStatus{
			RefreshedAt:          &refreshed,
			BluegreenRefreshedAt: &refreshed,
		}},
	}
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	observer := &failedStartupRDSObserver{}
	worker := &RDSWorker{Client: c, Reader: c, RDS: observer, Interval: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Start(ctx) }()
	time.Sleep(60 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("worker exit: %v", err)
	}
	if observer.calls != 1 {
		t.Fatalf("startup calls = %d, want one failed API attempt before periodic handoff", observer.calls)
	}
	if worker.startupPhase(cr.UID) != rdsStartupAttempted {
		t.Fatalf("startup phase = %d, want attempted", worker.startupPhase(cr.UID))
	}
}

func TestRDSWorkerEmptyInitialListKeepsStartupPending(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		Build()
	observer := &dueBatchRDSObserver{due: false}
	worker := &RDSWorker{Client: c, Reader: c, RDS: observer}
	worker.refreshAll(context.Background())
	if len(worker.startupByUID) != 0 || observer.batches != 0 {
		t.Fatalf("empty initial list consumed startup lifecycle: phases=%v batches=%d", worker.startupByUID, observer.batches)
	}
}

func TestRDSWorkerInitializesCRAfterCacheIsEmptyPastLegacyAttemptLimit(t *testing.T) {
	refreshed := metav1.NewTime(time.Unix(1752300000, 0))
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample", UID: "uid-sample"},
		Status: v1alpha1.PgBouncerAuroraStatus{RDS: v1alpha1.RDSCacheStatus{
			RefreshedAt:          &refreshed,
			BluegreenRefreshedAt: &refreshed,
		}},
	}
	base := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	lists := 0
	delayedReader := interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			if lists <= 3 {
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})
	observer := &startupSignalRDSObserver{called: make(chan struct{}, 1)}
	worker := &RDSWorker{Client: base, Reader: delayedReader, RDS: observer, Interval: 10 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Start(ctx) }()
	select {
	case <-observer.called:
		cancel()
	case <-time.After(250 * time.Millisecond):
		cancel()
		t.Fatal("CR appearing after the legacy startup limit never received its startup RDS observation")
	}
	if err := <-done; err != nil {
		t.Fatalf("worker exit: %v", err)
	}
}

func TestRDSWorkerCacheSyncBarrierPrecedesStartupObservation(t *testing.T) {
	lists := 0
	base := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).Build()
	reader := interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return c.List(ctx, list, opts...)
		},
	})
	observer := &startupSignalRDSObserver{called: make(chan struct{}, 1)}
	worker := &RDSWorker{
		Client:           base,
		Reader:           reader,
		RDS:              observer,
		WaitForCacheSync: func(context.Context) bool { return false },
	}
	if err := worker.Start(context.Background()); err != nil {
		t.Fatalf("worker exit: %v", err)
	}
	if lists != 0 {
		t.Fatalf("worker listed CRs before cache sync: lists=%d", lists)
	}
	select {
	case <-observer.called:
		t.Fatal("worker called RDS before cache sync")
	default:
	}
}

func TestRDSWorkerStartupLifecycleClassifiesObserverOutcomes(t *testing.T) {
	worker := &RDSWorker{}
	uid := types.UID("uid-sample")
	for _, outcome := range []string{observe.RDSOutcomeBusy, observe.RDSOutcomeSkipped} {
		worker.advanceStartup(uid, outcome)
		if phase := worker.startupPhase(uid); phase != rdsStartupUninitialized {
			t.Fatalf("ticket denial %s consumed startup: phase=%d", outcome, phase)
		}
	}
	worker.advanceStartup(uid, observe.RDSOutcomeFailed)
	if phase := worker.startupPhase(uid); phase != rdsStartupAttempted {
		t.Fatalf("failed API call phase=%d, want attempted", phase)
	}
	worker.advanceStartup(uid, observe.RDSOutcomeSuccess)
	if phase := worker.startupPhase(uid); phase != rdsStartupInitialized {
		t.Fatalf("successful API call phase=%d, want initialized", phase)
	}
}

func TestRDSWorkerReplacementUIDGetsIndependentStartupObservation(t *testing.T) {
	refreshed := metav1.NewTime(time.Unix(1752300000, 0))
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample", UID: "uid-new"},
		Status: v1alpha1.PgBouncerAuroraStatus{RDS: v1alpha1.RDSCacheStatus{
			RefreshedAt:          &refreshed,
			BluegreenRefreshedAt: &refreshed,
		}},
	}
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	observer := &startupSignalRDSObserver{called: make(chan struct{}, 1)}
	worker := &RDSWorker{
		Client: c,
		Reader: c,
		RDS:    observer,
		startupByUID: map[types.UID]rdsStartupPhase{
			"uid-old": rdsStartupInitialized,
		},
	}
	worker.refreshAll(context.Background())
	select {
	case <-observer.called:
	default:
		t.Fatal("replacement UID inherited the old object's initialized lifecycle")
	}
	if phase := worker.startupPhase(cr.UID); phase != rdsStartupInitialized {
		t.Fatalf("replacement UID phase=%d, want initialized", phase)
	}
	if _, exists := worker.startupByUID["uid-old"]; exists {
		t.Fatal("deleted UID remained in startup lifecycle")
	}
}

func TestRDSWorkerStartupForcesObservationWithoutMutatingTimestampInput(t *testing.T) {
	refreshed := metav1.NewTime(time.Unix(1752300000, 0))
	blueGreen := metav1.NewTime(time.Unix(1752300010, 0))
	cr := &v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Status: v1alpha1.PgBouncerAuroraStatus{RDS: v1alpha1.RDSCacheStatus{
			RefreshedAt:          &refreshed,
			BluegreenRefreshedAt: &blueGreen,
		}},
	}
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(cr).Build()
	observer := &batchRDSObserver{}
	worker := &RDSWorker{Client: c, RDS: observer}
	worker.refreshLoadedBatch(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, map[types.UID]struct{}{cr.UID: {}})
	if observer.startupSawFreshRDS {
		t.Fatal("startup observation must ignore durable cadence timestamps in its input copy")
	}
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.RDS.RefreshedAt == nil || got.Status.RDS.BluegreenRefreshedAt == nil {
		t.Fatalf("startup forcing must not erase durable timestamps: %+v", got.Status.RDS)
	}
}

func TestSchedulerTickDoesNotWaitForBlockedPeriodicRDS(t *testing.T) {
	first := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "a"}}
	second := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "b"}}
	c := fake.NewClientBuilder().WithScheme(schedulerScheme(t)).WithObjects(first, second).Build()
	release := make(chan struct{})
	rds := blockingPeriodicRDS{started: make(chan string, 4), release: release}
	worker := &RDSWorker{Client: c, RDS: rds}
	go func() {
		refreshRDSWorkerBatch(context.Background(), worker, []types.NamespacedName{{Namespace: "default", Name: "a"}, {Namespace: "default", Name: "b"}})
	}()
	select {
	case got := <-rds.started:
		if got != "a" {
			t.Fatalf("first periodic call = %q, want a", got)
		}
	case <-time.After(time.Second):
		t.Fatal("first periodic call did not start")
	}
	scheduler := &Scheduler{
		Client:            c,
		DiscoveryInterval: time.Minute,
		MonitorInterval:   time.Minute,
	}
	tickDone := make(chan struct{})
	go func() {
		scheduler.tick(context.Background())
		close(tickDone)
	}()
	select {
	case <-tickDone:
		// The blocked AWS-equivalent call is isolated in the worker.
	case <-time.After(time.Second):
		t.Fatal("scheduler tick waited for periodic RDS work")
	}

	close(release)
	select {
	case got := <-rds.started:
		if got != "b" {
			t.Fatalf("second periodic call = %q, want b; duplicate a was queued", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second queued periodic call did not run")
	}
}

// ---- Runtime ownership claim acceptance ----

func claimScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	scheme := schedulerScheme(t)
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatalf("coordination scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("core scheme: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("apps scheme: %v", err)
	}
	return scheme
}

func claimCR(uid string) *v1alpha1.PgBouncerAurora {
	return &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "sample", UID: apitypes.UID(uid),
	}}
}

func newClaims(c client.Client, operatorID string, now *time.Time) *OperatorClaims {
	return &OperatorClaims{
		Client:     c,
		OperatorID: operatorID,
		Now:        func() time.Time { return *now },
	}
}

func TestOperatorClaimsForgetUnseenRemovesDeletedAndRecreatedEntries(t *testing.T) {
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	claims := &OperatorClaims{
		held:        map[types.NamespacedName]claimRecord{key: {uid: "old", at: time.Now()}},
		denied:      map[types.NamespacedName]claimRecord{key: {uid: "old", at: time.Now()}},
		lastAttempt: map[types.NamespacedName]claimRecord{key: {uid: "old", at: time.Now()}},
	}

	claims.ForgetUnseen([]v1alpha1.PgBouncerAurora{{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "sample", UID: "new",
	}}})
	if len(claims.held) != 0 || len(claims.denied) != 0 || len(claims.lastAttempt) != 0 {
		t.Fatalf("same-name replacement must clear all old claim records: held=%v denied=%v attempts=%v", claims.held, claims.denied, claims.lastAttempt)
	}

	claims.held[key] = claimRecord{uid: "new", at: time.Now()}
	claims.denied[key] = claimRecord{uid: "new", at: time.Now()}
	claims.lastAttempt[key] = claimRecord{uid: "new", at: time.Now()}
	claims.ForgetUnseen(nil)
	if len(claims.held) != 0 || len(claims.denied) != 0 || len(claims.lastAttempt) != 0 {
		t.Fatalf("deleted CR must clear all claim records: held=%v denied=%v attempts=%v", claims.held, claims.denied, claims.lastAttempt)
	}
}

func TestSchedulerForgetUnseenClearsEveryKeyedMap(t *testing.T) {
	now := time.Unix(1752300000, 0)
	key := types.NamespacedName{Namespace: "default", Name: "sample"}
	oldUID := apitypes.UID("old")
	s := &Scheduler{
		lastEnqueue:         map[types.NamespacedName]time.Time{key: now},
		lastDiscovery:       map[types.NamespacedName]time.Time{key: now},
		lastMonitor:         map[types.NamespacedName]time.Time{key: now},
		observationTriggers: map[types.NamespacedName]observe.ObservationTrigger{key: {MonitorDue: true}},
		upgradeTriggers:     map[types.NamespacedName]observe.UpgradeTrigger{key: {Kind: observe.UpgradeTriggerCron}},
		upgradeSchedules:    map[types.NamespacedName]upgradeSchedule{key: {expression: "* * * * *"}},
		trackedUIDs:         map[types.NamespacedName]types.UID{key: oldUID},
	}

	s.forgetUnseen([]v1alpha1.PgBouncerAurora{{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "sample", UID: "new",
	}}})
	if _, ok := s.lastEnqueue[key]; ok {
		t.Fatal("lastEnqueue survived a UID replacement")
	}
	if _, ok := s.lastDiscovery[key]; ok {
		t.Fatal("lastDiscovery survived a UID replacement")
	}
	if _, ok := s.lastMonitor[key]; ok {
		t.Fatal("lastMonitor survived a UID replacement")
	}
	if _, ok := s.observationTriggers[key]; ok {
		t.Fatal("observation trigger survived a UID replacement")
	}
	if _, ok := s.upgradeTriggers[key]; ok {
		t.Fatal("upgrade trigger survived a UID replacement")
	}
	if _, ok := s.upgradeSchedules[key]; ok {
		t.Fatal("upgrade schedule survived a UID replacement")
	}
	if got := s.trackedUIDs[key]; got != "new" {
		t.Fatalf("replacement UID was not tracked: %q", got)
	}

	s.forgetUnseen(nil)
	if len(s.trackedUIDs) != 0 {
		t.Fatalf("deleted CR remained tracked: %v", s.trackedUIDs)
	}
}

func TestSchedulerCronCalculationAndAuthorizationAreSeparate(t *testing.T) {
	now := time.Date(2026, time.July, 14, 1, 0, 10, 0, time.UTC)
	cr := v1alpha1.PgBouncerAurora{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "sample"},
		Spec: v1alpha1.PgBouncerAuroraSpec{Agent: v1alpha1.AgentSpec{
			UpgradePolicy: v1alpha1.AgentUpgradeSmart,
			UpgradeWindow: "* * * * *",
		}},
	}
	key := types.NamespacedName{Namespace: cr.Namespace, Name: cr.Name}
	s := &Scheduler{ManagerSelf: readyManagerSelf(), lifecycle: upgradeLifecycleRunning}

	if due := s.calculateCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now); len(due) != 0 {
		t.Fatalf("schedule registration must not be due: %d", len(due))
	}
	due := s.calculateCronUpgradeTriggers(context.Background(), []v1alpha1.PgBouncerAurora{cr}, now.Add(50*time.Second))
	if len(due) != 1 {
		t.Fatalf("one elapsed occurrence must be calculated: %d", len(due))
	}
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerNone {
		t.Fatalf("calculation must not create an upgrade trigger: %q", got.Kind)
	}
	select {
	case <-s.channel():
		t.Fatal("calculation must not enqueue a reconcile")
	default:
	}

	s.authorizeCronUpgradeTriggers(context.Background(), due, now.Add(50*time.Second))
	if got := s.TakeUpgradeTrigger(key); got.Kind != observe.UpgradeTriggerCron {
		t.Fatalf("authorization trigger = %q, want Cron", got.Kind)
	}
	select {
	case event := <-s.channel():
		if event.Object.GetName() != cr.Name {
			t.Fatalf("authorization enqueued %q, want %q", event.Object.GetName(), cr.Name)
		}
	default:
		t.Fatal("authorization must enqueue a reconcile")
	}
}

// (2) Two operator Deployment identities over one CR: exactly one performs
// the CR's work; the other skips — both in the pump permit and in the
// scheduler's claim gate.
func TestClaimTwoIdentitiesOneHolder(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := claimCR("uid-1")
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	a := newClaims(c, "default/op-a", &now)
	b := newClaims(c, "default/op-b", &now)

	if held, err := a.Permit(context.Background(), cr); err != nil || !held {
		t.Fatalf("first operator must claim an absent lease: held=%v err=%v", held, err)
	}
	if held, err := b.Permit(context.Background(), cr); err != nil || held {
		t.Fatalf("a foreign valid claim must be skipped without error: held=%v err=%v", held, err)
	}

	// The scheduler uses the ownership subsystem's filter: only the holder
	// keeps the CR.
	if got := a.FilterHeld(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, now); len(got.Held) != 1 || len(got.Foreign) != 0 || len(got.Unknown) != 0 {
		t.Fatalf("the holder's claim filter must keep the CR: %#v", got)
	}
	if got := b.FilterHeld(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, now); len(got.Held) != 0 || len(got.Foreign) != 1 || len(got.Unknown) != 0 {
		t.Fatalf("a non-holder's claim filter must classify the CR foreign: %#v", got)
	}

	// status.operatorClaim records the holder, not the skipper.
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.OperatorClaim.OperatorID != "default/op-a" {
		t.Fatalf("claim record = %+v", got.Status.OperatorClaim)
	}
}

func TestSchedulerClaimTriStateControlsCoordinatorLifecycle(t *testing.T) {
	now := time.Unix(1_752_300_000, 0)
	var clockNanos atomic.Int64
	clockNanos.Store(now.UnixNano())
	nowFn := func() time.Time { return time.Unix(0, clockNanos.Load()) }
	makeCR := func(name, uid string) *v1alpha1.PgBouncerAurora {
		return &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
			Namespace: "default", Name: name, UID: types.UID(uid),
		}}
	}
	held := makeCR("held", "uid-held")
	foreign := makeCR("foreign", "uid-foreign")
	unknown := makeCR("unknown", "uid-unknown")
	base := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(held, foreign, unknown).Build()
	foreignHolder := &OperatorClaims{Client: base, OperatorID: "default/op-b", Now: nowFn}
	if ok, err := foreignHolder.Permit(context.Background(), foreign); err != nil || !ok {
		t.Fatalf("seed foreign claim: held=%t err=%v", ok, err)
	}
	var failUnknown atomic.Bool
	failUnknown.Store(true)
	claimsClient := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isLease := obj.(*coordinationv1.Lease); isLease && key.Name == ClaimLeaseName(unknown.Name) && failUnknown.Load() {
				return errors.New("injected lease read failure")
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	claims := &OperatorClaims{Client: claimsClient, OperatorID: "default/op-a", Now: nowFn}
	executed := make(chan string, 3)
	coordinator := observe.NewObservationCoordinator(observe.CoordinatorOptions{
		DirectWorkers: 3,
		Clock:         nowFn,
		DirectExecutor: func(_ context.Context, cr *v1alpha1.PgBouncerAurora, _ observe.DirectSubscription) observe.HostCheck {
			executed <- cr.Name
			return observe.HostCheck{Reachable: true, Identity: cr.Name}
		},
	})
	for _, cr := range []*v1alpha1.PgBouncerAurora{held, foreign, unknown} {
		coordinator.Sync(cr, observe.ObservationPlan{Revision: 1, Direct: []observe.DirectSubscription{{
			Key:      observe.DirectSubscriptionKey{Lane: observe.DirectLaneSource, Member: cr.Name, Coordinate: "instance"},
			Endpoint: cr.Name + ".example", Port: 5432, Cadence: time.Hour, Revision: 1,
		}}})
	}
	scheduler := &Scheduler{Client: claimsClient, Claims: claims, Coordinator: coordinator, Now: nowFn}
	scheduler.tick(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- coordinator.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("coordinator stopped with error: %v", err)
		}
	})
	select {
	case got := <-executed:
		if got != held.Name {
			t.Fatalf("first executable claim = %s, want %s", got, held.Name)
		}
	case <-time.After(time.Second):
		t.Fatal("held coordinator plan did not execute")
	}
	select {
	case got := <-executed:
		t.Fatalf("foreign or unknown plan executed: %s", got)
	case <-time.After(20 * time.Millisecond):
	}

	failUnknown.Store(false)
	now = now.Add(DefaultClaimRenew + time.Second)
	clockNanos.Store(now.UnixNano())
	scheduler.tick(context.Background())
	select {
	case got := <-executed:
		if got != unknown.Name {
			t.Fatalf("recovered claim executed %s, want %s", got, unknown.Name)
		}
	case <-time.After(time.Second):
		t.Fatal("Unknown -> Held did not resume the preserved plan")
	}
	if capture := coordinator.Capture(foreign.UID, now); len(capture.DirectEdges) != 0 || len(capture.DirectLevels.Samples) != 0 {
		t.Fatalf("foreign claim retained coordinator facts: %#v", capture)
	}
}

func TestForeignClaimIsCachedUntilRenewAndInvalidatedByCRUID(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := claimCR("uid-1")
	base := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	holder := newClaims(base, "default/op-a", &now)
	if held, err := holder.Permit(context.Background(), cr); err != nil || !held {
		t.Fatalf("initial holder claim: held=%v err=%v", held, err)
	}

	leaseGets := 0
	observed := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*coordinationv1.Lease); ok {
				leaseGets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	contender := newClaims(observed, "default/op-b", &now)
	if held, err := contender.Permit(context.Background(), cr); err != nil || held {
		t.Fatalf("first foreign permit: held=%v err=%v", held, err)
	}
	if held, err := contender.Permit(context.Background(), cr); err != nil || held {
		t.Fatalf("cached foreign permit: held=%v err=%v", held, err)
	}
	if leaseGets != 1 {
		t.Fatalf("foreign result must suppress repeated Lease GETs before renew, got %d", leaseGets)
	}

	now = now.Add(DefaultClaimRenew + time.Second)
	if held, err := contender.Permit(context.Background(), cr); err != nil || held {
		t.Fatalf("renew foreign permit: held=%v err=%v", held, err)
	}
	if leaseGets != 2 {
		t.Fatalf("foreign cache must expire at claim renew, got %d Lease GETs", leaseGets)
	}

	if err := base.Delete(context.Background(), cr); err != nil {
		t.Fatalf("delete old CR: %v", err)
	}
	recreated := claimCR("uid-2")
	if err := base.Create(context.Background(), recreated); err != nil {
		t.Fatalf("create replacement CR: %v", err)
	}
	if err := base.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, recreated); err != nil {
		t.Fatalf("read replacement CR: %v", err)
	}
	if held, err := contender.Permit(context.Background(), recreated); err != nil || !held {
		t.Fatalf("new CR UID must bypass the foreign cache: held=%v err=%v", held, err)
	}
	if leaseGets != 3 {
		t.Fatalf("new CR UID must force one Lease GET, got %d", leaseGets)
	}
}

// (3) An expired lease (or a deleted one) hands over without generation
// regression: the new Deployment takes over and records itself.
func TestClaimExpiredLeaseTakenOver(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := claimCR("uid-1")
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	a := newClaims(c, "default/op-a", &now)
	if held, _ := a.Permit(context.Background(), cr); !held {
		t.Fatal("initial claim")
	}

	// Beyond the TTL with no renew: a second Deployment takes over.
	later := now.Add(DefaultClaimTTL + time.Second)
	b := newClaims(c, "default/op-b", &later)
	if held, err := b.Permit(context.Background(), cr); err != nil || !held {
		t.Fatalf("an expired claim must be taken over: held=%v err=%v", held, err)
	}
	got := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, got); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status.OperatorClaim.OperatorID != "default/op-b" {
		t.Fatalf("takeover must record the new holder: %+v", got.Status.OperatorClaim)
	}

	// Manual lease delete: the next permit re-creates (planned handoff).
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: ClaimLeaseName("sample")}}
	if err := c.Delete(context.Background(), lease); err != nil {
		t.Fatalf("delete lease: %v", err)
	}
	evenLater := later.Add(DefaultClaimRenew + time.Second)
	cNow := evenLater
	aAgain := newClaims(c, "default/op-a", &cNow)
	if held, err := aAgain.Permit(context.Background(), cr); err != nil || !held {
		t.Fatalf("a deleted lease must be claimable immediately: held=%v err=%v", held, err)
	}
}

// (4) A same-name CR recreated with a new UID: the old CR's lease is stale
// regardless of its renew time — the new CR replaces it immediately.
func TestClaimStaleUIDReplacedImmediately(t *testing.T) {
	now := time.Unix(1752300000, 0)
	old := claimCR("uid-old")
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(old).Build()

	a := newClaims(c, "default/op-a", &now)
	if held, _ := a.Permit(context.Background(), old); !held {
		t.Fatal("initial claim")
	}

	// The CR is recreated (new UID) while the old lease is still VALID.
	recreated := claimCR("uid-new")
	b := newClaims(c, "default/op-b", &now)
	if held, err := b.Permit(context.Background(), recreated); err != nil || !held {
		t.Fatalf("a stale-UID lease must be replaced immediately: held=%v err=%v", held, err)
	}
}

// (6) Heartbeat renewals touch the Lease only — no status churn.
func TestClaimRenewMakesNoStatusWrite(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := claimCR("uid-1")
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()

	a := newClaims(c, "default/op-a", &now)
	if held, _ := a.Permit(context.Background(), cr); !held {
		t.Fatal("initial claim")
	}
	first := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, first); err != nil {
		t.Fatalf("get: %v", err)
	}

	// Past the renew interval: Permit renews the lease, not the status.
	now = now.Add(DefaultClaimRenew + time.Second)
	if held, err := a.Permit(context.Background(), cr); err != nil || !held {
		t.Fatalf("renew: held=%v err=%v", held, err)
	}
	second := &v1alpha1.PgBouncerAurora{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sample"}, second); err != nil {
		t.Fatalf("get: %v", err)
	}
	if !second.Status.OperatorClaim.ClaimedAt.Time.Equal(first.Status.OperatorClaim.ClaimedAt.Time) {
		t.Fatalf("a heartbeat renew must not rewrite status.operatorClaim: %v -> %v",
			first.Status.OperatorClaim.ClaimedAt, second.Status.OperatorClaim.ClaimedAt)
	}
	if second.ResourceVersion != first.ResourceVersion {
		t.Fatalf("a heartbeat renew must not write the CR at all: rv %s -> %s", first.ResourceVersion, second.ResourceVersion)
	}
	lease := &coordinationv1.Lease{}
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: ClaimLeaseName("sample")}, lease); err != nil {
		t.Fatalf("lease: %v", err)
	}
	if !lease.Spec.RenewTime.Time.Equal(now) {
		t.Fatalf("the renew must advance the lease heartbeat: %v", lease.Spec.RenewTime)
	}
}

// Fail-closed: a Lease API failure stops this CR's work (permit error) and
// the scheduler gate drops the CR rather than guessing.
func TestClaimAPIErrorFailsClosed(t *testing.T) {
	now := time.Unix(1752300000, 0)
	cr := claimCR("uid-1")
	base := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(cr).Build()
	broken := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isLease := obj.(*coordinationv1.Lease); isLease {
				return errors.New("lease api unavailable")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	a := newClaims(broken, "default/op-a", &now)
	if held, err := a.Permit(context.Background(), cr); err == nil || held {
		t.Fatalf("an unreadable lease must fail closed: held=%v err=%v", held, err)
	}
	if got := a.FilterHeld(context.Background(), []v1alpha1.PgBouncerAurora{*cr}, now.Add(DefaultClaimRenew+time.Second)); len(got.Held) != 0 || len(got.Unknown) != 1 {
		t.Fatalf("the claim filter must report an unreadable claim: %#v", got)
	}
}

// (1)+identity: two Pods of one Deployment resolve to the same identity (a
// rolling update keeps the claim without handoff); a broken owner chain is an
// error, never a shared fallback identity.
func TestResolveOperatorIdentity(t *testing.T) {
	controller := true
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: "op-a", UID: "d1"}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ops", Name: "op-a-abc", UID: "rs1",
		OwnerReferences: []metav1.OwnerReference{{Kind: "Deployment", Name: "op-a", UID: "d1", Controller: &controller}},
	}}
	podA := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ops", Name: "op-a-abc-111",
		OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "op-a-abc", UID: "rs1", Controller: &controller}},
	}}
	podB := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "ops", Name: "op-a-abc-222",
		OwnerReferences: []metav1.OwnerReference{{Kind: "ReplicaSet", Name: "op-a-abc", UID: "rs1", Controller: &controller}},
	}}
	orphan := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: "loner"}}
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithObjects(deployment, rs, podA, podB, orphan).Build()

	idA, electionA, err := ResolveOperatorIdentity(context.Background(), c, "ops", "op-a-abc-111")
	if err != nil {
		t.Fatalf("pod A: %v", err)
	}
	idB, electionB, err := ResolveOperatorIdentity(context.Background(), c, "ops", "op-a-abc-222")
	if err != nil {
		t.Fatalf("pod B: %v", err)
	}
	if idA != "ops/op-a" || idA != idB || electionA != electionB {
		t.Fatalf("one Deployment must be one identity: %q/%q %q/%q", idA, idB, electionA, electionB)
	}

	if _, _, err := ResolveOperatorIdentity(context.Background(), c, "ops", "loner"); err == nil {
		t.Fatal("a pod without an owner chain must be an error, never a fallback identity")
	}
	if _, _, err := ResolveOperatorIdentity(context.Background(), c, "", ""); err == nil {
		t.Fatal("missing POD_NAMESPACE/POD_NAME must be an error")
	}
}

// ClaimLeaseName stays a DNS label for any CR name.
func TestClaimLeaseNameBounded(t *testing.T) {
	if got := ClaimLeaseName("sample"); got != "sample-claim" {
		t.Fatalf("short name = %q", got)
	}
	long := strings.Repeat("x", 80)
	got := ClaimLeaseName(long)
	if len(got) > 63 || !strings.HasSuffix(got, "-claim") {
		t.Fatalf("long name must stay a hashed DNS label: %q (len %d)", got, len(got))
	}
	if again := ClaimLeaseName(long); again != got {
		t.Fatalf("hashing must be deterministic: %q vs %q", got, again)
	}
}

// (5) A CR outside --watch-names gets neither a claim attempt nor any
// scheduled work: the scope filter runs before the claim gate.
func TestClaimSkipsCRsOutsideWatchScope(t *testing.T) {
	now := time.Unix(1752300000, 0)
	inScope := claimCR("uid-a")
	outScope := &v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "other", UID: apitypes.UID("uid-b"),
	}}
	c := fake.NewClientBuilder().WithScheme(claimScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).WithObjects(inScope, outScope).Build()

	claims := newClaims(c, "default/op-a", &now)
	s := &Scheduler{Client: c, Claims: claims, WatchNames: []string{"sample"}, Now: func() time.Time { return now }}
	crs, err := s.list(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	filtered := claims.FilterHeld(context.Background(), crs, now)
	if len(filtered.Unknown) != 0 || len(filtered.Held) != 1 || filtered.Held[0].Name != "sample" {
		t.Fatalf("only the in-scope CR may be claimed: %#v", filtered)
	}
	// No claim Lease may exist for the out-of-scope CR.
	lease := &coordinationv1.Lease{}
	err = c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: ClaimLeaseName("other")}, lease)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("an out-of-scope CR must never be claimed: err=%v", err)
	}
}

func TestReconcileNotFoundForgetsCoordinatorUID(t *testing.T) {
	scheme := acceptanceScheme(t)
	empty := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		Build()
	uid := types.UID("uid-gone")
	started := make(chan struct{})
	release := make(chan struct{})
	coordinator := observe.NewObservationCoordinator(observe.CoordinatorOptions{
		DirectWorkers: 1,
		DirectExecutor: func(context.Context, *v1alpha1.PgBouncerAurora, observe.DirectSubscription) observe.HostCheck {
			close(started)
			<-release
			return observe.HostCheck{Reachable: true, Identity: "db-1"}
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- coordinator.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("coordinator stopped with error: %v", err)
		}
	})
	coordinator.Sync(&v1alpha1.PgBouncerAurora{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: "gone", UID: uid,
	}}, observe.ObservationPlan{Revision: 1, Direct: []observe.DirectSubscription{{
		Key:      observe.DirectSubscriptionKey{Lane: observe.DirectLaneSource, Member: "db-1", Coordinate: "instance"},
		Endpoint: "db-1.example", Port: 5432, Cadence: time.Hour, Revision: 1,
	}}})
	<-started
	r := &Reconciler{
		Client:      empty,
		ApplyClient: empty,
		Observer:    observe.Observer{Coordinator: coordinator, Now: func() time.Time { return time.Unix(1752300000, 0) }},
	}
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "gone"}}
	if _, err := r.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("not-found reconcile: %v", err)
	}
	close(release)
	time.Sleep(20 * time.Millisecond)
	if capture := coordinator.Capture(uid, time.Now()); len(capture.DirectEdges) != 0 || len(capture.DirectLevels.Samples) != 0 {
		t.Fatalf("not-found cleanup accepted a late result: %#v", capture)
	}
}
