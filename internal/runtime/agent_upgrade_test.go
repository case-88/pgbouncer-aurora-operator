package runtime

import (
	"context"
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func TestEvaluateAgentUpgradeWindow(t *testing.T) {
	tests := []struct {
		name       string
		policy     v1alpha1.AgentUpgradePolicy
		expression string
		now        time.Time
		configured bool
		open       bool
		wantErr    bool
	}{
		{
			name:   "empty smart window is always open",
			policy: v1alpha1.AgentUpgradeSmart,
			now:    time.Date(2026, time.July, 10, 2, 30, 45, 0, time.UTC),
			open:   true,
		},
		{
			name:       "matching minute is open",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "30 2 * * *",
			now:        time.Date(2026, time.July, 10, 2, 30, 45, 0, time.UTC),
			configured: true,
			open:       true,
		},
		{
			name:       "minute after match is closed",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "30 2 * * *",
			now:        time.Date(2026, time.July, 10, 2, 31, 0, 0, time.UTC),
			configured: true,
		},
		{
			name:       "IANA timezone is honored",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "CRON_TZ=Asia/Seoul 30 11 * * *",
			now:        time.Date(2026, time.July, 10, 2, 30, 10, 0, time.UTC),
			configured: true,
			open:       true,
		},
		{
			name:       "invalid expression is reported",
			policy:     v1alpha1.AgentUpgradeSmart,
			expression: "not a cron",
			now:        time.Date(2026, time.July, 10, 2, 30, 0, 0, time.UTC),
			configured: true,
			wantErr:    true,
		},
		{
			name:       "non-smart policy ignores window",
			policy:     v1alpha1.AgentUpgradeRollout,
			expression: "not a cron",
			now:        time.Date(2026, time.July, 10, 2, 30, 0, 0, time.UTC),
			open:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := evaluateAgentUpgradeWindow(tt.policy, tt.expression, tt.now)
			if got.Configured != tt.configured || got.Open != tt.open || (got.Err != nil) != tt.wantErr {
				t.Fatalf("window = %#v, want configured=%v open=%v err=%v", got, tt.configured, tt.open, tt.wantErr)
			}
			if tt.configured && !tt.wantErr && got.Next.IsZero() {
				t.Fatalf("next window must be populated")
			}
		})
	}
}

func TestPersistAgentUpgradeIntentBeforeWorkloadMutation(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	fakeClient := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithStatusSubresource(&v1alpha1.PgBouncerAurora{}).
		WithObjects(resource).
		Build()
	reconciler := &PgBouncerAuroraReconciler{Client: fakeClient, APIReader: fakeClient}
	intent := v1alpha1.AgentUpgradeStatus{
		Policy:            v1alpha1.AgentUpgradeSmart,
		TargetImage:       "agent:new",
		Phase:             v1alpha1.AgentUpgradePhaseUpgrading,
		CurrentDeployment: "sample-reader-db-a",
	}

	if err := reconciler.persistAgentUpgradeIntent(ctx, resource, intent); err != nil {
		t.Fatal(err)
	}
	updated := &v1alpha1.PgBouncerAurora{}
	if err := fakeClient.Get(ctx, client.ObjectKeyFromObject(resource), updated); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(updated.Status.AgentUpgrade, intent) {
		t.Fatalf("persisted intent = %#v, want %#v", updated.Status.AgentUpgrade, intent)
	}
	if !reflect.DeepEqual(resource.Status.AgentUpgrade, intent) {
		t.Fatalf("working copy intent = %#v, want %#v", resource.Status.AgentUpgrade, intent)
	}
}

func TestAgentUpgradeRequeueAfterUsesNextClosedWindow(t *testing.T) {
	now := time.Date(2026, time.July, 10, 2, 31, 0, 0, time.UTC)
	next := now.Add(23*time.Hour + 59*time.Minute)
	plan := control.AgentUpgradePlan{
		Policy:           v1alpha1.AgentUpgradeSmart,
		WaitingForWindow: true,
	}

	if got := agentUpgradeRequeueAfter(plan, agentUpgradeWindowState{Next: next}, now); got != 23*time.Hour+59*time.Minute {
		t.Fatalf("requeue = %s", got)
	}
	if got := soonerRequeueAfter(48*time.Hour, 23*time.Hour+59*time.Minute); got != 23*time.Hour+59*time.Minute {
		t.Fatalf("sooner requeue = %s", got)
	}
}

func TestPlannedWriterHealthyDoesNotRequirePerInstanceWriterPods(t *testing.T) {
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
		Healthy:             true,
		Replicas:            1,
		ReadyReplicas:       0,
	}}}

	if !plannedWriterHealthy(plan) {
		t.Fatalf("writer health must use backend health; its Deployment readiness is observed separately")
	}
}

func TestAgentUpgradeStatusKeepsRetiredReaderCleanupOutOfUpgradePhase(t *testing.T) {
	plan := control.AgentUpgradePlan{
		Policy:              v1alpha1.AgentUpgradeSmart,
		ObsoleteDeployments: []string{"sample-reader-db-writer"},
		Complete:            true,
	}
	status := agentUpgradeStatus(plan, "agent:new", agentUpgradeWindowState{Open: true})
	if status.Phase != v1alpha1.AgentUpgradePhaseComplete || status.CurrentDeployment != "" {
		t.Fatalf("retention must not block upgrade status = %#v", status)
	}

	plan.CleanupDeployment = "sample-reader-db-writer"
	status = agentUpgradeStatus(plan, "agent:new", agentUpgradeWindowState{Open: true})
	if status.Phase != v1alpha1.AgentUpgradePhaseComplete || status.CurrentDeployment != "" {
		t.Fatalf("cleanup must remain outside upgrade status = %#v", status)
	}
}

func TestAgentUpgradeStatusPrioritizesWindowOverRetiredReader(t *testing.T) {
	plan := control.AgentUpgradePlan{
		Policy:              v1alpha1.AgentUpgradeSmart,
		ObsoleteDeployments: []string{"sample-reader-db-writer"},
		WaitingForWindow:    true,
		BlockedReason:       "maintenance window is closed",
		PendingDeployments:  []string{"sample-writer"},
	}
	status := agentUpgradeStatus(plan, "agent:new", agentUpgradeWindowState{Configured: true, Next: time.Now().Add(time.Minute)})
	if status.Phase != v1alpha1.AgentUpgradePhaseWaitingForWindow {
		t.Fatalf("window phase = %q, want %q: %#v", status.Phase, v1alpha1.AgentUpgradePhaseWaitingForWindow, status)
	}
}

func TestApplyObsoleteReaderAgentUpgradesUpdatesOnlyAgentConfiguration(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-old"}, Replicas: 1}
	name := render.InstanceResourceName(resource.Name, instance.Name)
	deployment := render.ReaderAgentDeployment(
		render.InstanceRenderInput{Owner: resource, Instance: instance, Traffic: render.TrafficNoneValue},
		"agent:old",
		"",
	)
	client := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(deployment).Build()
	reconciler := &PgBouncerAuroraReconciler{
		Client: client,
		Scheme: testScheme(t),
		Writer: &apply.WriterApplier{Client: client, AgentImage: "agent:new"},
	}
	configHash := render.AgentConfigurationHash(resource, "agent:new", name)
	upgrade := control.AgentUpgradePlan{
		ObsoleteDeployments: []string{name},
		Images:              map[string]string{name: "agent:new"},
		ConfigHashes:        map[string]string{name: configHash},
		ApplyConfig:         map[string]bool{name: true},
	}

	if err := reconciler.applyObsoleteReaderAgentUpgrades(ctx, resource, upgrade); err != nil {
		t.Fatalf("apply obsolete reader agent upgrade: %v", err)
	}
	updated := assertExists[*appsv1.Deployment](t, ctx, client, name)
	if got := render.AgentContainerImage(updated); got != "agent:new" {
		t.Fatalf("agent image = %q, want agent:new", got)
	}
	if got := updated.Spec.Template.Annotations[render.AnnotationAgentConfigHash]; got != configHash {
		t.Fatalf("agent config hash = %q, want %q", got, configHash)
	}
	if got := updated.Spec.Template.Labels[render.LabelTraffic]; got != render.TrafficNoneValue {
		t.Fatalf("retired reader traffic = %q, want none", got)
	}
}

func TestApplyAgentUpgradeOnlyPreservesActiveDeploymentRouting(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	instance := domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
		Replicas:            2,
	}
	name := render.InstanceResourceName(resource.Name, instance.Name)
	deployment := render.ReaderAgentDeployment(
		render.InstanceRenderInput{Owner: resource, Instance: instance, Traffic: render.TrafficTrueValue},
		"agent:old",
		"old-hash",
	)
	cl := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(deployment).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: cl, Writer: &apply.WriterApplier{Client: cl}}
	configHash := render.AgentConfigurationHash(resource, "agent:new", name)
	upgrade := control.AgentUpgradePlan{
		Images:       map[string]string{name: "agent:new"},
		ConfigHashes: map[string]string{name: configHash},
		ApplyConfig:  map[string]bool{name: true},
	}

	if err := reconciler.applyAgentUpgradeOnly(ctx, resource, upgrade); err != nil {
		t.Fatalf("apply agent-only remediation: %v", err)
	}
	updated := assertExists[*appsv1.Deployment](t, ctx, cl, name)
	if got := render.AgentContainerImage(updated); got != "agent:new" {
		t.Fatalf("agent image = %q, want agent:new", got)
	}
	if updated.Spec.Replicas == nil || *updated.Spec.Replicas != 2 {
		t.Fatalf("replicas changed during agent-only remediation: %#v", updated.Spec.Replicas)
	}
	if got := updated.Spec.Template.Labels[render.LabelTraffic]; got != render.TrafficTrueValue {
		t.Fatalf("traffic label = %q, want %q", got, render.TrafficTrueValue)
	}
}

func TestAgentConfigurationHashRequiresDeploymentAndTemplateRecord(t *testing.T) {
	resource := sampleResource()
	instance := domain.InstancePlan{InstanceObservation: domain.InstanceObservation{Name: "db-old"}, Replicas: 1}
	name := render.InstanceResourceName(resource.Name, instance.Name)
	hash := render.AgentConfigurationHash(resource, "agent:new", name)
	deployment := render.ReaderAgentDeployment(render.InstanceRenderInput{Owner: resource, Instance: instance}, "agent:new", hash)

	if got := agentConfigurationHash(deployment); got != hash {
		t.Fatalf("recorded hash = %q, want %q", got, hash)
	}
	delete(deployment.Annotations, render.AnnotationAgentConfigHash)
	if got := agentConfigurationHash(deployment); got != "" {
		t.Fatalf("template-only hash must be treated as drift, got %q", got)
	}
}

func TestShouldApplyPlanRunsSelectedAgentUpgrade(t *testing.T) {
	resource := sampleResource()
	now := metav1.Now()
	resource.Generation = 1
	resource.Status.ObservedGeneration = 1
	resource.Status.LastAppliedTime = &now
	reconciler := &PgBouncerAuroraReconciler{Client: fake.NewClientBuilder().WithScheme(testScheme(t)).Build()}

	apply, reason, detail, err := reconciler.shouldApplyPlan(
		context.Background(),
		resource,
		control.Output{},
		control.AgentUpgradePlan{SelectedDeployment: "sample-reader-db-old"},
		nil,
		false,
		false,
		now,
	)
	if err != nil {
		t.Fatalf("should apply selected agent upgrade: %v", err)
	}
	if !apply || reason != applyReasonAgentUpgrade || detail != "sample-reader-db-old" {
		t.Fatalf("selected upgrade apply = %v reason=%q detail=%q", apply, reason, detail)
	}
}

func TestPlanAgentUpgradePreservesRetirementWithoutWriterPath(t *testing.T) {
	now := metav1.Now()
	resource := sampleResource()
	resource.Status.RetiredReaderResources = []v1alpha1.RetiredReaderStatus{{
		InstanceName: "db-writer",
		RetiredAt:    &now,
	}}

	projection, err := (&PgBouncerAuroraReconciler{}).planAgentUpgrade(
		context.Background(), resource, control.Output{}, nil, control.AgentCompatibilityDecision{}, false, now,
	)
	if err != nil {
		t.Fatalf("plan agent upgrade: %v", err)
	}
	if len(projection.RetiredReaders.Statuses) != 1 || projection.RetiredReaders.Statuses[0].InstanceName != "db-writer" {
		t.Fatalf("retirement status was cleared without writer path: %#v", projection.RetiredReaders)
	}
}

type podListCountingClient struct {
	client.Client
	podLists int
}

func (c *podListCountingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		c.podLists++
	}
	return c.Client.List(ctx, list, opts...)
}

func TestPlanAgentUpgradeSkipsPerDeploymentPodListsWhenIdle(t *testing.T) {
	ctx := context.Background()
	resource := sampleResource()
	resource.Spec.Agent.Image = "agent:new"
	resource.Spec.Agent.UpgradePolicy = v1alpha1.AgentUpgradeSmart
	reader := domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
		Healthy:             true,
		Replicas:            1,
		ReadyReplicas:       1,
	}
	writer := domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
		Healthy:             true,
		Replicas:            1,
		ReadyReplicas:       1,
	}
	readerName := render.InstanceResourceName(resource.Name, reader.Name)
	readerDeployment := render.ReaderAgentDeployment(
		render.InstanceRenderInput{Owner: resource, Instance: reader},
		"agent:old",
		render.AgentConfigurationHash(resource, "agent:old", readerName),
	)
	writerDeployment := render.WriterDeployment(
		resource,
		"agent:old",
		render.AgentConfigurationHash(resource, "agent:old", render.WriterName(resource)),
	)
	base := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(readerDeployment, writerDeployment).Build()
	counting := &podListCountingClient{Client: base}
	reconciler := &PgBouncerAuroraReconciler{
		Client: counting,
		Writer: &apply.WriterApplier{Client: counting, AgentImage: "agent:new"},
	}
	compatibility := control.AgentCompatibilityDecision{Phase: v1alpha1.AgentCompatibilityPhaseMismatch, Freeze: true}
	plan := control.Output{Instances: []domain.InstancePlan{reader, writer}}
	fwCtx := &writerContext{}

	if _, err := reconciler.planAgentUpgrade(ctx, resource, plan, fwCtx, compatibility, false, metav1.Now()); err != nil {
		t.Fatalf("idle agent projection: %v", err)
	}
	if counting.podLists != 0 {
		t.Fatalf("idle projection listed Pods %d times, want 0", counting.podLists)
	}
	projection, err := reconciler.planAgentUpgrade(ctx, resource, plan, fwCtx, compatibility, true, metav1.Now())
	if err != nil {
		t.Fatalf("triggered agent projection: %v", err)
	}
	if counting.podLists != 2 {
		t.Fatalf("triggered projection listed Pods %d times, want reader+writer=2", counting.podLists)
	}
	if projection.Plan.SelectedDeployment != readerName {
		t.Fatalf("compatibility remediation selected %q, want reader first %q", projection.Plan.SelectedDeployment, readerName)
	}
}

func TestAgentUpgradeLogStateChanged(t *testing.T) {
	now := metav1.Now()
	base := v1alpha1.AgentUpgradeStatus{
		Policy:             v1alpha1.AgentUpgradeSmart,
		TargetImage:        "agent:new",
		Phase:              v1alpha1.AgentUpgradePhaseWaitingForConvergence,
		CurrentDeployment:  "sample-reader-db-a",
		PendingDeployments: []string{"sample-writer"},
		NextWindowTime:     &now,
		Message:            "previous deployment has not acknowledged the desired generation",
	}
	if agentUpgradeLogStateChanged(base, base) {
		t.Fatal("identical status must not log again")
	}

	nextWindow := metav1.NewTime(now.Add(time.Hour))
	withNextWindow := base
	withNextWindow.NextWindowTime = &nextWindow
	if agentUpgradeLogStateChanged(base, withNextWindow) {
		t.Fatal("next window refresh alone must not log again")
	}

	next := base
	next.Phase = v1alpha1.AgentUpgradePhaseUpgrading
	if !agentUpgradeLogStateChanged(base, next) {
		t.Fatal("phase transition must log")
	}

	next = base
	next.ObsoleteDeployments = []string{"sample-reader-db-writer"}
	if !agentUpgradeLogStateChanged(base, next) {
		t.Fatal("obsolete lifecycle transition must log")
	}
}
