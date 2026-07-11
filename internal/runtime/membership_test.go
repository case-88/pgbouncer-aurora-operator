package runtime

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
)

func TestWriterMembershipForComparisonUsesLogicalWriter(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
		}},
		// Writer mode strips this membership before apply.
		Membership: domain.ServiceMembership{},
	}
	got, known := writerMembershipForComparison(plan, true)
	if !known || len(got) != 1 || got[0] != "db-writer" {
		t.Fatalf("writer-mode comparison membership = %#v, want [db-writer]", got)
	}

	plan.Membership.Writer = []string{"slot-writer"}
	got, known = writerMembershipForComparison(plan, false)
	if !known || len(got) != 1 || got[0] != "slot-writer" {
		t.Fatalf("slot-mode comparison membership = %#v, want [slot-writer]", got)
	}

	plan.Instances = append(plan.Instances, domain.InstancePlan{
		InstanceObservation: domain.InstanceObservation{Name: "db-other", Role: v1alpha1.RoleWriter},
	})
	if _, known = writerMembershipForComparison(plan, true); known {
		t.Fatal("ambiguous writer-mode plan must not produce a comparison membership")
	}
}

func TestTopologyEventReportWriterModeDetectsWriterChange(t *testing.T) {
	resource := &v1alpha1.PgBouncerAurora{}
	resource.Status.LastAppliedMembership.Writer = []string{"db-old"}
	plan := control.Output{Instances: []domain.InstancePlan{{
		InstanceObservation: domain.InstanceObservation{Name: "db-new", Role: v1alpha1.RoleWriter},
	}}}
	report := control.DecideTopologyTransition(resource, plan)
	if report.Event != "failover" || report.OldWriter != "db-old" || report.NewWriter != "db-new" {
		t.Fatalf("writer-mode topology report = %#v", report)
	}
}

// A reader pod is born closed (traffic=false). Once the monitor confirms it
// healthy and Ready, the live Pod patch opens it (traffic=true) directly — the
// open is a live-patch, never a deployment rollout — so it cannot get stranded
// closed after a transient not-ready.
func TestPatchPodMembershipOpensHealthyReaderLive(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-reader")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	pod.Labels[render.LabelTraffic] = render.TrafficFalseValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true,
			PodsReady:           true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Reader: []string{"db-reader"}},
	}
	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelTraffic] != render.TrafficTrueValue {
		t.Fatalf("a healthy, Ready reader must be opened by the live patch: %#v", updated.Labels)
	}
}

// The reverse gate: a reader whose pods are not Ready is held closed by the live
// patch (monitor has not confirmed it), so it does not receive Service traffic.
func TestPatchPodMembershipKeepsNotReadyReaderClosed(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-reader")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	pod.Labels[render.LabelTraffic] = render.TrafficFalseValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true,
			PodsReady:           false,
			ReadyReplicas:       0,
		}},
		Membership: domain.ServiceMembership{Reader: []string{"db-reader"}},
	}
	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("a not-Ready reader must stay closed: %#v", updated.Labels)
	}
}

// An open reader whose monitor health drops is closed again by the live patch
// (traffic=true -> false), without any deployment rollout.
func TestPatchPodMembershipClosesUnhealthyReaderLive(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	pod := readyManagedPod(resource, "reader", "db-reader")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleReader)
	pod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             false,
			PodsReady:           true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{Reader: []string{"db-reader"}},
	}
	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelTraffic] != render.TrafficFalseValue {
		t.Fatalf("an unhealthy reader must be closed by the live patch: %#v", updated.Labels)
	}
}

// A per-instance Deployment demoted to traffic=none (the former reader
// deployment of an instance that is now the writer) must have its live pods
// driven to traffic=none, even though trafficIntentSet would open a writer-role
// instance. Otherwise the leftover pods keep traffic=true and re-enter the
// Reader Service via member-any during reader fallback (both selectors require
// traffic=true, so none excludes them).
func TestPatchPodMembershipDemotesWriterLeftoverToNone(t *testing.T) {
	ctx := context.Background()
	scheme := testScheme(t)
	resource := sampleResource()
	replicas := int32(1)
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      render.InstanceResourceName(resource.Name, "db-0"),
			Namespace: resource.Namespace,
			Labels: map[string]string{
				render.LabelManagedBy: render.ManagedByValue,
				render.LabelCluster:   render.ClusterLabelValue(resource.Name),
				render.LabelInstance:  "db-0",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				render.LabelInstance: "db-0",
				render.LabelTraffic:  render.TrafficNoneValue,
			}}},
		},
	}
	pod := readyManagedPod(resource, "leftover", "db-0")
	pod.Labels[render.LabelReader] = "true"
	pod.Labels[render.LabelAny] = "true"
	pod.Labels[render.LabelRole] = string(v1alpha1.RoleWriter)
	pod.Labels[render.LabelTraffic] = render.TrafficTrueValue
	client := fake.NewClientBuilder().WithScheme(scheme).WithObjects(resource, deployment, pod).Build()
	reconciler := &PgBouncerAuroraReconciler{Client: client, Scheme: scheme}
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-0", Role: v1alpha1.RoleWriter},
			Healthy:             true,
			PodsReady:           true,
			ReadyReplicas:       1,
		}},
		Membership: domain.ServiceMembership{},
	}
	if err := reconciler.patchPodMembership(ctx, resource, plan, resource.Status.MissingInstances); err != nil {
		t.Fatal(err)
	}
	updated := &corev1.Pod{}
	if err := client.Get(ctx, types.NamespacedName{Name: pod.Name, Namespace: pod.Namespace}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Labels[render.LabelTraffic] != render.TrafficNoneValue {
		t.Fatalf("demoted writer-leftover pod must be traffic=none: %#v", updated.Labels)
	}
	if updated.Labels[render.LabelReader] != "" {
		t.Fatalf("demoted writer-leftover pod must not keep member-reader: %#v", updated.Labels)
	}
}

// The Deployment pod template is structural, not health-gated: a reader is born
// closed (false), a writer born open (true), a detached instance none. Health
// never appears here, so a health flap never rewrites the template (no churn).
func TestTemplateTrafficSetIsStructural(t *testing.T) {
	plan := control.Output{
		Instances: []domain.InstancePlan{{
			InstanceObservation: domain.InstanceObservation{Name: "db-writer", Role: v1alpha1.RoleWriter},
			Healthy:             false, // unhealthy writer still born open structurally
			PodsReady:           false,
		}, {
			InstanceObservation: domain.InstanceObservation{Name: "db-reader", Role: v1alpha1.RoleReader},
			Healthy:             true, // healthy reader still born closed structurally
			PodsReady:           true,
		}},
	}
	got := templateTrafficSet(plan)
	if got["db-writer"] != render.TrafficTrueValue {
		t.Fatalf("writer template must be born open: got %q", got["db-writer"])
	}
	if got["db-reader"] != render.TrafficFalseValue {
		t.Fatalf("reader template must be born closed regardless of health: got %q", got["db-reader"])
	}
}
