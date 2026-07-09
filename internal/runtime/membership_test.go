package runtime

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/domain"
	"github.com/case-88/pgbouncer-aurora-operator/internal/render"
	"github.com/case-88/pgbouncer-aurora-operator/internal/topology"
)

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
	plan := topology.Output{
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
	plan := topology.Output{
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
	plan := topology.Output{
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

// The Deployment pod template is structural, not health-gated: a reader is born
// closed (false), a writer born open (true), a detached instance none. Health
// never appears here, so a health flap never rewrites the template (no churn).
func TestTemplateTrafficSetIsStructural(t *testing.T) {
	plan := topology.Output{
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
