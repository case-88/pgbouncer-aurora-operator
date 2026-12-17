package apply

import (
	"context"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// API 서버가 같은 내용의 Update를 무시해도 호출 자체는 검출한다.
func assertNoDeploymentUpdate(t *testing.T, c client.WithWatch, in RenderInput) {
	t.Helper()
	guard := interceptor.NewClient(c, interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if _, ok := o.(*appsv1.Deployment); ok {
				t.Errorf("stable deployment updated: %s", o.GetName())
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	converge(t, Executor{Client: guard, Clock: observation.RealClock{}}, in)
}

func TestLeavingReaderServiceRemovesLabelAndPreservesExternal(t *testing.T) {
	ctx := t.Context()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{
		"analytics": {InReaderService: true}, "reporting": {InReaderService: true},
	}
	reporting := control.PgBouncerGroup{Role: control.RoleReader, Name: "reporting"}
	e := Executor{Client: k8s, Clock: observation.RealClock{}}
	get := func(g control.PgBouncerGroup) *appsv1.Deployment {
		t.Helper()
		var dep appsv1.Deployment
		if err := k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: control.GroupName(cr.Name, g)}, &dep); err != nil {
			t.Fatal(err)
		}
		return &dep
	}
	for i, enrolled := range []bool{true, false, true} {
		cr.Spec.PgBouncer.AdditionalReaders["analytics"] = v1alpha1.AdditionalReaderSpec{InReaderService: enrolled}
		in, rejects := Merge(cr)
		if len(rejects) != 0 {
			t.Fatal(rejects)
		}
		converge(t, e, in, writerG, readerG, analyticsG, reporting)
		dep := get(analyticsG)
		var svc corev1.Service
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(ReaderService(in)), &svc); err != nil {
			t.Fatal(err)
		}
		labels := dep.Spec.Template.Labels
		_, present := labels[LabelReaderService]
		if present != enrolled || subset(svc.Spec.Selector, labels) != enrolled || !subset(svc.Spec.Selector, get(reporting).Spec.Template.Labels) {
			t.Fatalf("wrong membership for inReaderService=%t: selector=%v labels=%v", enrolled, svc.Spec.Selector, labels)
		}
		if i == 0 {
			labels["example.com/owner"] = "team-a"
			if err := k8s.Update(ctx, dep); err != nil {
				t.Fatal(err)
			}
		} else if labels["example.com/owner"] != "team-a" {
			t.Fatal("external Pod label was lost")
		}
		assertNoDeploymentUpdate(t, k8s, in)
	}
}

// 1.34.1에서 기본으로 꺼진 ImageVolume은 별도 API 서버에서만 활성화한다.
func TestImageVolumePullPolicyConvergesAgainstAPIServer(t *testing.T) {
	ctx := t.Context()
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../deploy"}, ErrorIfCRDPathMissing: true}
	env.ControlPlane.GetAPIServer().Configure().Set("feature-gates", "ImageVolume=true")
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	c, err := client.NewWithWatch(cfg, client.Options{Scheme: k8s.Scheme()})
	if err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.ResourceVersion, cr.UID = "", ""
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cr.Namespace}}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, ref string
		set, want corev1.PullPolicy
	}{
		{"tagged", "repo/app:v1", "", corev1.PullIfNotPresent},
		{"latest", "repo/app:latest", "", corev1.PullAlways},
		{"untagged", "repo/app", "", corev1.PullAlways},
		{"digest", "repo/app@sha256:" + strings.Repeat("a", 64), "", corev1.PullIfNotPresent},
		{"explicit", "repo/app:v1", corev1.PullNever, corev1.PullNever},
	}
	for _, tc := range cases {
		cr.Spec.PgBouncer.Volumes = append(cr.Spec.PgBouncer.Volumes, corev1.Volume{Name: tc.name,
			VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: tc.ref, PullPolicy: tc.set}}})
	}
	if err := c.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	converge(t, Executor{Client: c, Clock: observation.RealClock{}}, in, writerG, readerG)
	var dep appsv1.Deployment
	if err := c.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: control.GroupName(cr.Name, writerG)}, &dep); err != nil {
		t.Fatal(err)
	}
	got := map[string]corev1.PullPolicy{}
	for _, v := range dep.Spec.Template.Spec.Volumes {
		if v.Image != nil {
			got[v.Name] = v.Image.PullPolicy
		}
	}
	for _, tc := range cases {
		if got[tc.name] != tc.want {
			t.Errorf("volume %s pullPolicy = %q, want %q", tc.name, got[tc.name], tc.want)
		}
	}
	assertNoDeploymentUpdate(t, c, in)
}
