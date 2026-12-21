package main

import (
	"context"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

func ref(kind, name, uid string) metav1.OwnerReference {
	return metav1.OwnerReference{Kind: kind, Name: name, UID: k8stypes.UID(uid), Controller: ptr.To(true)}
}

func world(selfRS string, ready, noStatus bool, containers ...corev1.Container) (*managerFacts, *clocktest.FakeClock) {
	sel := map[string]string{"app": "op"}
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: "op", UID: "dep"},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: sel}}}
	rs := func(name, rev string) *appsv1.ReplicaSet {
		return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: name, UID: k8stypes.UID(name), Labels: sel,
			Annotations: map[string]string{"deployment.kubernetes.io/revision": rev}, OwnerReferences: []metav1.OwnerReference{ref("Deployment", "op", "dep")}}}
	}
	cond := corev1.ConditionFalse
	if ready {
		cond = corev1.ConditionTrue
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: "op-1", OwnerReferences: []metav1.OwnerReference{ref("ReplicaSet", selfRS, selfRS)}},
		Spec:   corev1.PodSpec{Containers: containers},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: cond}}}}
	for _, c := range containers {
		if noStatus {
			break
		}
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{Name: c.Name, Image: c.Image + "@running"})
	}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = appsv1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(dep, rs("rs-old", "9"), rs("rs-new", "10"), foreignRS(sel), pod).Build()
	clock := clocktest.New(time.Unix(1000, 0))
	return &managerFacts{reader: c, clock: clock, namespace: "ops", name: "op-1"}, clock
}

func TestManagerFacts(t *testing.T) {
	sidecar := corev1.Container{Name: "istio-proxy", Image: "proxy"}
	mgr := corev1.Container{Name: "manager", Image: "op:v2"}
	cases := []struct {
		name      string
		rs        string
		ready     bool
		cs        []corev1.Container
		wantImage string
		wantRLL   bool
	}{
		{"latest ready, sidecar first", "rs-new", true, []corev1.Container{sidecar, mgr}, "op:v2@running", true},
		{"old revision", "rs-old", true, []corev1.Container{mgr}, "op:v2@running", false},
		{"not ready", "rs-new", false, []corev1.Container{mgr}, "op:v2@running", false},
		{"no manager container", "rs-new", true, []corev1.Container{sidecar}, "", false},
	}
	for _, tc := range cases {
		f, _ := world(tc.rs, tc.ready, false, tc.cs...)
		got := f.get(context.Background())
		if got.Image != tc.wantImage || got.ReadyLatestLeader != tc.wantRLL {
			t.Errorf("%s: got %+v", tc.name, got)
		}
	}
}

func TestManagerFactsCached(t *testing.T) {
	f, clock := world("rs-new", true, false, corev1.Container{Name: "manager", Image: "op:v2"})
	first := f.get(context.Background())
	f.reader = nil // 캐시 수명 안에서는 다시 읽지 않는다. 읽으면 nil reader 로 panic 한다
	if got := f.get(context.Background()); got != first {
		t.Fatalf("cached = %+v", got)
	}
	clock.Advance(factsTTL)
	defer func() {
		if recover() == nil {
			t.Fatal("expired cache must read again")
		}
	}()
	f.get(context.Background())
}

// foreignRS 는 selector 가 겹치지만 다른 Deployment 가 owner 인 더 큰 revision 이다. owner UID 로 걸러야 한다.
func foreignRS(sel map[string]string) *appsv1.ReplicaSet {
	return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Namespace: "ops", Name: "rs-foreign", UID: "rs-foreign", Labels: sel,
		Annotations:     map[string]string{"deployment.kubernetes.io/revision": "11"},
		OwnerReferences: []metav1.OwnerReference{ref("Deployment", "other", "other-dep")}}}
}

func TestManagerFactsSpecImageFallback(t *testing.T) {
	f, _ := world("rs-new", true, true, corev1.Container{Name: "manager", Image: "op:v3"})
	if got := f.get(context.Background()); got.Image != "op:v3" || !got.ReadyLatestLeader {
		t.Fatalf("got %+v", got)
	}
}

// hangingReader 는 ctx 가 끝날 때까지 돌아오지 않는 API server 다.
type hangingReader struct{ client.Reader }

func (hangingReader) Get(ctx context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	<-ctx.Done()
	return ctx.Err()
}

// 응답하지 않는 API server 가 ManagerFacts 를 부르는 tick 을 붙잡지 않는다. 한도 뒤 빈 근거를 돌려준다.
func TestManagerFactsReadBounded(t *testing.T) {
	f := &managerFacts{reader: hangingReader{}, clock: clocktest.New(time.Unix(1000, 0)), namespace: "ops", name: "op-1",
		timeout: 50 * time.Millisecond}
	got := make(chan control.ManagerFacts, 1)
	go func() { got <- f.get(context.Background()) }()
	select {
	case v := <-got:
		if v != (control.ManagerFacts{}) {
			t.Fatalf("got %+v, want empty facts", v)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ManagerFacts read has no time limit")
	}
}

// revisionFailingReader 는 Pod 는 읽히지만 revision 근거 하나를 읽지 못하는 API server 다.
// fail 이 "ReplicaSet"·"Deployment" 면 그 종류의 Get 이, "List" 면 List 가 실패한다.
type revisionFailingReader struct {
	client.Reader
	fail string
}

func (r revisionFailingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	switch obj.(type) {
	case *appsv1.ReplicaSet:
		if r.fail == "ReplicaSet" {
			return errors.New("replicaset read failed")
		}
	case *appsv1.Deployment:
		if r.fail == "Deployment" {
			return errors.New("deployment read failed")
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r revisionFailingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if r.fail == "List" {
		return errors.New("replicaset list failed")
	}
	return r.Reader.List(ctx, list, opts...)
}

// revision 근거를 읽지 못한 것은 "최신 revision 이 아님" 이 아니다. read 의 계약대로 빈 근거를 돌려준다.
func TestManagerFactsRevisionReadFailureIsEmpty(t *testing.T) {
	for _, fail := range []string{"ReplicaSet", "Deployment", "List"} {
		f, _ := world("rs-new", true, false, corev1.Container{Name: "manager", Image: "op:v2"})
		f.reader = revisionFailingReader{Reader: f.reader, fail: fail}
		if got := f.get(context.Background()); got != (control.ManagerFacts{}) {
			t.Errorf("%s read failure: got %+v, want empty facts", fail, got)
		}
	}
}
