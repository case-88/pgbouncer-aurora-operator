package apply

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

// k8s 는 TestMain 이 띄운 envtest API server 의 client 다. 조건부 쓰기는 진짜 API server 만 검사한다.
var k8s client.WithWatch

func TestMain(m *testing.M) {
	env := &envtest.Environment{CRDDirectoryPaths: []string{"../../deploy"}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, policyv1.AddToScheme, v1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			fmt.Fprintln(os.Stderr, "scheme:", err)
			os.Exit(1)
		}
	}
	k8s, err = client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	code := m.Run()
	if err := env.Stop(); err != nil {
		fmt.Fprintln(os.Stderr, "envtest stop:", err)
	}
	os.Exit(code)
}

var nsSeq int

// createCR 는 테스트마다 새 namespace 에 예시 CR 을 만들고 API server 가 돌려준 사본을 준다.
func createCR(t *testing.T) *v1alpha1.PgBouncerAurora {
	t.Helper()
	ctx := context.Background()
	nsSeq++
	ns := fmt.Sprintf("apply-%d", nsSeq)
	if err := k8s.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	cr := exampleCR(t)
	cr.Namespace = ns
	cr.ResourceVersion, cr.UID = "", ""
	if err := k8s.Create(ctx, cr); err != nil {
		t.Fatal(err)
	}
	return cr
}

func writerPublication() control.Publication {
	return control.Publication{ContractVersion: contract.Version, Generation: 1,
		Hosts: []string{"orders-1.c9x1.rds"}, Port: 5432, Mode: control.ModeReload}
}

func TestPublish(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, rejects := Merge(cr)
	if len(rejects) > 0 {
		t.Fatalf("rejects: %v", rejects)
	}
	e := Executor{Client: k8s, Clock: clocktest.New(time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC))}
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	d := control.Decision{Publish: map[control.PgBouncerGroup]control.Publication{writer: writerPublication()}}

	cms, err := e.Precheck(ctx, cr)
	if err != nil || cms[writer] != nil {
		t.Fatalf("first precheck: %v %v", cms, err)
	}
	if err := e.Effects(ctx, in, d, cms, nil); err != nil {
		t.Fatal(err)
	}
	var cm corev1.ConfigMap
	name := contract.ConfigMapName(cr.Name, writer.String())
	if err := k8s.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: name}, &cm); err != nil {
		t.Fatal(err)
	}
	if _, ok := cm.Data[contract.CurrentKey]; !ok || cm.Annotations[PublishedAtAnnotation(contract.CurrentKey)] != "2026-10-20T12:00:00Z" ||
		len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != cr.UID {
		t.Fatalf("configmap = %+v", cm)
	}
	rv := cm.ResourceVersion

	// 두 번째 tick: Precheck 를 다시 읽고 같은 내용이면 쓰지 않는다
	cms, err = e.Precheck(ctx, cr)
	if err != nil || cms[writer] == nil {
		t.Fatalf("second precheck: %v %v", cms, err)
	}
	if err := e.Effects(ctx, in, d, cms, nil); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(&cm), &cm); err != nil || cm.ResourceVersion != rv {
		t.Fatalf("same content rewrote the configmap: rv %s -> %s (%v)", rv, cm.ResourceVersion, err)
	}

	if got := cm.Annotations[SHAAnnotation(contract.CurrentKey)]; got != SHA([]byte(cm.Data[contract.CurrentKey])) {
		t.Fatalf("sha annotation = %q", got)
	}

	// 남의 ConfigMap(같은 이름, 다른 UID 의 owner)은 덮지 않는다
	other := createCR(t)
	stranger := OwnerRef(other)
	stranger.UID = "someone-else"
	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: other.Namespace,
		Labels: GroupLabels(other.Name, writer), OwnerReferences: []metav1.OwnerReference{stranger}},
		Data: map[string]string{"keep": "me"}}
	if err := k8s.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	in2, _ := Merge(other)
	cms, _ = e.Precheck(ctx, other)
	err = e.Effects(ctx, in2, d, cms, nil)
	if err == nil || !strings.Contains(err.Error(), "not owned") {
		t.Fatalf("wrote into a configmap this CR does not own: %v", err)
	}
	var after corev1.ConfigMap
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(foreign), &after); err != nil {
		t.Fatal(err)
	}
	if after.ResourceVersion != foreign.ResourceVersion || len(after.Data) != 1 || after.Data["keep"] != "me" {
		t.Fatalf("foreign configmap changed: rv %s -> %s data=%v", foreign.ResourceVersion, after.ResourceVersion, after.Data)
	}
}

func TestCommitStatusStale(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	a, b := cr.DeepCopy(), cr.DeepCopy()
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	if err := e.CommitStatus(ctx, a, v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	err := e.CommitStatus(ctx, b, v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: 2})
	t.Logf("stale commit: %v", err)
	if !errors.Is(err, ErrStale) {
		t.Fatalf("stale copy committed: %v", err)
	}

	// 지워진 CR 에는 404 → ErrStale
	if err := k8s.Delete(ctx, cr); err != nil {
		t.Fatal(err)
	}
	if err := e.CommitStatus(ctx, cr, v1alpha1.PgBouncerAuroraStatus{}); !errors.Is(err, ErrStale) {
		t.Fatalf("commit on a deleted CR: %v", err)
	}

	// 같은 이름으로 다시 만든 CR(UID 다름)에는 옛 사본이 resourceVersion 을 맞춰도 쓰지 못한다(UID precondition → 409)
	again := cr.DeepCopy()
	again.ResourceVersion, again.UID = "", ""
	if err := k8s.Create(ctx, again); err != nil {
		t.Fatal(err)
	}
	old := cr.DeepCopy()
	old.ResourceVersion = again.ResourceVersion
	if err := e.CommitStatus(ctx, old, v1alpha1.PgBouncerAuroraStatus{ObservedGeneration: 9}); !errors.Is(err, ErrStale) {
		t.Fatalf("commit with the old UID on a recreated CR: %v", err)
	}
}

func TestPrecheck(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	reader := control.PgBouncerGroup{Role: control.RoleReader}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: contract.ConfigMapName(cr.Name, reader.String()),
		Namespace: cr.Namespace, Labels: GroupLabels(cr.Name, reader)}}
	if err := k8s.Create(ctx, cm); err != nil {
		t.Fatal(err)
	}
	bogus := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "bogus", Namespace: cr.Namespace,
		Labels: map[string]string{LabelName: AppName, LabelCR: cr.Name, LabelGroup: "Not_A_Group"}}}
	if err := k8s.Create(ctx, bogus); err != nil {
		t.Fatal(err)
	}
	cms, err := e.Precheck(ctx, cr)
	if err != nil {
		t.Fatal(err)
	}
	if len(cms) != 1 || cms[reader] == nil || cms[control.PgBouncerGroup{Role: control.RoleWriter}] != nil {
		t.Fatalf("precheck = %v", cms)
	}
}

// workload 를 맞추지 못하는 tick 에도 Pod 모양을 바꾸지 않는 게시는 나간다. 계속되는 workload 오류 하나가 failover
// 게시를 영원히 막지 않게 한다(D-113). listen_port 를 바꾸는 게시는 workload 가 맞춰질 때까지 미룬다.
func TestPublishSurvivesWorkloadFailure(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: observation.RealClock{}}
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	first := writerPublication()
	if err := e.Effects(ctx, in, control.Decision{Publish: map[control.PgBouncerGroup]control.Publication{writer: first}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// 남의 Deployment 가 writer 그룹 이름을 차지해 workload 수렴이 계속 실패한다.
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: control.GroupName(cr.Name, writer), Namespace: cr.Namespace},
		Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"x": "y"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"x": "y"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "busybox"}}}}}}
	if err := k8s.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	read := func() contract.Desired {
		var cm corev1.ConfigMap
		if err := k8s.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: contract.ConfigMapName(cr.Name, writer.String())}, &cm); err != nil {
			t.Fatal(err)
		}
		d, err := contract.Decode([]byte(cm.Data[contract.CurrentKey]))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}

	failover := first
	failover.Generation, failover.Hosts = 2, []string{"orders-2.c9x1.rds"}
	cms, _ := e.Precheck(ctx, cr)
	err := e.Effects(ctx, in, control.Decision{Workload: true, AgentImage: images("agent:v1"),
		Publish: map[control.PgBouncerGroup]control.Publication{writer: failover}}, cms, nil)
	if err == nil {
		t.Fatal("the foreign deployment must surface as an error")
	}
	if got := read(); got.DesiredGeneration != 2 || got.BackendHosts[0] != "orders-2.c9x1.rds" {
		t.Fatalf("the failover publication must go out despite the workload error: %+v", got)
	}

	// listen_port 를 바꾸는 게시는 Pod 와 어긋나므로 workload 실패 중에는 내지 않는다.
	if cr.Spec.PgBouncer.Config.PgBouncer == nil {
		cr.Spec.PgBouncer.Config.PgBouncer = map[string]string{}
	}
	cr.Spec.PgBouncer.Config.PgBouncer["listen_port"] = "6440"
	in2, rej := Merge(cr)
	if len(rej) > 0 {
		t.Fatalf("rejects: %v", rej)
	}
	moved := failover
	moved.Generation = 3
	cms, _ = e.Precheck(ctx, cr)
	_ = e.Effects(ctx, in2, control.Decision{Workload: true, AgentImage: images("agent:v1"),
		Publish: map[control.PgBouncerGroup]control.Publication{writer: moved}}, cms, nil)
	if got := read(); got.DesiredGeneration != 2 {
		t.Fatalf("a port change must wait for the workload: generation %d", got.DesiredGeneration)
	}
}

// Q5: reader 그룹 하나의 Service 쓰기가 실패한 tick 은 고정 순서에서 그 뒤의 workload 단계(남은 그룹·대표 Service·
// 그룹 정리)를 하지 않고, 게이트 patch 와 Pod 모양이 같은 게시는 낸다(D-113). 앞 단계는 되돌리지 않는다.
// 실패가 풀린 두 번째 tick 은 같은 입력으로 나머지를 모두 수렴한다.
func TestEffectsPartialFailureConvergesNextTick(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	e := Executor{Client: k8s, Clock: observation.RealClock{}}
	writer := control.PgBouncerGroup{Role: control.RoleWriter}
	reader := control.PgBouncerGroup{Role: control.RoleReader}
	oldG := control.PgBouncerGroup{Role: control.RoleReader, Name: "old"}

	// 준비: "old" 그룹까지 수렴시키고 writer 를 한 번 게시한다.
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"old": {}}
	in0, rj := Merge(cr)
	if len(rj) > 0 {
		t.Fatal(rj)
	}
	if err := e.Effects(ctx, in0, control.Decision{Workload: true, AgentImage: images("agent:v1", writer, reader, oldG),
		Publish: map[control.PgBouncerGroup]control.Publication{writer: writerPublication()}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	pod := replicaSetPod(t, cr, reader, "orders-reader-abc-q5")

	// 다음 spec: "old" 를 빼고 "analytics" 를 더하고, writer replicas 와 대표 Service annotation 을 바꾼다.
	next := cr.DeepCopy()
	next.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {}}
	next.Spec.PgBouncer.Writer.Replicas = ptr.To[int32](3)
	next.Spec.Services.Reader.Annotations = map[string]string{"q5": "second-tick"}
	in, rj := Merge(next)
	if len(rj) > 0 {
		t.Fatal(rj)
	}
	failover := writerPublication()
	failover.Generation, failover.Hosts = 2, []string{"orders-2.c9x1.rds"}
	d := control.Decision{Workload: true, AgentImage: images("agent:v1", writer, reader, analyticsG),
		Traffic: map[control.PgBouncerGroup]bool{reader: false},
		Publish: map[control.PgBouncerGroup]control.Publication{writer: failover}}

	analyticsName := control.GroupName(cr.Name, analyticsG)
	failing := Executor{Clock: e.Clock, Client: interceptor.NewClient(k8s, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if _, ok := o.(*corev1.Service); ok && o.GetName() == analyticsName {
				return errors.New("injected: exceeded quota")
			}
			return c.Create(ctx, o, opts...)
		},
	})}
	key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: cr.Namespace, Name: name} }
	exists := func(o client.Object, name string) bool { return k8s.Get(ctx, key(name), o) == nil }
	state := func() (writerReplicas int32, readerSvcAnn string, traffic string, generation int64) {
		var dep appsv1.Deployment
		if err := k8s.Get(ctx, key(control.GroupName(cr.Name, writer)), &dep); err != nil {
			t.Fatal(err)
		}
		var svc corev1.Service
		if err := k8s.Get(ctx, key(control.GroupName(cr.Name, reader)), &svc); err != nil {
			t.Fatal(err)
		}
		var p corev1.Pod
		if err := k8s.Get(ctx, client.ObjectKeyFromObject(pod), &p); err != nil {
			t.Fatal(err)
		}
		var cm corev1.ConfigMap
		if err := k8s.Get(ctx, key(contract.ConfigMapName(cr.Name, writer.String())), &cm); err != nil {
			t.Fatal(err)
		}
		got, err := contract.Decode([]byte(cm.Data[contract.CurrentKey]))
		if err != nil {
			t.Fatal(err)
		}
		return *dep.Spec.Replicas, svc.Annotations["q5"], p.Labels[LabelTraffic], got.DesiredGeneration
	}

	// 첫 tick: analytics Service 에서 실패
	cms, err := e.Precheck(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	err = failing.Effects(ctx, in, d, cms, nil)
	if err == nil || !strings.Contains(err.Error(), "injected") {
		t.Fatalf("the injected failure must surface: %v", err)
	}
	replicas, ann, traffic, gen := state()
	t.Logf("tick 1: writer replicas=%d reader svc q5=%q traffic=%q generation=%d", replicas, ann, traffic, gen)
	if !exists(&appsv1.Deployment{}, analyticsName) || exists(&corev1.Service{}, analyticsName) {
		t.Fatal("the analytics deployment stays (no rollback) and its service is missing")
	}
	if replicas == 3 || ann != "" {
		t.Fatal("the writer group and the representative service come after the failure and must wait")
	}
	if !exists(&appsv1.Deployment{}, control.GroupName(cr.Name, oldG)) {
		t.Fatal("dropped groups must not be deleted in a failed tick")
	}
	if traffic != "false" || gen != 2 {
		t.Fatalf("the gate patch and the same-shape publication still go out (D-113): traffic=%q generation=%d", traffic, gen)
	}

	// 두 번째 tick: 같은 입력, 실패 없음
	if cms, err = e.Precheck(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := e.Effects(ctx, in, d, cms, nil); err != nil {
		t.Fatal(err)
	}
	replicas, ann, traffic, gen = state()
	if !exists(&corev1.Service{}, analyticsName) || replicas != 3 || ann != "second-tick" || traffic != "false" || gen != 2 {
		t.Fatalf("tick 2 must converge: analytics svc=%v writer replicas=%d reader svc q5=%q traffic=%q generation=%d",
			exists(&corev1.Service{}, analyticsName), replicas, ann, traffic, gen)
	}
	if exists(&appsv1.Deployment{}, control.GroupName(cr.Name, oldG)) {
		t.Fatal("tick 2 must delete the dropped group")
	}
}
