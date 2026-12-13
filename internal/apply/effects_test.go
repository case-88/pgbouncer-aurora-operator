package apply

import (
	"context"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation/clocktest"
)

var analyticsG = control.PgBouncerGroup{Role: control.RoleReader, Name: "analytics"}

func images(img string, gs ...control.PgBouncerGroup) map[control.PgBouncerGroup]string {
	out := map[control.PgBouncerGroup]string{}
	for _, g := range gs {
		out[g] = img
	}
	return out
}

func converge(t *testing.T, e Executor, in RenderInput, gs ...control.PgBouncerGroup) {
	t.Helper()
	if err := e.Effects(context.Background(), in, control.Decision{Workload: true, AgentImage: images("agent:v1", gs...)}, nil, nil); err != nil {
		t.Fatal(err)
	}
}

// replicaSetPod 는 그룹 Deployment 의 ReplicaSet 과 그 Pod 하나를 직접 만든다. envtest 에는 controller 가 없다.
func replicaSetPod(t *testing.T, cr *v1alpha1.PgBouncerAurora, g control.PgBouncerGroup, pod string) *corev1.Pod {
	t.Helper()
	ctx := context.Background()
	name := control.GroupName(cr.Name, g)
	var dep appsv1.Deployment
	if err := k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: name}, &dep); err != nil {
		t.Fatal(err)
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-abc", Namespace: cr.Namespace, Labels: dep.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: dep.Name, UID: dep.UID, Controller: ptr.To(true)}}},
		Spec: appsv1.ReplicaSetSpec{Selector: dep.Spec.Selector, Template: dep.Spec.Template},
	}
	if err := k8s.Create(ctx, rs); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(rs), rs)
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: pod, Namespace: cr.Namespace, Labels: dep.Spec.Template.Labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: ptr.To(true)}}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "x"}}},
	}
	if err := k8s.Create(ctx, p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTrafficPatchesOnlyLivePods(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG)
	p := replicaSetPod(t, cr, readerG, "orders-reader-abc-1")
	if err := e.Effects(ctx, in, control.Decision{Traffic: map[control.PgBouncerGroup]bool{readerG: false}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	var got corev1.Pod
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(p), &got)
	var dep appsv1.Deployment
	_ = k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader"}, &dep)
	t.Logf("pod.traffic=%s pod.rv=%s template.traffic=%s", got.Labels[LabelTraffic], got.ResourceVersion, dep.Spec.Template.Labels[LabelTraffic])
	if got.Labels[LabelTraffic] != "false" || dep.Spec.Template.Labels[LabelTraffic] != "true" {
		t.Fatalf("pod=%s template=%s", got.Labels[LabelTraffic], dep.Spec.Template.Labels[LabelTraffic])
	}
	if _, ok := dep.Spec.Selector.MatchLabels[LabelTraffic]; ok {
		t.Fatal("the selector must not carry the traffic label")
	}
	rv := got.ResourceVersion
	if err := e.Effects(ctx, in, control.Decision{Traffic: map[control.PgBouncerGroup]bool{readerG: false}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(p), &got)
	if got.ResourceVersion != rv {
		t.Fatal("an unchanged pod must not be patched")
	}
}

func TestDeleteGroupOnlyWhenSpecDropsIt(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {}}
	in, rejects := Merge(cr)
	if len(rejects) > 0 {
		t.Fatal(rejects)
	}
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG, analyticsG)
	pub := control.Publication{ContractVersion: contract.Version, Generation: 1, Hosts: []string{"orders-2.c9x1.rds"}, Port: 5432, Mode: control.ModeReload}
	if err := e.Effects(ctx, in, control.Decision{Publish: map[control.PgBouncerGroup]control.Publication{analyticsG: pub}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	name := cr.Name + "-reader-analytics"
	exists := func(obj client.Object, n string) bool {
		return k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: n}, obj) == nil
	}
	cmName := contract.ConfigMapName(cr.Name, analyticsG.String())
	if !exists(&appsv1.Deployment{}, name) || !exists(&corev1.Service{}, name) || !exists(&corev1.ConfigMap{}, cmName) {
		t.Fatal("analytics group was not created")
	}
	// 같은 spec 의 다음 tick 은 아무것도 지우지 않는다 — 관측 실패는 삭제 근거가 아니다.
	if err := e.Effects(ctx, in, control.Decision{Workload: true, AgentImage: images("agent:v1")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if !exists(&appsv1.Deployment{}, name) {
		t.Fatal("a group still in spec must not be deleted")
	}
	cr.Spec.PgBouncer.AdditionalReaders = nil
	in, _ = Merge(cr)
	if err := e.Effects(ctx, in, control.Decision{Workload: true, AgentImage: images("agent:v1")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	gone := !exists(&appsv1.Deployment{}, name) && !exists(&corev1.Service{}, name) &&
		!exists(&policyv1.PodDisruptionBudget{}, name) && !exists(&corev1.ConfigMap{}, cmName)
	kept := exists(&appsv1.Deployment{}, cr.Name+"-writer") && exists(&appsv1.Deployment{}, cr.Name+"-reader")
	t.Logf("analytics gone=%v writer/reader kept=%v", gone, kept)
	if !gone || !kept {
		t.Fatal("only the dropped group must be deleted")
	}
}

func TestCutoverAddsWithoutOverwriteAndRemovesOldKeys(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	oldKey := contract.Key(contract.Version - 1)
	if contract.Version == 1 {
		oldKey = contract.Key(9) // 다른 Contract key 를 대신한다
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: contract.ConfigMapName(cr.Name, writerG.String()), Namespace: cr.Namespace,
		Labels: GroupLabels(cr.Name, writerG), OwnerReferences: []metav1.OwnerReference{OwnerRef(cr)},
		Annotations: map[string]string{PublishedAtAnnotation(oldKey): "t", SHAAnnotation(oldKey): "s", "keep": "me"}},
		Data: map[string]string{oldKey: "old-bytes", "unrelated": "x"}}
	if err := k8s.Create(ctx, cm); err != nil {
		t.Fatal(err)
	}
	fixed := []byte(`{"fixed":true}`)
	d := control.Decision{Cutover: map[control.PgBouncerGroup]control.CutoverAction{writerG: {AddCurrentKey: true}},
		AgentImage: map[control.PgBouncerGroup]string{}}
	cms := map[control.PgBouncerGroup]*corev1.ConfigMap{writerG: cm}
	if err := e.Effects(ctx, in, d, cms, map[control.PgBouncerGroup][]byte{writerG: fixed}); err != nil {
		t.Fatal(err)
	}
	var got corev1.ConfigMap
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(cm), &got)
	if got.Data[contract.CurrentKey] != string(fixed) || got.Data[oldKey] != "old-bytes" {
		t.Fatalf("after add: %v", got.Data)
	}
	// 이미 있는 새 key 는 덮지 않는다.
	if err := e.Effects(ctx, in, d, map[control.PgBouncerGroup]*corev1.ConfigMap{writerG: &got}, map[control.PgBouncerGroup][]byte{writerG: []byte(`{"other":1}`)}); err != nil {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(cm), &got)
	if got.Data[contract.CurrentKey] != string(fixed) {
		t.Fatal("cutover add must not overwrite an existing key")
	}
	d = control.Decision{Cutover: map[control.PgBouncerGroup]control.CutoverAction{writerG: {RemoveOldKeys: true}}, AgentImage: map[control.PgBouncerGroup]string{}}
	if err := e.Effects(ctx, in, d, nil, nil); err != nil {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(cm), &got)
	t.Logf("after remove data=%v annotations=%v", keysOfMap(got.Data), keysOfMap(got.Annotations))
	if _, ok := got.Data[oldKey]; ok || got.Data["unrelated"] != "x" || got.Data[contract.CurrentKey] == "" ||
		got.Annotations["keep"] != "me" || got.Annotations[PublishedAtAnnotation(oldKey)] != "" {
		t.Fatalf("after remove: %v %v", got.Data, got.Annotations)
	}
}

func keysOfMap(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestAgentImagePatchOnlyTouchesAgents(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG)
	key := client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader"}
	var before appsv1.Deployment
	_ = k8s.Get(ctx, key, &before)
	d := control.Decision{Workload: false, AgentImage: map[control.PgBouncerGroup]string{readerG: "agent:v2"}}
	if err := e.Effects(ctx, in, d, nil, nil); err != nil {
		t.Fatal(err)
	}
	var after appsv1.Deployment
	_ = k8s.Get(ctx, key, &after)
	if c := findContainer(after.Spec.Template.Spec.Containers, contract.ContainerAgent); c.Image != "agent:v2" {
		t.Fatalf("sidecar image = %s", c.Image)
	}
	if c := findContainer(after.Spec.Template.Spec.InitContainers, contract.ContainerAgentInit); c.Image != "agent:v2" {
		t.Fatalf("init image = %s", c.Image)
	}
	pgb := findContainer(after.Spec.Template.Spec.Containers, "pgbouncer")
	pgbBefore := findContainer(before.Spec.Template.Spec.Containers, "pgbouncer")
	if pgb == nil || pgbBefore == nil || pgb.Image != pgbBefore.Image ||
		after.Spec.Template.Annotations[AnnotationAgentHash] == before.Spec.Template.Annotations[AnnotationAgentHash] {
		t.Fatal("only the agent images and their hash may change")
	}
	var writer appsv1.Deployment
	_ = k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-writer"}, &writer)
	if c := findContainer(writer.Spec.Template.Spec.Containers, contract.ContainerAgent); c.Image != "agent:v1" {
		t.Fatal("another group must not change")
	}
	// 두 container 중 하나가 없으면 오류다.
	broken := after.DeepCopy()
	broken.Spec.Template.Spec.InitContainers = nil
	if err := k8s.Update(ctx, broken); err != nil {
		t.Fatal(err)
	}
	d.AgentImage[readerG] = "agent:v3"
	if err := e.Effects(ctx, in, d, nil, nil); err == nil {
		t.Fatal("a deployment without agent-init must fail the patch")
	}
}

func TestReclaimNeverDeletesRecreatedPod(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	mk := func() *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "orders-reader-abc-1", Namespace: cr.Namespace},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "x"}}}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	old := mk()
	oldUID := string(old.UID)
	// 이름이 같은 새 Pod 로 바뀐 뒤 옛 UID 로 회수를 시도한다.
	if err := k8s.Delete(ctx, old, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	fresh := mk()
	if err := e.Effects(ctx, in, control.Decision{Reclaim: []control.PodRef{{Name: fresh.Name, UID: oldUID}}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	var got corev1.Pod
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(fresh), &got); err != nil || got.UID != fresh.UID {
		t.Fatalf("the recreated pod must survive: %v", err)
	}
	// 같은 UID 면 지운다.
	if err := e.Effects(ctx, in, control.Decision{Reclaim: []control.PodRef{{Name: fresh.Name, UID: string(fresh.UID)}}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	err := k8s.Get(ctx, client.ObjectKeyFromObject(fresh), &got)
	t.Logf("after reclaim err=%v deletionTimestamp=%v", err, got.DeletionTimestamp)
	if err == nil && got.DeletionTimestamp == nil {
		t.Fatal("the observed pod must be deleted")
	}
	// API server 의 UID precondition 도 막는다.
	stale := types.UID(oldUID)
	if err := k8s.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: fresh.Name, Namespace: cr.Namespace}},
		client.Preconditions{UID: &stale}); err == nil || !(apierrors.IsConflict(err) || apierrors.IsNotFound(err)) {
		t.Fatalf("stale uid delete = %v", err)
	}
}
