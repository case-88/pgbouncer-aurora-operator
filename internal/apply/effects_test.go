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
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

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

func TestTrafficHandoffKeepsASelectedPod(t *testing.T) {
	ctx := t.Context()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {InReaderService: true}}
	in, rejects := Merge(cr)
	if len(rejects) != 0 {
		t.Fatal(rejects)
	}
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG, analyticsG)
	first := replicaSetPod(t, cr, readerG, "orders-reader-abc-1")
	second := replicaSetPod(t, cr, analyticsG, "orders-reader-analytics-abc-1")
	if err := e.patchTraffic(ctx, in, map[control.PgBouncerGroup]bool{analyticsG: false}); err != nil {
		t.Fatal(err)
	}
	selector := client.MatchingLabels(ReaderService(in).Spec.Selector)
	selected := func() []corev1.Pod {
		t.Helper()
		var list corev1.PodList
		if err := k8s.List(ctx, &list, client.InNamespace(cr.Namespace), selector); err != nil {
			t.Fatal(err)
		}
		return list.Items
	}
	e.Client = interceptor.NewClient(k8s, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if err := c.Patch(ctx, obj, patch, opts...); err != nil {
				return err
			}
			if len(selected()) == 0 {
				t.Fatalf("shared reader Service lost all pods after patching %s", obj.GetName())
			}
			return nil
		},
	})
	for _, target := range []string{second.Name, first.Name} {
		if err := e.patchTraffic(ctx, in, map[control.PgBouncerGroup]bool{
			readerG: target == first.Name, analyticsG: target == second.Name,
		}); err != nil {
			t.Fatal(err)
		}
		if pods := selected(); len(pods) != 1 || pods[0].Name != target {
			t.Fatalf("expected only %s after handoff", target)
		}
	}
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

	// 건드리지 않는 Pod 셋: 종료 중인 Pod, 다른 controller 의 Pod(label 만 같다), writer 그룹 Pod.
	labelOf := func(name string) string {
		var p corev1.Pod
		_ = k8s.Get(ctx, client.ObjectKey{Namespace: cr.Namespace, Name: name}, &p)
		return p.Labels[LabelTraffic]
	}
	dying := replicaSetPod(t, cr, readerG, "orders-reader-abc-dying")
	dying.Finalizers = []string{"test/hold"}
	if err := k8s.Update(ctx, dying); err != nil {
		t.Fatal(err)
	}
	if err := k8s.Delete(ctx, dying); err != nil {
		t.Fatal(err)
	}
	foreign := replicaSetPod(t, cr, readerG, "orders-reader-abc-foreign")
	foreign.OwnerReferences[0].Name = "someone-else-rs"
	if err := k8s.Update(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	w := replicaSetPod(t, cr, writerG, "orders-writer-abc-1")
	if err := e.Effects(ctx, in, control.Decision{Traffic: map[control.PgBouncerGroup]bool{readerG: false, writerG: false}}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{dying.Name, foreign.Name, w.Name} {
		if got := labelOf(n); got != "true" {
			t.Errorf("%s traffic = %q, must stay untouched", n, got)
		}
	}
	dying.Finalizers = nil
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(dying), dying)
	dying.Finalizers = nil
	_ = k8s.Update(ctx, dying)
}

// traffic patch 는 읽은 resourceVersion 을 조건으로 건다. 읽은 뒤 다른 주체(예: 새 리더)가 Pod 를 바꿨으면 덮지 않고
// 409 로 그 tick 을 끝내며, 다음 tick 이 새 값을 읽어 다시 맞춘다.
func TestTrafficPatchIsConditional(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG)
	p := replicaSetPod(t, cr, readerG, "orders-reader-abc-1")

	raced := false
	racing := interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, o client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if !raced {
			raced = true
			var cur corev1.Pod
			if err := c.Get(ctx, client.ObjectKeyFromObject(o), &cur); err != nil {
				return err
			}
			cur.Annotations = map[string]string{"written-by": "new-leader"}
			if err := c.Update(ctx, &cur); err != nil {
				return err
			}
		}
		return c.Patch(ctx, o, patch, opts...)
	}}
	stale := Executor{Client: interceptor.NewClient(k8s, racing), Clock: e.Clock}
	gate := control.Decision{Traffic: map[control.PgBouncerGroup]bool{readerG: false}}
	err := stale.Effects(ctx, in, gate, nil, nil)
	var got corev1.Pod
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(p), &got)
	if !apierrors.IsConflict(err) || got.Labels[LabelTraffic] != "true" {
		t.Fatalf("a patch from a stale read must be refused: err=%v traffic=%q", err, got.Labels[LabelTraffic])
	}
	if err := e.Effects(ctx, in, gate, nil, nil); err != nil {
		t.Fatal(err)
	}
	_ = k8s.Get(ctx, client.ObjectKeyFromObject(p), &got)
	if got.Labels[LabelTraffic] != "false" || got.Annotations["written-by"] != "new-leader" {
		t.Fatalf("the next tick must converge on the fresh pod: labels=%v annotations=%v", got.Labels, got.Annotations)
	}
}

func TestDeleteGroupOnlyWhenSpecDropsIt(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{
		"analytics": {WorkloadOverrideSpec: v1alpha1.WorkloadOverrideSpec{PodDisruptionBudget: &policyPDB}}}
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
	if !exists(&appsv1.Deployment{}, name) || !exists(&corev1.Service{}, name) ||
		!exists(&policyv1.PodDisruptionBudget{}, name) || !exists(&corev1.ConfigMap{}, cmName) {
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

// 기본 reader 그룹을 끄더라도 편입 그룹이 남아 있으면 대표 reader Service(<cr>-reader)는 같은 객체로 남는다(D-98).
func TestDropDefaultReaderKeepsRepresentativeService(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{"analytics": {InReaderService: true}}
	in, rejects := Merge(cr)
	if len(rejects) > 0 {
		t.Fatal(rejects)
	}
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG, analyticsG)
	var before corev1.Service
	key := client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader"}
	if err := k8s.Get(ctx, key, &before); err != nil {
		t.Fatal(err)
	}
	cr.Spec.PgBouncer.Reader.Enabled = ptr.To(false)
	in, _ = Merge(cr)
	if err := e.Effects(ctx, in, control.Decision{Workload: true, AgentImage: images("agent:v1")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	var after corev1.Service
	if err := k8s.Get(ctx, key, &after); err != nil {
		t.Fatalf("representative reader service was deleted: %v", err)
	}
	if after.UID != before.UID || after.Spec.ClusterIP != before.Spec.ClusterIP {
		t.Fatalf("representative reader service was recreated: uid %s -> %s", before.UID, after.UID)
	}
	if k8s.Get(ctx, key, &appsv1.Deployment{}) == nil {
		t.Fatal("the default reader group's deployment must be deleted")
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
		got.Annotations["keep"] != "me" ||
		got.Annotations[PublishedAtAnnotation(oldKey)] != "" || got.Annotations[SHAAnnotation(oldKey)] != "" ||
		got.Annotations[PublishedAtAnnotation(contract.CurrentKey)] == "" || got.Annotations[SHAAnnotation(contract.CurrentKey)] == "" {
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
	// hash 는 렌더한 값이어야 한다. runtime 의 SpecAgentConfigHash 가 같은 렌더로 계산하므로, 다르면 cutover 가
	// 이 그룹에서 image 교체를 영원히 반복한다(서버가 채운 imagePullPolicy 로 계산하면 달라진다).
	if got, want := after.Spec.Template.Annotations[AnnotationAgentHash], Deployment(in, readerG, "agent:v2").Spec.Template.Annotations[AnnotationAgentHash]; got != want {
		t.Fatalf("agent hash after patch = %s, render = %s", got, want)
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
}

// Deployment 와 ConfigMap 이 이미 없어도, 남은 Service·PDB 의 label 로 사라진 그룹을 찾아 지운다.
func TestDeleteGroupFindsLeftoverServiceAndPDB(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	cr.Spec.PgBouncer.AdditionalReaders = map[string]v1alpha1.AdditionalReaderSpec{
		"analytics": {WorkloadOverrideSpec: v1alpha1.WorkloadOverrideSpec{PodDisruptionBudget: &policyPDB}}}
	in, rejects := Merge(cr)
	if len(rejects) > 0 {
		t.Fatal(rejects)
	}
	e := Executor{Client: k8s, Clock: clocktest.New(time.Now())}
	converge(t, e, in, writerG, readerG, analyticsG)
	key := client.ObjectKey{Namespace: cr.Namespace, Name: cr.Name + "-reader-analytics"}
	var dep appsv1.Deployment
	if err := k8s.Get(ctx, key, &dep); err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{&corev1.Service{}, &policyv1.PodDisruptionBudget{}} {
		if err := k8s.Get(ctx, key, obj); err != nil {
			t.Fatalf("%T was not created: %v", obj, err)
		}
	}
	// 게시 전이라 ConfigMap 은 없다. Deployment 까지 밖에서 지워지면 그룹을 가리키는 것은 Service·PDB 뿐이다.
	if err := k8s.Delete(ctx, &dep); err != nil {
		t.Fatal(err)
	}
	cr.Spec.PgBouncer.AdditionalReaders = nil
	in, _ = Merge(cr)
	converge(t, e, in)
	for _, obj := range []client.Object{&corev1.Service{}, &policyv1.PodDisruptionBudget{}} {
		if err := k8s.Get(ctx, key, obj); !apierrors.IsNotFound(err) {
			t.Fatalf("%T of the dropped group must be deleted: %v", obj, err)
		}
	}
}

// 회수는 Get 으로 UID 를 확인한 뒤 Delete 한다. 그 사이에 같은 이름의 새 Pod 가 생기면 Delete 에 실은 UID precondition 이
// 막아야 한다. Delete 가 API server 에 닿기 직전에 Pod 를 바꿔치기해 그 경합을 만든다.
func TestReclaimPreconditionGuardsPodRecreatedAfterGet(t *testing.T) {
	ctx := context.Background()
	cr := createCR(t)
	in, _ := Merge(cr)
	mk := func() *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "orders-reader-abc-1", Namespace: cr.Namespace},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "x"}}}}
		if err := k8s.Create(ctx, p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	old := mk()
	var fresh *corev1.Pod
	racing := interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.DeleteOption) error {
		if fresh == nil {
			if err := c.Delete(ctx, old.DeepCopy(), client.GracePeriodSeconds(0)); err != nil {
				return err
			}
			fresh = mk()
		}
		return c.Delete(ctx, o, opts...)
	}}
	e := Executor{Client: interceptor.NewClient(k8s, racing), Clock: clocktest.New(time.Now())}
	if err := e.Effects(ctx, in, control.Decision{Reclaim: []control.PodRef{{Name: old.Name, UID: string(old.UID)}}}, nil, nil); err != nil {
		t.Fatalf("a refused precondition must not fail the tick: %v", err)
	}
	if fresh == nil {
		t.Fatal("reclaim never reached Delete")
	}
	var got corev1.Pod
	if err := k8s.Get(ctx, client.ObjectKeyFromObject(fresh), &got); err != nil || got.UID != fresh.UID || got.DeletionTimestamp != nil {
		t.Fatalf("the pod recreated between Get and Delete must survive: err=%v uid=%s want=%s deletionTimestamp=%v",
			err, got.UID, fresh.UID, got.DeletionTimestamp)
	}
}
