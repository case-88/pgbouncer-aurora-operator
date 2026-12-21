package apply

import (
	"context"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// patchTraffic 은 살아 있는 Pod 의 traffic label 만 판정대로 맞춘다(Effects 3번). 판정은 하지 않는다.
// Deployment template 은 건드리지 않는다 — template 은 언제나 "true" 이고 ReplicaSet selector 에는 이 key 가 없다.
// 소유 확인은 controller ReplicaSet 이름이 그룹 이름으로 시작하는지다(§5.12). UID 증명은 회수의 몫이다.
// patch 는 읽은 resourceVersion 을 조건으로 건다. 그사이 Pod 가 바뀌었으면(새 리더의 판정 포함) 409 로 그 tick 을
// 끝내고 다음 tick 이 새 값을 읽어 다시 판단한다. 낡은 판단이 남의 새 쓰기를 덮지 않는다.
func (e Executor) patchTraffic(ctx context.Context, in RenderInput, traffic map[control.PgBouncerGroup]bool) error {
	// 그룹 이름순으로 기존 그룹부터 닫으면 대표 Service의 endpoint가 잠시 0개가 된다.
	groups := control.SortedGroups(traffic)
	for _, enable := range []bool{true, false} {
		for _, g := range groups {
			if g.Role != control.RoleReader || traffic[g] != enable {
				continue
			}
			if err := e.patchGroupTraffic(ctx, in, g, enable); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e Executor) patchGroupTraffic(ctx context.Context, in RenderInput, g control.PgBouncerGroup, enable bool) error {
	want := "false"
	if enable {
		want = "true"
	}
	var pods corev1.PodList
	if err := e.Client.List(ctx, &pods, client.InNamespace(in.CR.Namespace), client.MatchingLabels{
		LabelName: AppName, LabelCR: in.CR.Name, LabelGroup: g.String(),
	}); err != nil {
		return fmt.Errorf("list pods %s: %w", g, err)
	}
	prefix := control.GroupName(in.CR.Name, g) + "-"
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil || p.Labels[LabelTraffic] == want || !ownedByReplicaSet(p, prefix) {
			continue
		}
		before := p.DeepCopy()
		p.Labels[LabelTraffic] = want
		if err := e.Client.Patch(ctx, p, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("patch traffic %s/%s: %w", p.Namespace, p.Name, err)
		}
	}
	return nil
}

func ownedByReplicaSet(p *corev1.Pod, prefix string) bool {
	ref := metav1.GetControllerOf(p)
	return ref != nil && ref.Kind == "ReplicaSet" && strings.HasPrefix(ref.Name, prefix)
}

// deleteGroups 는 spec 에서 사라진 그룹의 자원을 Service → PDB → Deployment → ConfigMap 순서로 지운다(Effects 4번).
// 사라진 그룹은 이 CR 의 label 이 붙은 객체 중 in.Groups 에 없는 그룹이다. 관측 결과로는 지우지 않는다.
func (e Executor) deleteGroups(ctx context.Context, in RenderInput) error {
	gone := map[control.PgBouncerGroup]bool{}
	sel := client.MatchingLabels{LabelName: AppName, LabelCR: in.CR.Name}
	collect := func(list client.ObjectList, items func() []metav1.Object) error {
		if err := e.Client.List(ctx, list, client.InNamespace(in.CR.Namespace), sel); err != nil {
			return err
		}
		for _, o := range items() {
			g, err := control.ParseGroup(o.GetLabels()[LabelGroup])
			if err != nil {
				continue // 우리 그룹 표기가 아닌 label 값이다
			}
			if _, ok := in.Groups[g]; !ok {
				gone[g] = true
			}
		}
		return nil
	}
	var deps appsv1.DeploymentList
	var cms corev1.ConfigMapList
	var svcs corev1.ServiceList
	var pdbs policyv1.PodDisruptionBudgetList
	if err := collect(&deps, func() []metav1.Object { return objects(deps.Items) }); err != nil {
		return fmt.Errorf("list deployments: %w", err)
	}
	if err := collect(&cms, func() []metav1.Object { return objects(cms.Items) }); err != nil {
		return fmt.Errorf("list configmaps: %w", err)
	}
	if err := collect(&svcs, func() []metav1.Object { return objects(svcs.Items) }); err != nil {
		return fmt.Errorf("list services: %w", err)
	}
	if err := collect(&pdbs, func() []metav1.Object { return objects(pdbs.Items) }); err != nil {
		return fmt.Errorf("list pdbs: %w", err)
	}
	for _, g := range control.SortedGroups(gone) {
		name := control.GroupName(in.CR.Name, g)
		cmName := contract.ConfigMapName(in.CR.Name, g.String())
		objs := []client.Object{&corev1.Service{}, &policyv1.PodDisruptionBudget{}, &appsv1.Deployment{}, &corev1.ConfigMap{}}
		if g == defaultReaderGroup {
			// 기본 reader 그룹의 Service 자리는 대표 reader Service 다. 그 생사는 편입 그룹이 정하고(D-98),
			// Effects 2번(convergeReaderService)이 이미 판정했다. 여기서 지우면 편입 그룹이 남은 대표 Service 가
			// 사라졌다가 다음 tick 에 다시 생겨 ClusterIP·NodePort 가 바뀐다.
			objs = objs[1:]
		}
		for _, obj := range objs {
			key := client.ObjectKey{Namespace: in.CR.Namespace, Name: name}
			if _, ok := obj.(*corev1.ConfigMap); ok {
				key.Name = cmName
			}
			if err := e.deleteOwned(ctx, in.CR, key, obj); err != nil {
				return fmt.Errorf("delete group %s: %w", g, err)
			}
		}
	}
	return nil
}

func objects[T any, P interface {
	*T
	metav1.Object
}](items []T) []metav1.Object {
	out := make([]metav1.Object, len(items))
	for i := range items {
		out[i] = P(&items[i])
	}
	return out
}

// deleteOwned 는 이 CR 이 소유한 객체만 지운다. 없으면 넘어가고, 남의 것이면 error 다.
func (e Executor) deleteOwned(ctx context.Context, cr *v1alpha1.PgBouncerAurora, key client.ObjectKey, obj client.Object) error {
	if err := e.Client.Get(ctx, key, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !ownedBy(obj, cr) {
		return fmt.Errorf("%T %s is not owned by %s", obj, key, cr.UID)
	}
	uid := obj.GetUID()
	return client.IgnoreNotFound(e.Client.Delete(ctx, obj, client.Preconditions{UID: &uid}))
}

// addCurrentKeys 는 cutover 의 새 key 를 덮지 않고 더한다(Effects 5번). 내용은 승인 때 고정한 바이트다.
func (e Executor) addCurrentKeys(ctx context.Context, in RenderInput, d control.Decision, cms map[control.PgBouncerGroup]*corev1.ConfigMap, cutover map[control.PgBouncerGroup][]byte) error {
	for _, g := range control.CutoverOrder(keysOf(d.Cutover)) {
		if !d.Cutover[g].AddCurrentKey {
			continue
		}
		b, ok := cutover[g]
		if !ok {
			return fmt.Errorf("cutover %s: no fixed desired bytes", g)
		}
		if err := e.writeRaw(ctx, in.CR, g, contract.CurrentKey, b, cms[g], false); err != nil {
			return fmt.Errorf("cutover add %s: %w", g, err)
		}
	}
	return nil
}

// removeOldKeys 는 현행 key 가 아닌 key 와 그 두 annotation 만 지운다(Effects 8번). 옛 key 의 바이트는 읽지 않는다.
func (e Executor) removeOldKeys(ctx context.Context, in RenderInput, d control.Decision) error {
	for _, g := range control.CutoverOrder(keysOf(d.Cutover)) {
		if !d.Cutover[g].RemoveOldKeys {
			continue
		}
		var cm corev1.ConfigMap
		key := client.ObjectKey{Namespace: in.CR.Namespace, Name: contract.ConfigMapName(in.CR.Name, g.String())}
		if err := e.Client.Get(ctx, key, &cm); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("cutover remove %s: %w", g, err)
		}
		if !ownedBy(&cm, in.CR) {
			return fmt.Errorf("cutover remove %s: configmap is not owned by %s", g, in.CR.UID)
		}
		next := cm.DeepCopy()
		changed := false
		for k := range cm.Data {
			if k == contract.CurrentKey {
				continue
			}
			if _, ok := contract.ParseKey(k); !ok {
				continue // Contract key 가 아닌 data 는 우리 것이 아니다
			}
			delete(next.Data, k)
			delete(next.Annotations, PublishedAtAnnotation(k))
			delete(next.Annotations, SHAAnnotation(k))
			changed = true
		}
		if changed {
			if err := e.Client.Update(ctx, next); err != nil {
				return fmt.Errorf("cutover remove %s: %w", g, err)
			}
		}
	}
	return nil
}

func keysOf[V any](m map[control.PgBouncerGroup]V) []control.PgBouncerGroup {
	out := make([]control.PgBouncerGroup, 0, len(m))
	for g := range m {
		out = append(out, g)
	}
	return out
}

// errAgentContainer 는 Agent 두 container 중 하나가 없는 Deployment 다. 바꿀 것이 없다며 성공으로 끝내면
// 새 Contract 를 Ack 할 Pod 가 영원히 뜨지 않는다.
var errAgentContainer = errors.New("deployment has no agent or agent-init container")

// patchAgentImage 는 cutover 중(d.Workload=false) Agent 두 container 의 image 만 바꾼다(Effects 6번).
// image 를 바꾸면 agent hash 도 다시 계산한다 — 둘이 어긋나면 다음 수렴이 Pod 를 또 교체한다.
func (e Executor) patchAgentImage(ctx context.Context, in RenderInput, images map[control.PgBouncerGroup]string) error {
	for _, g := range control.CutoverOrder(keysOf(images)) {
		want := images[g]
		var dep appsv1.Deployment
		key := client.ObjectKey{Namespace: in.CR.Namespace, Name: control.GroupName(in.CR.Name, g)}
		if err := e.Client.Get(ctx, key, &dep); err != nil {
			return fmt.Errorf("agent image %s: %w", g, err)
		}
		if !ownedBy(&dep, in.CR) {
			return fmt.Errorf("agent image %s: deployment is not owned by %s", g, in.CR.UID)
		}
		next := dep.DeepCopy()
		spec := &next.Spec.Template.Spec
		initC := findContainer(spec.InitContainers, contract.ContainerAgentInit)
		sidecar := findContainer(spec.Containers, contract.ContainerAgent)
		if initC == nil || sidecar == nil {
			return fmt.Errorf("agent image %s: %w", g, errAgentContainer)
		}
		if initC.Image == want && sidecar.Image == want {
			continue
		}
		initC.Image, sidecar.Image = want, want
		if next.Spec.Template.Annotations == nil {
			next.Spec.Template.Annotations = map[string]string{}
		}
		// hash 는 렌더 결과로 정한다. 읽어 온 container 에는 API server 기본값(imagePullPolicy 등)이 채워져 있어
		// 그것으로 계산하면 runtime 의 SpecAgentConfigHash(렌더) 와 영원히 달라 cutover 가 같은 그룹에 머문다.
		next.Spec.Template.Annotations[AnnotationAgentHash] = Deployment(in, g, want).Spec.Template.Annotations[AnnotationAgentHash]
		if err := e.Client.Update(ctx, next); err != nil {
			return fmt.Errorf("agent image %s: %w", g, err)
		}
	}
	return nil
}

func findContainer(cs []corev1.Container, name string) *corev1.Container {
	for i := range cs {
		if cs[i].Name == name {
			return &cs[i]
		}
	}
	return nil
}

// reclaimPods 는 (이름, UID) 가 같은 Pod 만 지운다(Effects 9번). 판정은 control 이 했다.
// 읽은 뒤 삭제 사이에 같은 이름의 새 Pod 가 생겨도 UID precondition 이 막는다.
func (e Executor) reclaimPods(ctx context.Context, ns string, refs []control.PodRef) error {
	for _, ref := range refs {
		var p corev1.Pod
		if err := e.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: ref.Name}, &p); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return fmt.Errorf("reclaim %s: %w", ref.Name, err)
		}
		if string(p.UID) != ref.UID {
			continue // 관측한 그 Pod 가 아니다
		}
		uid := types.UID(ref.UID)
		err := e.Client.Delete(ctx, &p, client.Preconditions{UID: &uid})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("reclaim %s: %w", ref.Name, err)
		}
	}
	return nil
}
