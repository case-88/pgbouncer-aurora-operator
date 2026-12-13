// §5.12 · internal/apply · Executor: 사전 확인 → status 조건부 커밋 → 고정 순서의 효과
//
// 부분 실패는 rollback 하지 않는다. 성공한 앞부분을 두고 첫 실패에서 멈추며, 고정 tail(plan·RefreshRDS·NextTick)은 runtime 이 계속 실행한다.
package apply

import (
	"context"
	"errors"
	"fmt"
	"time"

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

// Clock 은 게시 시각 annotation 에 쓴다(D-15).
type Clock interface{ Now() time.Time }

// Executor 는 Kubernetes 쓰기를 맡는다.
type Executor struct {
	Client client.Client
	Clock  Clock
}

// Precheck 는 tick 6단계다. 역할 ConfigMap 을 읽어 현재 key 전체를 돌려준다. 없으면 map 에 nil 이다. 읽기 실패면 error 다.
func (e Executor) Precheck(ctx context.Context, cr *v1alpha1.PgBouncerAurora) (map[control.Role]*corev1.ConfigMap, error) {
	out := map[control.Role]*corev1.ConfigMap{}
	for _, role := range control.Roles {
		cm := &corev1.ConfigMap{}
		err := e.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: contract.ConfigMapName(cr.Name, contract.Role(role))}, cm)
		switch {
		case apierrors.IsNotFound(err):
			out[role] = nil
		case err != nil:
			return nil, fmt.Errorf("precheck %s configmap: %w", role, err)
		default:
			out[role] = cm
		}
	}
	return out, nil
}

// ErrStale 은 status 커밋 시점에 CR UID 나 resourceVersion 이 판단 때와 달라 쓰지 않았다는 뜻이다. 외부 효과 없이 다음 tick 으로 간다.
var ErrStale = errors.New("apply: CR changed since snapshot")

// CommitStatus 는 tick 7단계다. cr 은 판단에 쓴 사본이다(UID·resourceVersion 포함). status 를 통째로 넣고 조건부 update 한다.
// 내용이 같아도 조건은 확인한다. 충돌·부재는 ErrStale 이다.
func (e Executor) CommitStatus(ctx context.Context, cr *v1alpha1.PgBouncerAurora, status v1alpha1.PgBouncerAuroraStatus) error {
	obj := cr.DeepCopy()
	obj.Status = status
	obj.Status.ObservedGeneration = cr.Generation
	if err := e.Client.Status().Update(ctx, obj); err != nil {
		if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: %v", ErrStale, err)
		}
		return err
	}
	if obj.UID != cr.UID {
		return ErrStale
	}
	return nil
}

// Effects 는 status 커밋 뒤 3~8단계다. 첫 실패에서 멈추고 그 error 를 돌려준다. 호출한 쪽은 고정 tail 을 계속한다.
//
//	3 workload writer → reader           d.Workload
//	4 cutover 새 key 추가                 d.Cutover[role].AddCurrentKey (desiredGeneration=1, 옛 key 보존)
//	5 Agent image patch                  d.AgentImage
//	6 Desired writer → reader             d.Publish
//	7 cutover 옛 key 정리                  d.Cutover[role].RemoveOldKeys
//	8 Pod 회수(UID 확인)                   d.Reclaim
//
// cutover 는 status.collect.agentRollout.cutoverDesired 에 고정된 역할별 wire 바이트다(1차: "wire 형식 그대로의 JSON 문자열").
// 승인 뒤 spec 이 바뀌어도 cutover 게시는 그 바이트를 쓴다. runtime 이 status 에서 그대로 꺼내 넘긴다.
func (e Executor) Effects(ctx context.Context, in RenderInput, d control.Decision, cms map[control.Role]*corev1.ConfigMap, cutover map[control.Role][]byte) error {
	cr := in.CR
	if d.Workload {
		for _, role := range control.Roles {
			img := d.AgentImage[role]
			if img == "" {
				img = e.currentAgentImage(ctx, cr, role)
			}
			if img == "" {
				return fmt.Errorf("workload %s: no agent image (no approval and no existing deployment)", role)
			}
			if err := e.upsertDeployment(ctx, cr, Deployment(in, role, img), d.AgentImage[role] != ""); err != nil {
				return err
			}
			if err := e.upsertService(ctx, cr, Service(in, role)); err != nil {
				return err
			}
			if err := e.upsertPDB(ctx, cr, role, PDB(in, role)); err != nil {
				return err
			}
		}
	}
	cutoverRoles := []control.Role{control.RoleReader, control.RoleWriter}
	for _, role := range cutoverRoles {
		if a, ok := d.Cutover[role]; ok && a.AddCurrentKey {
			b, ok := cutover[role]
			if !ok || len(b) == 0 {
				return fmt.Errorf("cutover %s: no fixed cutover Desired in status", role)
			}
			desired, err := contract.Decode(b)
			if err != nil {
				return fmt.Errorf("cutover %s: %w", role, err)
			}
			if err := e.writeKey(ctx, cr, role, desired, cms[role], false); err != nil {
				return err
			}
		}
	}
	if !d.Workload {
		for _, role := range cutoverRoles {
			if img, ok := d.AgentImage[role]; ok && img != "" {
				if err := e.patchAgentImage(ctx, cr, role, img); err != nil {
					return err
				}
			}
		}
	}
	for _, role := range control.Roles {
		pub, ok := d.Publish[role]
		if !ok {
			continue
		}
		var current []byte
		if cm := cms[role]; cm != nil {
			current = []byte(cm.Data[contract.Key(pub.ContractVersion)])
		}
		write, desired, err := PlanPublish(in, role, pub, current)
		if err != nil {
			return fmt.Errorf("publish %s: %w", role, err)
		}
		if !write {
			continue
		}
		if err := e.writeKey(ctx, cr, role, desired, cms[role], true); err != nil {
			return err
		}
	}
	for _, role := range cutoverRoles {
		if a, ok := d.Cutover[role]; ok && a.RemoveOldKeys {
			if err := e.removeOldKeys(ctx, cr, role); err != nil {
				return err
			}
		}
	}
	for _, ref := range d.Reclaim {
		if err := e.reclaimPod(ctx, cr.Namespace, ref); err != nil {
			return err
		}
	}
	return nil
}

// CutoverBytes 는 control 이 처음 채운 CutoverDesired(Publication) 를 status 에 고정할 wire 바이트로 만든다. desiredGeneration 은 1 이다.
// 한 번 만든 바이트는 status 가 보존하고, 이후 tick 은 다시 만들지 않는다.
func CutoverBytes(in RenderInput, pubs map[control.Role]control.Publication) (map[control.Role][]byte, error) {
	out := make(map[control.Role][]byte, len(pubs))
	for role, pub := range pubs {
		d, err := Desired(in, role, pub, 1)
		if err != nil {
			return nil, err
		}
		b, err := contract.Encode(d)
		if err != nil {
			return nil, fmt.Errorf("cutover %s: %w", role, err)
		}
		out[role] = b
	}
	return out, nil
}

// currentAgentImage 는 허가가 없을 때 보존할 현재 Deployment 의 Agent image 다. Deployment 가 없으면 빈 값.
func (e Executor) currentAgentImage(ctx context.Context, cr *v1alpha1.PgBouncerAurora, role control.Role) string {
	dp := &appsv1.Deployment{}
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr.Name, role)}, dp); err != nil {
		return ""
	}
	for _, c := range dp.Spec.Template.Spec.Containers {
		if c.Name == contract.ContainerAgent {
			return c.Image
		}
	}
	return ""
}

// upsertDeployment 는 최종 상태와 현재를 비교해 다르면 Update 한다. image 권한이 없으면 현재 image 를 보존한다.
func (e Executor) upsertDeployment(ctx context.Context, cr *v1alpha1.PgBouncerAurora, want *appsv1.Deployment, imageAllowed bool) error {
	want.OwnerReferences = []metav1.OwnerReference{OwnerRef(cr)}
	cur := &appsv1.Deployment{}
	err := e.Client.Get(ctx, client.ObjectKeyFromObject(want), cur)
	if apierrors.IsNotFound(err) {
		return e.Client.Create(ctx, want)
	}
	if err != nil {
		return err
	}
	if !ownedBy(cur.OwnerReferences, cr.UID) {
		return fmt.Errorf("deployment %s exists but is not owned by this CR", want.Name)
	}
	if !imageAllowed {
		keepAgentImage(cur, want)
	}
	if deploymentEqual(cur, want) {
		return nil
	}
	cur.Labels, cur.Annotations, cur.Spec = want.Labels, want.Annotations, want.Spec
	return e.Client.Update(ctx, cur)
}

func keepAgentImage(cur, want *appsv1.Deployment) {
	img := ""
	for _, c := range cur.Spec.Template.Spec.Containers {
		if c.Name == contract.ContainerAgent {
			img = c.Image
		}
	}
	if img == "" {
		return
	}
	for i := range want.Spec.Template.Spec.Containers {
		if want.Spec.Template.Spec.Containers[i].Name == contract.ContainerAgent {
			want.Spec.Template.Spec.Containers[i].Image = img
		}
	}
	for i := range want.Spec.Template.Spec.InitContainers {
		if want.Spec.Template.Spec.InitContainers[i].Name == contract.ContainerAgentInit {
			want.Spec.Template.Spec.InitContainers[i].Image = img
		}
	}
	want.Spec.Template.Annotations[AnnotationAgentHash] = agentConfigHash(want.Spec.Template.Spec.InitContainers[0], want.Spec.Template.Spec.Containers[1])
}

// deploymentEqual 은 우리가 렌더하는 field 만 비교한다(API 서버 기본값은 무시).
func deploymentEqual(cur, want *appsv1.Deployment) bool {
	if !mapsSubset(want.Labels, cur.Labels) || !mapsSubset(want.Annotations, cur.Annotations) {
		return false
	}
	if cur.Spec.Replicas == nil || want.Spec.Replicas == nil || *cur.Spec.Replicas != *want.Spec.Replicas {
		return false
	}
	if !mapsSubset(want.Spec.Template.Labels, cur.Spec.Template.Labels) || !mapsSubset(want.Spec.Template.Annotations, cur.Spec.Template.Annotations) {
		return false
	}
	ps, ws := cur.Spec.Template.Spec, want.Spec.Template.Spec
	if len(ps.Containers) != len(ws.Containers) || len(ps.InitContainers) != len(ws.InitContainers) || len(ps.Volumes) != len(ws.Volumes) {
		return false
	}
	for i := range ws.Containers {
		if !containerEqual(ps.Containers[i], ws.Containers[i]) {
			return false
		}
	}
	for i := range ws.InitContainers {
		if !containerEqual(ps.InitContainers[i], ws.InitContainers[i]) {
			return false
		}
	}
	for i := range ws.Volumes {
		if ps.Volumes[i].Name != ws.Volumes[i].Name {
			return false
		}
	}
	if ps.ServiceAccountName != ws.ServiceAccountName || !mapsSubset(ws.NodeSelector, ps.NodeSelector) || len(ps.Tolerations) != len(ws.Tolerations) {
		return false
	}
	if (ps.TerminationGracePeriodSeconds == nil) != (ws.TerminationGracePeriodSeconds == nil) || (ws.TerminationGracePeriodSeconds != nil && *ps.TerminationGracePeriodSeconds != *ws.TerminationGracePeriodSeconds) {
		return false
	}
	return true
}

func containerEqual(a, b corev1.Container) bool {
	if a.Name != b.Name || a.Image != b.Image || len(a.Env) != len(b.Env) || len(a.VolumeMounts) != len(b.VolumeMounts) || len(a.Ports) != len(b.Ports) || len(a.Command) != len(b.Command) || len(a.Args) != len(b.Args) {
		return false
	}
	for i := range b.Env {
		if a.Env[i].Name != b.Env[i].Name || a.Env[i].Value != b.Env[i].Value {
			return false
		}
	}
	for i := range b.VolumeMounts {
		if a.VolumeMounts[i] != b.VolumeMounts[i] {
			return false
		}
	}
	for i := range b.Command {
		if a.Command[i] != b.Command[i] {
			return false
		}
	}
	for i := range b.Args {
		if a.Args[i] != b.Args[i] {
			return false
		}
	}
	return a.Resources.Requests.Cpu().Cmp(*b.Resources.Requests.Cpu()) == 0 && a.Resources.Requests.Memory().Cmp(*b.Resources.Requests.Memory()) == 0 &&
		a.Resources.Limits.Cpu().Cmp(*b.Resources.Limits.Cpu()) == 0 && a.Resources.Limits.Memory().Cmp(*b.Resources.Limits.Memory()) == 0
}

func mapsSubset(want, cur map[string]string) bool {
	for k, v := range want {
		if cur[k] != v {
			return false
		}
	}
	return true
}

func ownedBy(refs []metav1.OwnerReference, uid types.UID) bool {
	for _, r := range refs {
		if r.UID == uid {
			return true
		}
	}
	return false
}

func (e Executor) upsertService(ctx context.Context, cr *v1alpha1.PgBouncerAurora, want *corev1.Service) error {
	want.OwnerReferences = []metav1.OwnerReference{OwnerRef(cr)}
	cur := &corev1.Service{}
	err := e.Client.Get(ctx, client.ObjectKeyFromObject(want), cur)
	if apierrors.IsNotFound(err) {
		return e.Client.Create(ctx, want)
	}
	if err != nil {
		return err
	}
	if !ownedBy(cur.OwnerReferences, cr.UID) {
		return fmt.Errorf("service %s exists but is not owned by this CR", want.Name)
	}
	same := mapsSubset(want.Labels, cur.Labels) && mapsSubset(want.Annotations, cur.Annotations) && cur.Spec.Type == want.Spec.Type &&
		len(cur.Spec.Ports) == 1 && cur.Spec.Ports[0].Port == want.Spec.Ports[0].Port && cur.Spec.Ports[0].TargetPort == want.Spec.Ports[0].TargetPort &&
		mapsSubset(want.Spec.Selector, cur.Spec.Selector) && cur.Spec.ExternalTrafficPolicy == want.Spec.ExternalTrafficPolicy
	if same {
		return nil
	}
	// ClusterIP 등 서버 할당 값은 보존한다.
	want.Spec.ClusterIP, want.Spec.ClusterIPs = cur.Spec.ClusterIP, cur.Spec.ClusterIPs
	if want.Spec.Ports[0].NodePort == 0 && len(cur.Spec.Ports) == 1 {
		want.Spec.Ports[0].NodePort = cur.Spec.Ports[0].NodePort
	}
	cur.Labels, cur.Annotations, cur.Spec = want.Labels, want.Annotations, want.Spec
	return e.Client.Update(ctx, cur)
}

func (e Executor) upsertPDB(ctx context.Context, cr *v1alpha1.PgBouncerAurora, role control.Role, want *policyv1.PodDisruptionBudget) error {
	key := types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr.Name, role)}
	cur := &policyv1.PodDisruptionBudget{}
	err := e.Client.Get(ctx, key, cur)
	if want == nil {
		if err == nil && ownedBy(cur.OwnerReferences, cr.UID) {
			return client.IgnoreNotFound(e.Client.Delete(ctx, cur))
		}
		return client.IgnoreNotFound(err)
	}
	want.OwnerReferences = []metav1.OwnerReference{OwnerRef(cr)}
	if apierrors.IsNotFound(err) {
		return e.Client.Create(ctx, want)
	}
	if err != nil {
		return err
	}
	if !ownedBy(cur.OwnerReferences, cr.UID) {
		return fmt.Errorf("pdb %s exists but is not owned by this CR", want.Name)
	}
	cur.Labels, cur.Spec = want.Labels, want.Spec
	return e.Client.Update(ctx, cur)
}

// patchAgentImage 는 AgentCutoverOnly 에서 image 만 바꾼다(workload 일반 수렴 없이).
func (e Executor) patchAgentImage(ctx context.Context, cr *v1alpha1.PgBouncerAurora, role control.Role, image string) error {
	dp := &appsv1.Deployment{}
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: RoleName(cr.Name, role)}, dp); err != nil {
		return err
	}
	if !ownedBy(dp.OwnerReferences, cr.UID) {
		return fmt.Errorf("deployment %s exists but is not owned by this CR", dp.Name)
	}
	changed := false
	var initC, agentC *corev1.Container
	for i := range dp.Spec.Template.Spec.Containers {
		c := &dp.Spec.Template.Spec.Containers[i]
		if c.Name == contract.ContainerAgent {
			agentC = c
			if c.Image != image {
				c.Image, changed = image, true
			}
		}
	}
	for i := range dp.Spec.Template.Spec.InitContainers {
		c := &dp.Spec.Template.Spec.InitContainers[i]
		if c.Name == contract.ContainerAgentInit {
			initC = c
			if c.Image != image {
				c.Image, changed = image, true
			}
		}
	}
	if !changed {
		return nil
	}
	if initC == nil || agentC == nil {
		return fmt.Errorf("deployment %s: agent containers missing; workload convergence must run first", dp.Name)
	}
	if dp.Spec.Template.Annotations == nil {
		dp.Spec.Template.Annotations = map[string]string{}
	}
	dp.Spec.Template.Annotations[AnnotationAgentHash] = agentConfigHash(*initC, *agentC)
	return e.Client.Update(ctx, dp)
}

// writeKey 는 역할 ConfigMap 의 한 Contract key 를 쓴다. 다른 key 는 보존한다. overwrite=false 면 이미 있는 key 를 건드리지 않는다(cutover 추가).
func (e Executor) writeKey(ctx context.Context, cr *v1alpha1.PgBouncerAurora, role control.Role, d contract.Desired, cm *corev1.ConfigMap, overwrite bool) error {
	b, err := contract.Encode(d)
	if err != nil {
		return err
	}
	key := contract.Key(d.ContractVersion)
	now := e.Clock.Now().UTC().Format(time.RFC3339Nano)
	if cm == nil {
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: contract.ConfigMapName(cr.Name, contract.Role(role)), Namespace: cr.Namespace,
			Labels: Labels(cr.Name, role), OwnerReferences: []metav1.OwnerReference{OwnerRef(cr)},
			Annotations: map[string]string{PublishedAtAnnotation(key): now, SHAAnnotation(key): SHA(b)}},
			Data: map[string]string{key: string(b)}}
		return e.Client.Create(ctx, cm)
	}
	if !ownedBy(cm.OwnerReferences, cr.UID) {
		return fmt.Errorf("configmap %s exists but is not owned by this CR", cm.Name)
	}
	if _, exists := cm.Data[key]; exists && !overwrite {
		return nil
	}
	obj := cm.DeepCopy()
	if obj.Data == nil {
		obj.Data = map[string]string{}
	}
	if obj.Annotations == nil {
		obj.Annotations = map[string]string{}
	}
	obj.Data[key] = string(b)
	obj.Annotations[PublishedAtAnnotation(key)] = now
	obj.Annotations[SHAAnnotation(key)] = SHA(b)
	return e.Client.Update(ctx, obj)
}

// removeOldKeys 는 현행 Contract key 가 아닌 data key 를 지운다. 객체 삭제가 아니라 patch 다.
func (e Executor) removeOldKeys(ctx context.Context, cr *v1alpha1.PgBouncerAurora, role control.Role) error {
	cm := &corev1.ConfigMap{}
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: contract.ConfigMapName(cr.Name, contract.Role(role))}, cm); err != nil {
		return client.IgnoreNotFound(err)
	}
	changed := false
	for k := range cm.Data {
		if k != contract.CurrentKey {
			delete(cm.Data, k)
			delete(cm.Annotations, PublishedAtAnnotation(k))
			delete(cm.Annotations, SHAAnnotation(k))
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return e.Client.Update(ctx, cm)
}

// reclaimPod 는 실제 Pod UID 가 같을 때만 지운다. 이미 없거나 UID 가 다르면 아무것도 하지 않는다.
func (e Executor) reclaimPod(ctx context.Context, namespace string, ref control.PodRef) error {
	pod := &corev1.Pod{}
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.Name}, pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	if string(pod.UID) != ref.UID {
		return nil
	}
	return client.IgnoreNotFound(e.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}))
}
