package apply

import (
	"context"
	"errors"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// convergeGroups 는 Effects 1번이다. 키 정렬한 reader 그룹 → writer, 그룹 안은 Deployment → Service → PDB.
func (e Executor) convergeGroups(ctx context.Context, in RenderInput, d control.Decision) error {
	for _, g := range control.CutoverOrder(control.SortedGroups(in.Groups)) {
		exists, err := e.upsertDeployment(ctx, in, g, d.AgentImage[g], d.HoldGroupCreate)
		if err != nil {
			return fmt.Errorf("group %s deployment: %w", g, err)
		}
		// 새 그룹을 만들지 않은 tick 에는 그 그룹의 Service·PDB 도 만들지 않는다. 다른 그룹의 수렴은 계속한다.
		if !exists {
			continue
		}
		if svc := Service(in, g); svc != nil {
			if err := e.upsertService(ctx, in.CR, svc); err != nil {
				return fmt.Errorf("group %s service: %w", g, err)
			}
		}
		if err := e.upsertPDB(ctx, in, g); err != nil {
			return fmt.Errorf("group %s pdb: %w", g, err)
		}
	}
	return nil
}

// convergeReaderService 는 Effects 2번이다. 편입 그룹이 없으면 기존 대표 Service 를 지운다.
func (e Executor) convergeReaderService(ctx context.Context, in RenderInput) error {
	if want := ReaderService(in); want != nil {
		return e.upsertService(ctx, in.CR, want)
	}
	readers := 0
	for g := range in.Groups {
		if g.Role == control.RoleReader {
			readers++
		}
	}
	var cur corev1.Service
	key := client.ObjectKey{Namespace: in.CR.Namespace, Name: control.GroupName(in.CR.Name, defaultReaderGroup)}
	if err := e.Client.Get(ctx, key, &cur); err != nil {
		return client.IgnoreNotFound(err)
	}
	if readers > 0 && e.Recorder != nil {
		// reader 그룹이 있는데 편입이 하나도 없다. Service 가 조용히 사라지면 사용자가 알 방법이 없다.
		e.Recorder.Eventf(in.CR, corev1.EventTypeWarning, "ReaderServiceRemoved",
			"no reader group is enrolled in the representative reader Service; deleting %s", key.Name)
	}
	if !ownedBy(&cur, in.CR) {
		return fmt.Errorf("service %s is not owned by %s", key, in.CR.UID)
	}
	return client.IgnoreNotFound(e.Client.Delete(ctx, &cur, client.Preconditions{UID: &cur.UID}))
}

// upsertDeployment 는 읽고 → 소유자 확인 → 비교 → 다르면 쓴다. 허가된 image 가 없으면 현재 Agent image 를 잇는다.
// exists 는 이 호출 뒤 Deployment 가 있는지다.
// 새 그룹은 보류 중(hold)이거나 승인된 image 가 없으면 만들지 않는다 — 이유는 control 이 Gate.Reasons 에 남긴다(§5.12, D-54·D-97).
func (e Executor) upsertDeployment(ctx context.Context, in RenderInput, g control.PgBouncerGroup, image string, hold bool) (exists bool, err error) {
	var cur appsv1.Deployment
	key := client.ObjectKey{Namespace: in.CR.Namespace, Name: control.GroupName(in.CR.Name, g)}
	err = e.Client.Get(ctx, key, &cur)
	switch {
	case apierrors.IsNotFound(err):
		if hold || image == "" {
			return false, nil
		}
		want := Deployment(in, g, image)
		want.OwnerReferences = []metav1.OwnerReference{OwnerRef(in.CR)}
		return true, e.Client.Create(ctx, want)
	case err != nil:
		return false, err
	}
	if !ownedBy(&cur, in.CR) {
		return true, fmt.Errorf("deployment %s is not owned by %s", key, in.CR.UID)
	}
	var want *appsv1.Deployment
	if image != "" {
		want = Deployment(in, g, image)
	} else {
		cur := currentAgentImage(&cur)
		if cur == "" {
			return true, errors.New("current deployment has no agent container and no image is approved")
		}
		want = Deployment(in, g, cur)
	}
	if deploymentEqual(&cur, want) {
		return true, nil
	}
	next := cur.DeepCopy()
	mergeInto(&next.ObjectMeta, &want.ObjectMeta)
	next.Spec.Replicas = want.Spec.Replicas
	next.Spec.Strategy = want.Spec.Strategy
	mergeInto(&next.Spec.Template.ObjectMeta, &want.Spec.Template.ObjectMeta)
	ps, ws := &next.Spec.Template.Spec, &want.Spec.Template.Spec
	ps.ServiceAccountName = ws.ServiceAccountName
	ps.TerminationGracePeriodSeconds = ws.TerminationGracePeriodSeconds
	ps.NodeSelector = ws.NodeSelector
	ps.Affinity = ws.Affinity
	ps.Tolerations = ws.Tolerations
	ps.InitContainers = ws.InitContainers
	ps.Containers = ws.Containers
	ps.Volumes = ws.Volumes
	return true, e.Client.Update(ctx, next)
}

// currentAgentImage 는 이름이 agent 인 container 의 image 다. index 로 찾지 않는다(D-43).
func currentAgentImage(d *appsv1.Deployment) string {
	for _, c := range d.Spec.Template.Spec.Containers {
		if c.Name == contract.ContainerAgent {
			return c.Image
		}
	}
	return ""
}

// mergeInto 는 want 의 label·annotation 을 cur 에 더한다. 남이 붙인 key 는 지우지 않는다.
func mergeInto(cur, want *metav1.ObjectMeta) {
	if len(want.Labels) > 0 && cur.Labels == nil {
		cur.Labels = map[string]string{}
	}
	for k, v := range want.Labels {
		cur.Labels[k] = v
	}
	if len(want.Annotations) > 0 && cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	for k, v := range want.Annotations {
		cur.Annotations[k] = v
	}
}

func subset(want, cur map[string]string) bool {
	for k, v := range want {
		if c, ok := cur[k]; !ok || c != v {
			return false
		}
	}
	return true
}

// deploymentEqual 은 우리가 렌더한 field 전체를 본다(§5.12 비교와 patch).
func deploymentEqual(cur, want *appsv1.Deployment) bool {
	if !subset(want.Labels, cur.Labels) || !subset(want.Annotations, cur.Annotations) {
		return false
	}
	ct, wt := &cur.Spec.Template, &want.Spec.Template
	if !subset(wt.Labels, ct.Labels) || !subset(wt.Annotations, ct.Annotations) {
		return false
	}
	if cur.Spec.Replicas == nil || want.Spec.Replicas == nil || *cur.Spec.Replicas != *want.Spec.Replicas {
		return false
	}
	if !equality.Semantic.DeepEqual(cur.Spec.Strategy, want.Spec.Strategy) {
		return false
	}
	cs, ws := &ct.Spec, &wt.Spec
	if cs.ServiceAccountName != ws.ServiceAccountName ||
		!equality.Semantic.DeepEqual(cs.TerminationGracePeriodSeconds, ws.TerminationGracePeriodSeconds) ||
		!subset(ws.NodeSelector, cs.NodeSelector) ||
		!equality.Semantic.DeepEqual(cs.Affinity, ws.Affinity) ||
		!equality.Semantic.DeepEqual(cs.Tolerations, ws.Tolerations) {
		return false
	}
	if len(cs.InitContainers) != len(ws.InitContainers) || len(cs.Containers) != len(ws.Containers) || len(cs.Volumes) != len(ws.Volumes) {
		return false
	}
	for i := range ws.InitContainers {
		if !containerEqual(&cs.InitContainers[i], &ws.InitContainers[i]) {
			return false
		}
	}
	for i := range ws.Containers {
		if !containerEqual(&cs.Containers[i], &ws.Containers[i]) {
			return false
		}
	}
	for i := range ws.Volumes {
		if cs.Volumes[i].Name != ws.Volumes[i].Name || !equality.Semantic.DeepDerivative(ws.Volumes[i].VolumeSource, cs.Volumes[i].VolumeSource) {
			return false
		}
	}
	return true
}

// containerEqual 은 API server 기본값(terminationMessagePath 등)을 보지 않고 우리가 적은 field 만 견준다.
func containerEqual(a, b *corev1.Container) bool {
	// want(b)가 정한 field 는 모두 같아야 하고, want 가 비운 field 는 API server 기본값을 인정한다(DeepDerivative).
	// container 전체를 보므로 securityContext·envFrom·lifecycle 같은 사용자 field 의 변경도 수렴한다.
	// 목록 길이는 따로 본다 — DeepDerivative 는 want 의 빈 slice 를 "모름" 으로 건너뛴다.
	if len(a.Ports) != len(b.Ports) || len(a.Env) != len(b.Env) || len(a.VolumeMounts) != len(b.VolumeMounts) || len(a.EnvFrom) != len(b.EnvFrom) {
		return false
	}
	// probe 는 지운 경우도 수렴해야 하므로 따로 본다(readiness 기본값을 렌더가 늘 채운다).
	// DeepDerivative 는 want 의 int 0 을 "모름" 으로 건너뛰지 않으므로, API server 가 int 기본값을 채우는 probe 는
	// 떼어 내고 probeEqual 로 따로 본다.
	wb, ab := *b, *a
	wb.LivenessProbe, wb.ReadinessProbe, wb.StartupProbe = nil, nil, nil
	ab.LivenessProbe, ab.ReadinessProbe, ab.StartupProbe = nil, nil, nil
	return equality.Semantic.DeepDerivative(wb, ab) &&
		probeEqual(a.LivenessProbe, b.LivenessProbe) && probeEqual(a.ReadinessProbe, b.ReadinessProbe) && probeEqual(a.StartupProbe, b.StartupProbe)
}

// probeEqual 은 API server 가 채우는 probe 기본값(timeout·success·failure threshold)을 want 가 비워 둔 자리에서는 보지 않는다.
func probeEqual(cur, want *corev1.Probe) bool {
	if want == nil || cur == nil {
		return want == nil && cur == nil
	}
	c := cur.DeepCopy()
	if want.TimeoutSeconds == 0 {
		c.TimeoutSeconds = 0
	}
	if want.SuccessThreshold == 0 {
		c.SuccessThreshold = 0
	}
	if want.FailureThreshold == 0 {
		c.FailureThreshold = 0
	}
	if want.PeriodSeconds == 0 {
		c.PeriodSeconds = 0
	}
	return equality.Semantic.DeepEqual(c, want)
}

// upsertService 는 서버가 할당한 값을 비교보다 먼저 want 로 옮겨 보존한다.
func (e Executor) upsertService(ctx context.Context, cr *v1alpha1.PgBouncerAurora, want *corev1.Service) error {
	var cur corev1.Service
	err := e.Client.Get(ctx, client.ObjectKeyFromObject(want), &cur)
	switch {
	case apierrors.IsNotFound(err):
		want.OwnerReferences = []metav1.OwnerReference{OwnerRef(cr)}
		return e.Client.Create(ctx, want)
	case err != nil:
		return err
	}
	if !ownedBy(&cur, cr) {
		return fmt.Errorf("service %s is not owned by %s", client.ObjectKeyFromObject(want), cr.UID)
	}
	w := want.Spec
	w.ClusterIP, w.ClusterIPs = cur.Spec.ClusterIP, cur.Spec.ClusterIPs
	w.IPFamilies, w.IPFamilyPolicy = cur.Spec.IPFamilies, cur.Spec.IPFamilyPolicy
	if w.Ports[0].NodePort == 0 && len(cur.Spec.Ports) == 1 {
		w.Ports[0].NodePort = cur.Spec.Ports[0].NodePort
	}
	if w.HealthCheckNodePort == 0 {
		w.HealthCheckNodePort = cur.Spec.HealthCheckNodePort
	}
	want.Spec = w
	if serviceEqual(&cur, want) {
		return nil
	}
	next := cur.DeepCopy()
	mergeInto(&next.ObjectMeta, &want.ObjectMeta)
	next.Spec = want.Spec
	return e.Client.Update(ctx, next)
}

func serviceEqual(cur, want *corev1.Service) bool {
	c, w := &cur.Spec, &want.Spec
	if !subset(want.Labels, cur.Labels) || !subset(want.Annotations, cur.Annotations) ||
		c.Type != w.Type || !subset(w.Selector, c.Selector) || len(c.Selector) != len(w.Selector) || len(c.Ports) != 1 {
		return false
	}
	cp, wp := c.Ports[0], w.Ports[0]
	if cp.Name != wp.Name || cp.Port != wp.Port || cp.TargetPort != wp.TargetPort || cp.Protocol != wp.Protocol || cp.NodePort != wp.NodePort {
		return false
	}
	// 기본값은 렌더가 명시했다(defaultServiceSpec). 그래서 정확히 견준다 — CR 에서 지운 값도 기본값으로 수렴한다.
	// 할당값(nodePort·healthCheckNodePort)은 렌더가 비면 서버 값을 잇는다(upsertService).
	return c.ExternalTrafficPolicy == w.ExternalTrafficPolicy &&
		equality.Semantic.DeepEqual(c.InternalTrafficPolicy, w.InternalTrafficPolicy) &&
		c.SessionAffinity == w.SessionAffinity &&
		(w.SessionAffinityConfig == nil || equality.Semantic.DeepEqual(c.SessionAffinityConfig, w.SessionAffinityConfig)) &&
		c.HealthCheckNodePort == w.HealthCheckNodePort &&
		equality.Semantic.DeepEqual(c.LoadBalancerClass, w.LoadBalancerClass) &&
		equality.Semantic.DeepEqual(c.LoadBalancerSourceRanges, w.LoadBalancerSourceRanges) &&
		equality.Semantic.DeepEqual(c.AllocateLoadBalancerNodePorts, w.AllocateLoadBalancerNodePorts) &&
		equality.Semantic.DeepEqual(c.TrafficDistribution, w.TrafficDistribution)
}

// upsertPDB 는 spec 에서 podDisruptionBudget 이 사라지면 그룹의 PDB 를 지운다.
func (e Executor) upsertPDB(ctx context.Context, in RenderInput, g control.PgBouncerGroup) error {
	want := PDB(in, g)
	var cur policyv1.PodDisruptionBudget
	key := client.ObjectKey{Namespace: in.CR.Namespace, Name: control.GroupName(in.CR.Name, g)}
	err := e.Client.Get(ctx, key, &cur)
	switch {
	case apierrors.IsNotFound(err):
		if want == nil {
			return nil
		}
		want.OwnerReferences = []metav1.OwnerReference{OwnerRef(in.CR)}
		return e.Client.Create(ctx, want)
	case err != nil:
		return err
	}
	if !ownedBy(&cur, in.CR) {
		return fmt.Errorf("pdb %s is not owned by %s", key, in.CR.UID)
	}
	if want == nil {
		return client.IgnoreNotFound(e.Client.Delete(ctx, &cur, client.Preconditions{UID: &cur.UID}))
	}
	if subset(want.Labels, cur.Labels) &&
		equality.Semantic.DeepEqual(cur.Spec.Selector, want.Spec.Selector) &&
		equality.Semantic.DeepEqual(cur.Spec.MinAvailable, want.Spec.MinAvailable) &&
		equality.Semantic.DeepEqual(cur.Spec.MaxUnavailable, want.Spec.MaxUnavailable) &&
		equality.Semantic.DeepEqual(cur.Spec.UnhealthyPodEvictionPolicy, want.Spec.UnhealthyPodEvictionPolicy) {
		return nil
	}
	next := cur.DeepCopy()
	mergeInto(&next.ObjectMeta, &want.ObjectMeta)
	next.Spec = want.Spec
	return e.Client.Update(ctx, next)
}
