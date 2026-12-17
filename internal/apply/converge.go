package apply

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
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
	if !ownedBy(&cur, in.CR) {
		return fmt.Errorf("service %s is not owned by %s", key, in.CR.UID)
	}
	if err := e.Client.Delete(ctx, &cur, client.Preconditions{UID: &cur.UID}); err != nil {
		return client.IgnoreNotFound(err)
	}
	if readers > 0 && e.Recorder != nil {
		// reader 그룹이 있는데 편입이 하나도 없다. Service 가 조용히 사라지면 사용자가 알 방법이 없다.
		e.Recorder.Eventf(in.CR, corev1.EventTypeWarning, "ReaderServiceRemoved",
			"no reader group is enrolled in the representative reader Service; deleted %s", key.Name)
	}
	return nil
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
	// 대표 Service에서 빠진 그룹에는 편입 label 자체가 없어야 한다.
	if _, enrolled := want.Spec.Template.Labels[LabelReaderService]; !enrolled {
		delete(next.Spec.Template.Labels, LabelReaderService)
	}
	ps, ws := &next.Spec.Template.Spec, &want.Spec.Template.Spec
	ps.ServiceAccountName = ws.ServiceAccountName
	ps.AutomountServiceAccountToken = ws.AutomountServiceAccountToken
	ps.SecurityContext = ws.SecurityContext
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

// mergeInto 는 want 의 label·annotation 을 cur 에 더하고 외부에서 붙인 값은 보존한다.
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
	_, enrolled := ct.Labels[LabelReaderService]
	_, wantEnrolled := wt.Labels[LabelReaderService]
	if enrolled != wantEnrolled || !subset(wt.Labels, ct.Labels) || !subset(wt.Annotations, ct.Annotations) {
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
		!equality.Semantic.DeepEqual(cs.AutomountServiceAccountToken, ws.AutomountServiceAccountToken) ||
		!podSecurityContextEqual(cs.SecurityContext, ws.SecurityContext) ||
		!equality.Semantic.DeepEqual(cs.TerminationGracePeriodSeconds, ws.TerminationGracePeriodSeconds) ||
		!maps.Equal(cs.NodeSelector, ws.NodeSelector) || // 정확 비교. 지운 key 도 수렴한다. nil 과 빈 map 은 같다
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
		if !equality.Semantic.DeepEqual(volumeDefaults(cs.Volumes[i]), volumeDefaults(ws.Volumes[i])) {
			return false
		}
	}
	return true
}

// podSecurityContextEqual 은 API server 가 nil Pod securityContext 를 빈 구조체로 채우는 것(SetDefaults_PodSpec)을
// 감안해 nil 과 빈 값을 같게 본다.
func podSecurityContextEqual(a, b *corev1.PodSecurityContext) bool {
	empty := &corev1.PodSecurityContext{}
	if a == nil {
		a = empty
	}
	if b == nil {
		b = empty
	}
	return equality.Semantic.DeepEqual(a, b)
}

// containerEqual 은 API server 기본값(terminationMessagePath 등)을 보지 않고 우리가 적은 field 만 견준다.
func containerEqual(a, b *corev1.Container) bool {
	// §5.12 "우리가 렌더하는 field 전체" 를 본다. API server 가 채우는 기본값은 양쪽에 같은 규칙으로 채운 뒤
	// container 전체를 Semantic.DeepEqual 로 견준다. 그래서 사용자가 resources·command·securityContext·lifecycle 같은
	// field 를 지운 경우도 "다르다" 가 되어 수렴한다.
	ca, cb := containerDefaults(*a), containerDefaults(*b)
	return equality.Semantic.DeepEqual(ca, cb)
}

// containerDefaults 는 API server 가 Deployment 의 pod template container 에 채우는 기본값(core/v1 SetDefaults_*)을
// 똑같이 채운 사본이다. 기본값을 이미 가진 쪽에는 아무 영향이 없다.
func containerDefaults(c corev1.Container) corev1.Container {
	c = *c.DeepCopy()
	if c.ImagePullPolicy == "" {
		c.ImagePullPolicy = defaultPullPolicy(c.Image)
	}
	if c.TerminationMessagePath == "" {
		c.TerminationMessagePath = corev1.TerminationMessagePathDefault
	}
	if c.TerminationMessagePolicy == "" {
		c.TerminationMessagePolicy = corev1.TerminationMessageReadFile
	}
	for i := range c.Ports {
		if c.Ports[i].Protocol == "" {
			c.Ports[i].Protocol = corev1.ProtocolTCP
		}
	}
	for i := range c.Env {
		if vf := c.Env[i].ValueFrom; vf != nil && vf.FieldRef != nil && vf.FieldRef.APIVersion == "" {
			vf.FieldRef.APIVersion = "v1"
		}
	}
	probeDefaults(c.LivenessProbe)
	probeDefaults(c.ReadinessProbe)
	probeDefaults(c.StartupProbe)
	if c.Lifecycle != nil {
		for _, h := range []*corev1.LifecycleHandler{c.Lifecycle.PostStart, c.Lifecycle.PreStop} {
			if h != nil {
				httpGetDefaults(h.HTTPGet)
			}
		}
	}
	return c
}

// defaultPullPolicy 는 API server 규칙(parsers.ParseImageName)과 같다. tag 가 latest 이거나, tag 도 digest 도 없으면
// Always, 그 밖은 IfNotPresent 다. `repo:latest@sha256:…` 처럼 digest 가 있어도 tag 가 latest 면 Always 다.
func defaultPullPolicy(image string) corev1.PullPolicy {
	name, digest, _ := strings.Cut(image, "@")
	last := name[strings.LastIndexByte(name, '/')+1:]
	tag := ""
	if i := strings.LastIndexByte(last, ':'); i >= 0 {
		tag = last[i+1:]
	}
	if tag == "latest" || (tag == "" && digest == "") {
		return corev1.PullAlways
	}
	return corev1.PullIfNotPresent
}

func probeDefaults(p *corev1.Probe) {
	if p == nil {
		return
	}
	if p.TimeoutSeconds == 0 {
		p.TimeoutSeconds = 1
	}
	if p.PeriodSeconds == 0 {
		p.PeriodSeconds = 10
	}
	if p.SuccessThreshold == 0 {
		p.SuccessThreshold = 1
	}
	if p.FailureThreshold == 0 {
		p.FailureThreshold = 3
	}
	httpGetDefaults(p.HTTPGet)
}

func httpGetDefaults(h *corev1.HTTPGetAction) {
	if h == nil {
		return
	}
	if h.Path == "" {
		h.Path = "/"
	}
	if h.Scheme == "" {
		h.Scheme = corev1.URISchemeHTTP
	}
}

// volumeDefaults 는 API server 가 volume 에 채우는 기본값(core/v1 SetDefaults_*)을 똑같이 채운 사본이다.
func volumeDefaults(v corev1.Volume) corev1.Volume {
	v = *v.DeepCopy()
	if equality.Semantic.DeepEqual(v.VolumeSource, corev1.VolumeSource{}) {
		v.EmptyDir = &corev1.EmptyDirVolumeSource{} // source 를 적지 않은 volume 은 emptyDir 이 된다
	}
	if v.Image != nil && v.Image.PullPolicy == "" {
		v.Image.PullPolicy = defaultPullPolicy(v.Image.Reference)
	}
	if v.Secret != nil && v.Secret.DefaultMode == nil {
		v.Secret.DefaultMode = ptr.To(corev1.SecretVolumeSourceDefaultMode)
	}
	if v.ConfigMap != nil && v.ConfigMap.DefaultMode == nil {
		v.ConfigMap.DefaultMode = ptr.To(corev1.ConfigMapVolumeSourceDefaultMode)
	}
	if v.DownwardAPI != nil {
		if v.DownwardAPI.DefaultMode == nil {
			v.DownwardAPI.DefaultMode = ptr.To(corev1.DownwardAPIVolumeSourceDefaultMode)
		}
		fieldRefDefaults(v.DownwardAPI.Items)
	}
	if v.Projected != nil {
		if v.Projected.DefaultMode == nil {
			v.Projected.DefaultMode = ptr.To(corev1.ProjectedVolumeSourceDefaultMode)
		}
		for i := range v.Projected.Sources {
			src := &v.Projected.Sources[i]
			if src.ServiceAccountToken != nil && src.ServiceAccountToken.ExpirationSeconds == nil {
				src.ServiceAccountToken.ExpirationSeconds = ptr.To[int64](3600)
			}
			if src.DownwardAPI != nil {
				fieldRefDefaults(src.DownwardAPI.Items)
			}
		}
	}
	if v.HostPath != nil && v.HostPath.Type == nil {
		v.HostPath.Type = ptr.To(corev1.HostPathUnset)
	}
	if v.Ephemeral != nil && v.Ephemeral.VolumeClaimTemplate != nil && v.Ephemeral.VolumeClaimTemplate.Spec.VolumeMode == nil {
		v.Ephemeral.VolumeClaimTemplate.Spec.VolumeMode = ptr.To(corev1.PersistentVolumeFilesystem)
	}
	if d := v.AzureDisk; d != nil {
		if d.CachingMode == nil {
			d.CachingMode = ptr.To(corev1.AzureDataDiskCachingReadWrite)
		}
		if d.Kind == nil {
			d.Kind = ptr.To(corev1.AzureSharedBlobDisk)
		}
		if d.FSType == nil {
			d.FSType = ptr.To("ext4")
		}
		if d.ReadOnly == nil {
			d.ReadOnly = ptr.To(false)
		}
	}
	return v
}

func fieldRefDefaults(items []corev1.DownwardAPIVolumeFile) {
	for i := range items {
		if f := items[i].FieldRef; f != nil && f.APIVersion == "" {
			f.APIVersion = "v1"
		}
	}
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
	// loadBalancerClass 는 한 번 정해지면 바꿀 수 없다. CR 이 비워 두었는데 서버나 admission webhook(예: AWS Load
	// Balancer Controller 의 기본 mutating webhook)이 채웠다면 그 값을 잇는다. 잇지 않으면 매 tick nil 로 Update 해
	// 422 로 거부되고, Effects 가 그 자리에서 멈춰 뒤의 게시까지 막힌다. CR 이 다른 값을 적으면 그대로 견주어
	// 거부를 드러낸다 — 바꾸려면 Service 를 다시 만들어야 한다.
	if w.LoadBalancerClass == nil {
		w.LoadBalancerClass = cur.Spec.LoadBalancerClass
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
