package runtime

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// readKubernetes 는 API server 에 실제로 남은 것을 그룹별 사실로 모은다. 읽기는 informer cache 다.
// 하나라도 읽지 못하면 nil 을 돌려준다 — "조회하지 못함" 을 "없음" 으로 바꾸지 않는다.
// current가 있으면 이 조회에서 해석한 현행 게시물만 담아 cutover 고정에 쓴다.
func readKubernetes(ctx context.Context, c client.Reader, cr *v1alpha1.PgBouncerAurora, in apply.RenderInput, current map[control.PgBouncerGroup]string) *control.KubernetesFacts {
	facts := &control.KubernetesFacts{Groups: make(map[control.PgBouncerGroup]control.GroupFacts, len(in.Groups))}
	for g, gi := range in.Groups {
		facts.Groups[g] = control.GroupFacts{SpecServerTLSMode: gi.Config.Settings["server_tls_sslmode"]}
	}
	var cms corev1.ConfigMapList
	if err := c.List(ctx, &cms, client.InNamespace(cr.Namespace), client.MatchingLabels{
		apply.LabelName: apply.AppName,
		apply.LabelCR:   cr.Name,
	}); err != nil {
		return nil
	}
	for i := range cms.Items {
		cm := &cms.Items[i]
		g, ok := groupOf(cm.Labels, cm.OwnerReferences, cr)
		// 같은 label·owner 의 사본이 있어도 그룹 이름의 객체 하나만 담는다.
		if !ok || cm.Name != contract.ConfigMapName(cr.Name, g.String()) {
			continue
		}
		gf := facts.Groups[g]
		gf.ConfigMap, gf.SpecSettingsDigest = configMapFacts(cm, in, g)
		if pub := gf.ConfigMap.Current; current != nil && pub != nil && !pub.Broken {
			current[g] = cm.Data[contract.CurrentKey]
		}
		gf.CutoverMatchesCurrent = cutoverMatches(cr, g, cm)
		facts.Groups[g] = gf
	}
	if !readWorkloads(ctx, c, cr, in, facts) {
		return nil
	}
	return facts
}

// readWorkloads 는 그룹별 Deployment·ReplicaSet·Pod 를 사실로 모은다. 하나라도 읽지 못하면 false 다.
func readWorkloads(ctx context.Context, c client.Reader, cr *v1alpha1.PgBouncerAurora, in apply.RenderInput, facts *control.KubernetesFacts) bool {
	sel := client.MatchingLabels{apply.LabelName: apply.AppName, apply.LabelCR: cr.Name}
	var deps appsv1.DeploymentList
	if err := c.List(ctx, &deps, client.InNamespace(cr.Namespace), sel); err != nil {
		return false
	}
	// rsGroup 은 우리 Deployment 가 owner 인 ReplicaSet → 그룹이다. Pod 의 신원은 이 사슬로 확인한다.
	rsGroup := map[types.UID]control.PgBouncerGroup{}
	for i := range deps.Items {
		dep := &deps.Items[i]
		g, ok := groupOf(dep.Labels, dep.OwnerReferences, cr)
		if !ok || dep.Name != control.GroupName(cr.Name, g) {
			continue
		}
		df, ok := deploymentFacts(ctx, c, dep, rsGroup, g)
		if !ok {
			return false
		}
		gf := facts.Groups[g]
		gf.Deployment = df
		if _, inSpec := in.Groups[g]; inSpec {
			// 해시 계산을 다시 쓰지 않는다. 현재 Agent image 로 렌더한 template 의 annotation 을 읽는다.
			gf.SpecAgentConfigHash = apply.Deployment(in, g, df.AgentImage).Spec.Template.Annotations[apply.AnnotationAgentHash]
		}
		facts.Groups[g] = gf
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(cr.Namespace), sel); err != nil {
		return false
	}
	pulling := map[control.PgBouncerGroup]bool{}
	for i := range pods.Items {
		p := &pods.Items[i]
		g, ok := podGroup(p, rsGroup)
		if !ok {
			continue
		}
		gf := facts.Groups[g]
		gf.Pods = append(gf.Pods, podFacts(p))
		facts.Groups[g] = gf
		if imagePullFailing(p) {
			pulling[g] = true
		}
	}
	for g := range pulling {
		if df := facts.Groups[g].Deployment; df != nil {
			df.ImagePullFailing = true
		}
	}
	for g, gf := range facts.Groups {
		sort.Slice(gf.Pods, func(i, j int) bool { return gf.Pods[i].Name < gf.Pods[j].Name })
		facts.Groups[g] = gf
	}
	return true
}

// deploymentFacts 는 Deployment 와 그 ReplicaSet 들의 사실이다. ReplicaSet 은 selector 로 List 하고 owner UID 로 거른다.
func deploymentFacts(ctx context.Context, c client.Reader, dep *appsv1.Deployment, rsGroup map[types.UID]control.PgBouncerGroup, g control.PgBouncerGroup) (*control.DeploymentFacts, bool) {
	df := &control.DeploymentFacts{
		AgentConfigHash:    dep.Spec.Template.Annotations[apply.AnnotationAgentHash],
		UpdatedReplicas:    dep.Status.UpdatedReplicas,
		ReadyReplicas:      dep.Status.ReadyReplicas,
		AvailableReplicas:  dep.Status.AvailableReplicas,
		Generation:         dep.Generation,
		ObservedGeneration: dep.Status.ObservedGeneration,
	}
	if dep.Spec.Replicas != nil {
		df.Replicas = *dep.Spec.Replicas
	}
	for _, ct := range dep.Spec.Template.Spec.Containers {
		if ct.Name == contract.ContainerAgent {
			df.AgentImage = ct.Image
		}
	}
	for _, ct := range dep.Spec.Template.Spec.InitContainers {
		if ct.Name == contract.ContainerAgentInit {
			df.AgentInitImage = ct.Image
		}
	}
	if dep.Spec.Selector == nil {
		return df, true
	}
	var rss appsv1.ReplicaSetList
	if err := c.List(ctx, &rss, client.InNamespace(dep.Namespace), client.MatchingLabels(dep.Spec.Selector.MatchLabels)); err != nil {
		return nil, false
	}
	best, bestRev := -1, int64(-1)
	for i := range rss.Items {
		rs := &rss.Items[i]
		if !ownedByUID(rs.OwnerReferences, dep.UID) {
			continue
		}
		rsGroup[rs.UID] = g
		if rev, err := strconv.ParseInt(rs.Annotations["deployment.kubernetes.io/revision"], 10, 64); err == nil && rev > bestRev {
			best, bestRev = i, rev
		}
	}
	for i := range rss.Items {
		rs := &rss.Items[i]
		if _, ours := rsGroup[rs.UID]; !ours || rsGroup[rs.UID] != g {
			continue
		}
		if i == best {
			df.LatestRevision = rs.Labels[appsv1.DefaultDeploymentUniqueLabelKey]
		} else if rs.Spec.Replicas != nil {
			df.OldRevisionDesired += *rs.Spec.Replicas
		}
	}
	return df, true
}

func ownedByUID(refs []metav1.OwnerReference, uid types.UID) bool {
	for i := range refs {
		if refs[i].UID == uid {
			return true
		}
	}
	return false
}

// podGroup 은 Pod 의 controller ReplicaSet 이 우리 Deployment 의 것일 때만 그 그룹을 돌려준다.
func podGroup(p *corev1.Pod, rsGroup map[types.UID]control.PgBouncerGroup) (control.PgBouncerGroup, bool) {
	for _, r := range p.OwnerReferences {
		if r.Controller != nil && *r.Controller && r.Kind == "ReplicaSet" {
			g, ok := rsGroup[r.UID]
			return g, ok
		}
	}
	return control.PgBouncerGroup{}, false
}

// podFacts 는 삭제 중인 Pod 까지 싣는다. 걸러 내는 일은 control 의 Evidence 가 한다.
func podFacts(p *corev1.Pod) control.PodFacts {
	pf := control.PodFacts{
		Name: p.Name, UID: string(p.UID), CreatedAt: p.CreationTimestamp.Time,
		Deleting:   p.DeletionTimestamp != nil,
		Revision:   p.Labels[appsv1.DefaultDeploymentUniqueLabelKey],
		TrafficOff: p.Labels[apply.LabelTraffic] == "false",
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			pf.Ready = true
		}
	}
	for _, cs := range p.Status.ContainerStatuses {
		if cs.Name == contract.ContainerAgent {
			pf.AgentImage = cs.Image
		}
	}
	if pf.AgentImage == "" {
		for _, c := range p.Spec.Containers {
			if c.Name == contract.ContainerAgent {
				pf.AgentImage = c.Image
			}
		}
	}
	raw, ok := p.Annotations[contract.AnnotationAck]
	switch {
	case !ok:
		pf.AckState = control.AckAbsent
	default:
		a, err := contract.DecodeAck(raw)
		switch {
		case errors.Is(err, contract.ErrVersion):
			pf.AckState = control.AckVersion
		case err != nil:
			pf.AckState = control.AckBroken
		default:
			pf.AckState, pf.AckGeneration, pf.SelfResumed = control.AckOK, a.AppliedGeneration, a.SelfResumed
		}
	}
	return pf
}

// imagePullFailing 은 init·일반 container 중 하나라도 image 를 받지 못해 기다리는지다.
func imagePullFailing(p *corev1.Pod) bool {
	for _, list := range [][]corev1.ContainerStatus{p.Status.InitContainerStatuses, p.Status.ContainerStatuses} {
		for _, cs := range list {
			if w := cs.State.Waiting; w != nil {
				switch w.Reason {
				case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
					return true
				}
			}
		}
	}
	return false
}

// groupOf 는 LabelGroup 값을 그룹으로 되돌리고, ownerReferences 에 이 CR 의 UID 가 있는 객체만 받는다.
func groupOf(labels map[string]string, owners []metav1.OwnerReference, cr *v1alpha1.PgBouncerAurora) (control.PgBouncerGroup, bool) {
	v, ok := labels[apply.LabelGroup]
	if !ok {
		return control.PgBouncerGroup{}, false
	}
	g, err := control.ParseGroup(v)
	if err != nil {
		return control.PgBouncerGroup{}, false
	}
	for i := range owners {
		if owners[i].UID == cr.UID {
			return g, true
		}
	}
	return control.PgBouncerGroup{}, false
}

// configMapFacts 는 현행 key 를 해석하고 옛 key 는 게시 시각만 담는다.
// 두 번째 값은 후보 쪽 요약(SpecSettingsDigest)이다. 현행 key 가 없거나 깨졌으면 빈 문자열이다.
func configMapFacts(cm *corev1.ConfigMap, in apply.RenderInput, g control.PgBouncerGroup) (*control.ConfigMapFacts, string) {
	out := &control.ConfigMapFacts{}
	var specDigest string
	for key, raw := range cm.Data {
		v, ok := contract.ParseKey(key)
		if !ok {
			continue
		}
		at := publishedAt(cm.Annotations[apply.AnnotationPublished+key])
		if v != contract.Version {
			if out.Retained == nil {
				out.Retained = make(map[int32]control.RetainedKeyFacts)
			}
			out.Retained[v] = control.RetainedKeyFacts{PublishedAt: at}
			continue
		}
		d, err := contract.Decode([]byte(raw))
		if err != nil {
			out.Current = &control.PublishedFacts{Broken: true}
			continue
		}
		pub := publicationOf(d)
		out.Current = &control.PublishedFacts{
			Generation:      d.DesiredGeneration,
			Hosts:           pub.Hosts,
			Port:            pub.Port,
			Mode:            pub.Mode,
			ServerTLSMode:   pub.ServerTLSMode,
			SkipReloadAfter: d.SkipReloadAfterGeneration,
			SettingsDigest:  apply.SettingsDigest(d),
			PublishedAt:     at,
		}
		// 후보 쪽 요약은 게시 쪽과 같은 Publication·같은 generation 으로 만든다. spec 에 없는 그룹이면 비운다.
		if cand, err := apply.Desired(in, g, pub, d.DesiredGeneration); err == nil {
			specDigest = apply.SettingsDigest(cand)
		}
	}
	return out, specDigest
}

// publishedAt 은 RFC3339Nano 로 파싱한다. 없거나 깨졌으면 zero — control 은 시각을 모르면 회수를 건너뛴다.
func publishedAt(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// cutoverMatches 는 그룹의 현행 key 가 승인 때 고정한 cutover Desired 와 같은 generation·내용인지다(§5.13 4단계).
// 현재 Contract 가 승인 목표와 같고 두 값을 모두 해석할 수 있을 때만 비교한다. 최신 spec 으로 다시 렌더한 값과 견주지 않는다.
func cutoverMatches(cr *v1alpha1.PgBouncerAurora, g control.PgBouncerGroup, cm *corev1.ConfigMap) bool {
	c := cr.Status.Collect
	if c == nil || c.AgentRollout == nil || c.AgentRollout.TargetContract != contract.Version {
		return false
	}
	fixed, ok := c.AgentRollout.CutoverDesired[g.String()]
	if !ok {
		return false
	}
	raw, ok := cm.Data[contract.CurrentKey]
	if !ok {
		return false
	}
	want, err := contract.Decode([]byte(fixed))
	if err != nil {
		return false
	}
	cur, err := contract.Decode([]byte(raw))
	if err != nil {
		return false
	}
	return cur.DesiredGeneration == want.DesiredGeneration && apply.SameContent(cur, want)
}
