// §5.13 · internal/runtime · Kubernetes 사실 읽기
//
// informer cache 에서 역할별 ConfigMap·Deployment·ReplicaSet·Pod 를 읽어 control.KubernetesFacts 로 옮긴다.
// 하나라도 읽지 못하면 nil 을 돌려주고 control 은 gate 를 닫는다(읽기가 불완전한 tick 은 쓰지 않는다).
package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
)

// podTemplateHashLabel 은 Deployment controller 가 ReplicaSet 과 Pod 에 붙이는 revision label 이다.
const podTemplateHashLabel = "pod-template-hash"

// deploymentRevisionAnnotation 은 Deployment controller 가 ReplicaSet 에 붙이는 단조 증가 revision 이다.
const deploymentRevisionAnnotation = "deployment.kubernetes.io/revision"

// readKubernetes 는 역할 두 개의 실제 자원을 한 번 읽는다.
func readKubernetes(ctx context.Context, r client.Reader, cr *v1alpha1.PgBouncerAurora) (*control.KubernetesFacts, error) {
	out := &control.KubernetesFacts{Roles: map[control.Role]control.RoleFacts{}}
	for _, role := range control.Roles {
		rf, err := readRole(ctx, r, cr, role)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", role, err)
		}
		out.Roles[role] = rf
	}
	return out, nil
}

func readRole(ctx context.Context, r client.Reader, cr *v1alpha1.PgBouncerAurora, role control.Role) (control.RoleFacts, error) {
	var rf control.RoleFacts
	name := apply.RoleName(cr.Name, role)

	cm := &corev1.ConfigMap{}
	switch err := r.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: contract.ConfigMapName(cr.Name, contract.Role(role))}, cm); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return rf, err
	default:
		if ownedBy(cm.OwnerReferences, cr.UID) {
			rf.ConfigMap = configMapFacts(cm)
		}
	}

	dp := &appsv1.Deployment{}
	switch err := r.Get(ctx, types.NamespacedName{Namespace: cr.Namespace, Name: name}, dp); {
	case apierrors.IsNotFound(err):
	case err != nil:
		return rf, err
	default:
		if ownedBy(dp.OwnerReferences, cr.UID) {
			df, err := deploymentFacts(ctx, r, dp)
			if err != nil {
				return rf, err
			}
			rf.Deployment = df
		}
	}

	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(cr.Namespace), client.MatchingLabels(apply.SelectorLabels(cr.Name, role))); err != nil {
		return rf, err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.DeletionTimestamp != nil {
			continue
		}
		rf.Pods = append(rf.Pods, podFacts(p))
		if rf.Deployment != nil && imagePullFailing(p) {
			rf.Deployment.ImagePullFailing = true
		}
	}
	return rf, nil
}

func ownedBy(refs []metav1.OwnerReference, uid types.UID) bool {
	for _, ref := range refs {
		if ref.UID == uid {
			return true
		}
	}
	return false
}

// desiredHead 는 Contract 버전과 무관하게 읽을 수 있는 게시물의 머리다. 옛 key 는 이 정도만 해석한다.
type desiredHead struct {
	ContractVersion   int32    `json:"contractVersion"`
	DesiredGeneration int64    `json:"desiredGeneration"`
	BackendHosts      []string `json:"backendHosts"`
	BackendPort       int32    `json:"backendPort"`
	ApplyMode         string   `json:"applyMode"`
	Settings          struct {
		ServerTLSMode string `json:"server_tls_sslmode"`
	} `json:"settings"`
}

func configMapFacts(cm *corev1.ConfigMap) *control.ConfigMapFacts {
	out := &control.ConfigMapFacts{Keys: map[int32]control.PublishedFacts{}}
	for key, raw := range cm.Data {
		var v int32
		if n, err := fmt.Sscanf(key, "desired.v%d.json", &v); err != nil || n != 1 {
			continue
		}
		pf := control.PublishedFacts{}
		if v == contract.Version {
			d, err := contract.Decode([]byte(raw))
			if err != nil {
				pf.Broken = true
			} else {
				pf = control.PublishedFacts{Generation: d.DesiredGeneration, Hosts: d.BackendHosts, Port: d.BackendPort, Mode: control.Mode(d.ApplyMode), ServerTLSMode: d.Settings["server_tls_sslmode"]}
			}
		} else {
			var h desiredHead
			if err := json.Unmarshal([]byte(raw), &h); err != nil || h.ContractVersion != v {
				pf.Broken = true
			} else {
				pf = control.PublishedFacts{Generation: h.DesiredGeneration, Hosts: h.BackendHosts, Port: h.BackendPort, Mode: control.Mode(h.ApplyMode), ServerTLSMode: h.Settings.ServerTLSMode}
			}
		}
		if at := cm.Annotations[apply.PublishedAtAnnotation(key)]; at != "" {
			if t, err := time.Parse(time.RFC3339Nano, at); err == nil {
				pf.PublishedAt = t
			}
		}
		out.Keys[v] = pf
	}
	return out
}

func deploymentFacts(ctx context.Context, r client.Reader, dp *appsv1.Deployment) (*control.DeploymentFacts, error) {
	df := &control.DeploymentFacts{
		UpdatedReplicas: dp.Status.UpdatedReplicas, ReadyReplicas: dp.Status.ReadyReplicas, AvailableReplica: dp.Status.AvailableReplicas,
	}
	if dp.Spec.Replicas != nil {
		df.Replicas = *dp.Spec.Replicas
	}
	for _, c := range dp.Spec.Template.Spec.Containers {
		if c.Name == contract.ContainerAgent {
			df.AgentImage = c.Image
		}
	}
	// 최신 revision 은 Deployment 가 소유한 ReplicaSet 중 revision annotation 이 가장 큰 것이다. 나머지의 desired 합이 옛 revision 잔여다.
	rss := &appsv1.ReplicaSetList{}
	if err := r.List(ctx, rss, client.InNamespace(dp.Namespace), client.MatchingLabels(dp.Spec.Selector.MatchLabels)); err != nil {
		return nil, err
	}
	latest, latestRev := -1, int64(-1)
	for i := range rss.Items {
		rs := &rss.Items[i]
		if !ownedBy(rs.OwnerReferences, dp.UID) {
			continue
		}
		rev, _ := strconv.ParseInt(rs.Annotations[deploymentRevisionAnnotation], 10, 64)
		if rev > latestRev {
			latest, latestRev = i, rev
		}
	}
	for i := range rss.Items {
		rs := &rss.Items[i]
		if !ownedBy(rs.OwnerReferences, dp.UID) {
			continue
		}
		if i == latest {
			df.LatestRevision = rs.Labels[podTemplateHashLabel]
			continue
		}
		if rs.Spec.Replicas != nil {
			df.OldRevisionDesired += *rs.Spec.Replicas
		}
	}
	return df, nil
}

func podFacts(p *corev1.Pod) control.PodFacts {
	pf := control.PodFacts{Name: p.Name, UID: string(p.UID), CreatedAt: p.CreationTimestamp.Time, Revision: p.Labels[podTemplateHashLabel], AckState: control.AckAbsent}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			pf.Ready = true
		}
	}
	for _, c := range p.Spec.Containers {
		if c.Name == contract.ContainerAgent {
			pf.AgentImage = c.Image
		}
	}
	if raw, ok := p.Annotations[contract.AnnotationAck]; ok {
		ack, err := contract.DecodeAck(raw)
		switch {
		case errors.Is(err, contract.ErrVersion):
			pf.AckState = control.AckVersion
		case err != nil:
			pf.AckState = control.AckBroken
		default:
			pf.AckState, pf.AckGeneration, pf.SelfResumed = control.AckOK, ack.AppliedGeneration, ack.SelfResumed
		}
	}
	return pf
}

func imagePullFailing(p *corev1.Pod) bool {
	for _, cs := range append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
		if w := cs.State.Waiting; w != nil && (w.Reason == "ImagePullBackOff" || w.Reason == "ErrImagePull" || w.Reason == "InvalidImageName") {
			return true
		}
	}
	return false
}
