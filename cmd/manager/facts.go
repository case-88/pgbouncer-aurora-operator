package main

import (
	"context"
	"strconv"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/internal/control"
	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// factsTTL 은 ManagerFacts 캐시 수명이다. tick 마다 API 를 네 번 읽지 않는다.
const factsTTL = 10 * time.Second

// managerContainer 는 deploy/manager.yaml 과 함께 지키는 container 이름이다. "첫 container" 로 대신하지 않는다.
const managerContainer = "manager"

// managerFacts 는 자기 Pod 가 목표 Agent image 의 근거가 되는지를 API server 에서 직접 읽는다(§5.15).
// 여러 actor 가 동시에 부르므로 mu 가 캐시를 지킨다.
type managerFacts struct {
	reader    client.Reader
	clock     observation.Clock
	namespace string
	name      string

	mu     sync.Mutex
	at     time.Time
	cached control.ManagerFacts
}

func (f *managerFacts) get(ctx context.Context) control.ManagerFacts {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.clock.Now()
	if !f.at.IsZero() && now.Sub(f.at) < factsTTL {
		return f.cached
	}
	f.cached = f.read(ctx)
	f.at = now
	return f.cached
}

// read 는 근거를 하나라도 읽지 못하면 빈 값을 돌려준다. control 은 그때 Manager image 를 목표로 쓰지 않는다.
func (f *managerFacts) read(ctx context.Context) control.ManagerFacts {
	var pod corev1.Pod
	if err := f.reader.Get(ctx, client.ObjectKey{Namespace: f.namespace, Name: f.name}, &pod); err != nil {
		return control.ManagerFacts{}
	}
	image := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == managerContainer {
			image = cs.Image
		}
	}
	if image == "" {
		for _, c := range pod.Spec.Containers {
			if c.Name == managerContainer {
				image = c.Image
			}
		}
	}
	if image == "" {
		return control.ManagerFacts{}
	}
	ready := false
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	return control.ManagerFacts{Image: image, ReadyLatestLeader: ready && f.latestRevision(ctx, &pod)}
}

// latestRevision 은 자기 ReplicaSet 이 Deployment 의 revision 이 가장 큰 ReplicaSet 인지 본다.
func (f *managerFacts) latestRevision(ctx context.Context, pod *corev1.Pod) bool {
	rsRef := controllerOf(pod.OwnerReferences, "ReplicaSet")
	if rsRef == nil {
		return false
	}
	var rs appsv1.ReplicaSet
	if err := f.reader.Get(ctx, client.ObjectKey{Namespace: f.namespace, Name: rsRef.Name}, &rs); err != nil || rs.UID != rsRef.UID {
		return false
	}
	depRef := controllerOf(rs.OwnerReferences, "Deployment")
	if depRef == nil {
		return false
	}
	var dep appsv1.Deployment
	if err := f.reader.Get(ctx, client.ObjectKey{Namespace: f.namespace, Name: depRef.Name}, &dep); err != nil || dep.UID != depRef.UID {
		return false
	}
	sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return false
	}
	var list appsv1.ReplicaSetList
	if err := f.reader.List(ctx, &list, client.InNamespace(f.namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return false
	}
	var latest types.UID
	best := int64(-1)
	for i := range list.Items {
		r := &list.Items[i]
		if ref := controllerOf(r.OwnerReferences, "Deployment"); ref == nil || ref.UID != dep.UID {
			continue
		}
		n, err := strconv.ParseInt(r.Annotations["deployment.kubernetes.io/revision"], 10, 64)
		if err != nil {
			continue
		}
		if n > best {
			best, latest = n, r.UID
		}
	}
	return latest != "" && latest == rs.UID
}

func controllerOf(refs []metav1.OwnerReference, kind string) *metav1.OwnerReference {
	for i := range refs {
		if refs[i].Kind == kind && refs[i].Controller != nil && *refs[i].Controller {
			return &refs[i]
		}
	}
	return nil
}
