package main

import (
	"context"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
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

// factsReadTimeout 은 근거 읽기(API 직접 Get 3 + List 1) 한 번의 한도다. 넘기면 빈 값이 되고 control 은 Manager image 를
// 목표로 쓰지 않는다. 한도가 없으면 응답하지 않는 API server 하나가 이것을 부르는 모든 CR 의 tick 을 붙잡는다.
const factsReadTimeout = 3 * time.Second

// managerContainer 는 deploy/manager.yaml 과 함께 지키는 container 이름이다. "첫 container" 로 대신하지 않는다.
const managerContainer = "manager"

// managerFacts 는 자기 Pod 가 목표 Agent image 의 근거가 되는지를 API server 에서 직접 읽는다(§5.15).
// 여러 actor 가 동시에 부르므로 mu 가 캐시를 지킨다. mu 는 캐시 값을 읽고 바꿀 때만 잡고, API 읽기 동안에는 잡지 않는다.
// 만료 뒤 동시에 들어온 호출은 flight 로 읽기 하나를 함께 기다린다.
type managerFacts struct {
	reader    client.Reader
	clock     observation.Clock
	namespace string
	name      string
	timeout   time.Duration // 0 이면 factsReadTimeout

	flight singleflight.Group

	mu     sync.Mutex
	at     time.Time
	cached control.ManagerFacts
}

func (f *managerFacts) get(ctx context.Context) control.ManagerFacts {
	if v, ok := f.fresh(); ok {
		return v
	}
	v, _, _ := f.flight.Do("facts", func() (any, error) {
		// 앞선 flight 가 방금 채웠으면 다시 읽지 않는다.
		if v, ok := f.fresh(); ok {
			return v, nil
		}
		timeout := f.timeout
		if timeout == 0 {
			timeout = factsReadTimeout
		}
		rctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		v := f.read(rctx)
		f.mu.Lock()
		f.cached, f.at = v, f.clock.Now()
		f.mu.Unlock()
		return v, nil
	})
	return v.(control.ManagerFacts)
}

// fresh 는 캐시 수명 안의 값이다.
func (f *managerFacts) fresh() (control.ManagerFacts, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.at.IsZero() && f.clock.Now().Sub(f.at) < factsTTL {
		return f.cached, true
	}
	return control.ManagerFacts{}, false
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
	if !ready {
		return control.ManagerFacts{Image: image}
	}
	latest, err := f.latestRevision(ctx, &pod)
	if err != nil {
		return control.ManagerFacts{}
	}
	return control.ManagerFacts{Image: image, ReadyLatestLeader: latest}
}

// latestRevision 은 자기 ReplicaSet 이 Deployment 의 revision 이 가장 큰 ReplicaSet 인지 본다.
// 오류는 근거를 읽지 못했다는 뜻이다. 읽은 결과가 "최신이 아님" 이면 false 와 nil 이다.
func (f *managerFacts) latestRevision(ctx context.Context, pod *corev1.Pod) (bool, error) {
	rsRef := controllerOf(pod.OwnerReferences, "ReplicaSet")
	if rsRef == nil {
		return false, nil
	}
	var rs appsv1.ReplicaSet
	if err := f.reader.Get(ctx, client.ObjectKey{Namespace: f.namespace, Name: rsRef.Name}, &rs); err != nil {
		return false, err
	}
	if rs.UID != rsRef.UID {
		return false, nil
	}
	depRef := controllerOf(rs.OwnerReferences, "Deployment")
	if depRef == nil {
		return false, nil
	}
	var dep appsv1.Deployment
	if err := f.reader.Get(ctx, client.ObjectKey{Namespace: f.namespace, Name: depRef.Name}, &dep); err != nil {
		return false, err
	}
	if dep.UID != depRef.UID {
		return false, nil
	}
	sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return false, err
	}
	var list appsv1.ReplicaSetList
	if err := f.reader.List(ctx, &list, client.InNamespace(f.namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return false, err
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
	return latest != "" && latest == rs.UID, nil
}

func controllerOf(refs []metav1.OwnerReference, kind string) *metav1.OwnerReference {
	for i := range refs {
		if refs[i].Kind == kind && refs[i].Controller != nil && *refs[i].Controller {
			return &refs[i]
		}
	}
	return nil
}
