package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Kube 는 Agent 가 Kubernetes 에서 하는 전부다. RBAC 로 얻은 권한(configmaps get·watch, pods get·patch)과 같다.
type Kube interface {
	// WatchConfigMap 은 ctx 가 끝날 때까지 돌아오지 않는다. data 가 바뀔 때마다 onData 를 부르고,
	// ConfigMap 이 없거나 지워졌으면 nil 로 부른다. ctx 종료는 오류가 아니다(nil).
	WatchConfigMap(ctx context.Context, namespace, name string, onData func(data map[string]string)) error
	GetPodAnnotations(ctx context.Context, namespace, pod string) (map[string]string, error)
	PatchPodAnnotations(ctx context.Context, namespace, pod string, set map[string]string) error
}

// ClientKube 는 Kube 의 client-go 구현이다.
type ClientKube struct {
	Client kubernetes.Interface
	// Log 는 watch 를 열지 못한 이유를 남긴다. 같은 이유가 이어지면 한 번만 남긴다 — RBAC 누락 같은 원인이
	// 1초 재시도 속에 조용히 묻히면 init 이 로그 한 줄 없이 Init 에 머문다. nil 이면 남기지 않는다.
	Log Logger
}

// watchRetry 는 Get 실패나 watch 오류 뒤 다시 시작하기까지의 간격이다.
const watchRetry = time.Second

// WatchConfigMap 은 Get 을 한 번 부르고 그다음은 RetryWatcher 로 resourceVersion 부터 잇는다. list 권한을 쓰지 않는다.
func (k ClientKube) WatchConfigMap(ctx context.Context, namespace, name string, onData func(map[string]string)) error {
	cms := k.Client.CoreV1().ConfigMaps(namespace)
	sel := fields.OneTermEqualSelector("metadata.name", name).String()
	watchFrom := func(wctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		opts.FieldSelector = sel
		return cms.Watch(wctx, opts)
	}
	lastReason := ""
	for {
		rv, err := k.start(ctx, namespace, name, sel, onData)
		if err == nil && rv != "" {
			err = k.follow(ctx, rv, watchFrom, onData)
		}
		if ctx.Err() != nil {
			return nil
		}
		reason := ""
		if err != nil {
			reason = err.Error()
		}
		if reason != lastReason && reason != "" && k.Log != nil {
			k.Log.Error("watch group config map; retrying", err, "configMap", name)
		}
		lastReason = reason
		t := time.NewTimer(watchRetry)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C:
		}
	}
}

// start 는 현재 객체와 resourceVersion 을 얻는다. 없으면 onData(nil) 뒤 RV 없이 watch 를 열어 첫 ADDED 를 기다린다.
func (k ClientKube) start(ctx context.Context, namespace, name, sel string, onData func(map[string]string)) (string, error) {
	cms := k.Client.CoreV1().ConfigMaps(namespace)
	cm, err := cms.Get(ctx, name, metav1.GetOptions{})
	if err == nil {
		onData(cm.Data)
		return cm.ResourceVersion, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", err
	}
	onData(nil)
	w, err := cms.Watch(ctx, metav1.ListOptions{FieldSelector: sel})
	if err != nil {
		return "", err
	}
	defer w.Stop()
	for ev := range w.ResultChan() {
		switch ev.Type {
		case watch.Added, watch.Modified:
			if cm, ok := ev.Object.(*corev1.ConfigMap); ok {
				onData(cm.Data)
				return cm.ResourceVersion, nil
			}
		case watch.Error:
			return "", apierrors.FromObject(ev.Object)
		}
	}
	return "", ctx.Err()
}

// follow 는 RetryWatcher 로 rv 부터 변경을 받는다. Error 사건이면 돌아와 처음부터 다시 한다.
func (k ClientKube) follow(ctx context.Context, rv string, watchFrom func(context.Context, metav1.ListOptions) (watch.Interface, error), onData func(map[string]string)) error {
	rw, err := watchtools.NewRetryWatcherWithContext(ctx, rv, &cache.ListWatch{WatchFuncWithContext: watchFrom})
	if err != nil {
		return err
	}
	defer rw.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-rw.ResultChan():
			if !ok {
				return fmt.Errorf("configmap watch closed")
			}
			switch ev.Type {
			case watch.Added, watch.Modified:
				if cm, ok := ev.Object.(*corev1.ConfigMap); ok {
					onData(cm.Data)
				}
			case watch.Deleted:
				onData(nil) // 게시물 없음. 기존 Ack·파일은 유지한다
			case watch.Error:
				return apierrors.FromObject(ev.Object)
			}
		}
	}
}

func (k ClientKube) GetPodAnnotations(ctx context.Context, namespace, pod string) (map[string]string, error) {
	p, err := k.Client.CoreV1().Pods(namespace).Get(ctx, pod, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return p.Annotations, nil
}

// PatchPodAnnotations 는 merge patch 로 지정한 key 만 바꾼다.
func (k ClientKube) PatchPodAnnotations(ctx context.Context, namespace, pod string, set map[string]string) error {
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": set}})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().Pods(namespace).Patch(ctx, pod, k8stypes.MergePatchType, body, metav1.PatchOptions{})
	return err
}

// podStore 는 자기 Pod 의 annotation 위에 AckStore·AnnotationStore 를 얹는다.
type podStore struct {
	k              Kube
	namespace, pod string
}

// Load 는 다른 Contract 이거나 깨진 Ack 를 "이 바이너리의 Ack 가 아님"(ok=false)으로 돌려준다. 읽기 실패만 오류다.
func (s podStore) Load(ctx context.Context) (contract.Ack, bool, error) {
	ann, err := s.k.GetPodAnnotations(ctx, s.namespace, s.pod)
	if err != nil {
		return contract.Ack{}, false, err
	}
	raw, ok := ann[contract.AnnotationAck]
	if !ok {
		return contract.Ack{}, false, nil
	}
	a, err := contract.DecodeAck(raw)
	if err != nil {
		return contract.Ack{}, false, nil
	}
	return a, true, nil
}

func (s podStore) Store(ctx context.Context, a contract.Ack) error {
	raw, err := contract.EncodeAck(a)
	if err != nil {
		return err
	}
	return s.k.PatchPodAnnotations(ctx, s.namespace, s.pod, map[string]string{contract.AnnotationAck: raw})
}

func (s podStore) StoreDisplay(ctx context.Context, state, stats string) error {
	return s.k.PatchPodAnnotations(ctx, s.namespace, s.pod, map[string]string{
		contract.AnnotationState: state,
		contract.AnnotationStats: stats,
	})
}
