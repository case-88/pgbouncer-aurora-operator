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
	"k8s.io/client-go/rest"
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

// ClientKube 는 Kube 의 client-go 구현이다. watch 와 그 밖의 호출이 다른 client 를 쓴다. NewClientKube 로 만든다.
type ClientKube struct {
	// Client 는 watch 가 아닌 호출(ConfigMap Get, Pod annotation 읽기·쓰기)을 보낸다. rest.Config.Timeout 이 걸려 있다.
	Client kubernetes.Interface
	// Watch 는 ConfigMap watch 만 연다. Timeout 이 없다 — rest.Config.Timeout 은 http.Client.Timeout 이 되어 응답 본문
	// 읽기까지 끊으므로(client-go rest.HTTPClientFor), Client 로 watch 하면 watch 가 그 시간마다 끊긴다.
	Watch kubernetes.Interface
	// Log 는 watch 를 열지 못한 이유를 남긴다. 같은 이유가 이어지면 한 번만 남긴다 — RBAC 누락 같은 원인이
	// 1초 재시도 속에 조용히 묻히면 init 이 로그 한 줄 없이 Init 에 머문다. nil 이면 남기지 않는다.
	Log Logger
}

// kubeRequestTimeout 은 Client 의 rest.Config.Timeout(http.Client.Timeout)이다. 지금의 호출은 모두 kubeCallTimeout 을
// ctx 로 걸어 그것이 먼저 끝난다. 마감을 잊은 호출이 생겨도 무한히 서지 않게 하는 바닥이다.
const kubeRequestTimeout = 30 * time.Second

// NewClientKube 는 cfg 를 복사해 두 client 를 만든다. cfg 는 바꾸지 않는다.
func NewClientKube(cfg *rest.Config, log Logger) (ClientKube, error) {
	return newClientKube(cfg, kubeRequestTimeout, log)
}

func newClientKube(cfg *rest.Config, requestTimeout time.Duration, log Logger) (ClientKube, error) {
	callCfg, watchCfg := rest.CopyConfig(cfg), rest.CopyConfig(cfg)
	callCfg.Timeout, watchCfg.Timeout = requestTimeout, 0
	call, err := kubernetes.NewForConfig(callCfg)
	if err != nil {
		return ClientKube{}, err
	}
	w, err := kubernetes.NewForConfig(watchCfg)
	if err != nil {
		return ClientKube{}, err
	}
	return ClientKube{Client: call, Watch: w, Log: log}, nil
}

// watchRetry 는 Get 실패나 watch 오류 뒤 다시 시작하기까지의 간격이다.
const watchRetry = time.Second

// kubeCallTimeout 은 watch 가 아닌 Kubernetes 호출 하나(ConfigMap Get, Pod annotation 읽기·쓰기)의 마감이다.
// 호출마다 ctx 로 건다. Client 의 kubeRequestTimeout 보다 짧아 지금의 호출에서는 이것이 먼저 끝난다.
const kubeCallTimeout = 10 * time.Second

// WatchConfigMap 은 Get 을 한 번 부르고 그다음은 RetryWatcher 로 resourceVersion 부터 잇는다. list 권한을 쓰지 않는다.
// Get 은 Client 로, watch 는 Watch 로 보낸다.
func (k ClientKube) WatchConfigMap(ctx context.Context, namespace, name string, onData func(map[string]string)) error {
	watchCMs := k.Watch.CoreV1().ConfigMaps(namespace)
	sel := fields.OneTermEqualSelector("metadata.name", name).String()
	watchFrom := func(wctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		opts.FieldSelector = sel
		return watchCMs.Watch(wctx, opts)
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
	gctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	cm, err := k.Client.CoreV1().ConfigMaps(namespace).Get(gctx, name, metav1.GetOptions{})
	cancel()
	if err == nil {
		onData(cm.Data)
		return cm.ResourceVersion, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", err
	}
	onData(nil)
	w, err := k.Watch.CoreV1().ConfigMaps(namespace).Watch(ctx, metav1.ListOptions{FieldSelector: sel})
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

// podStore 는 자기 Pod 의 annotation 위에 AckStore·AnnotationStore 를 얹는다. 호출마다 kubeCallTimeout 을 건다 —
// API 가 응답하지 않아도 적용 loop 와 게시 goroutine 이 그 자리에 서지 않는다.
type podStore struct {
	k              Kube
	namespace, pod string
}

// Load 는 다른 Contract 이거나 깨진 Ack 를 "이 바이너리의 Ack 가 아님"(ok=false)으로 돌려준다. 읽기 실패만 오류다.
func (s podStore) Load(ctx context.Context) (contract.Ack, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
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
	return s.patch(ctx, map[string]string{contract.AnnotationAck: raw})
}

func (s podStore) StoreDisplay(ctx context.Context, state, stats string) error {
	return s.patch(ctx, map[string]string{
		contract.AnnotationState: state,
		contract.AnnotationStats: stats,
	})
}

// StoreState 는 state annotation 하나만 쓴다. init container 가 기다리는 사유를 남길 때 쓴다(stats 는 아직 없다).
func (s podStore) StoreState(ctx context.Context, state string) error {
	return s.patch(ctx, map[string]string{contract.AnnotationState: state})
}

func (s podStore) patch(ctx context.Context, set map[string]string) error {
	ctx, cancel := context.WithTimeout(ctx, kubeCallTimeout)
	defer cancel()
	return s.k.PatchPodAnnotations(ctx, s.namespace, s.pod, set)
}
