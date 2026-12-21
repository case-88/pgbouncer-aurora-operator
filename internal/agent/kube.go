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

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Kube 는 Agent 가 Kubernetes 에서 하는 전부다. RBAC 로 얻은 권한(configmaps watch, pods get·patch)과 같다.
type Kube interface {
	// WatchConfigMap 은 ctx 가 끝날 때까지 돌아오지 않는다. data 가 바뀔 때마다 onData 를 부르고,
	// ConfigMap 이 없거나 지워졌으면 nil 로 부른다. ctx 종료는 오류가 아니다(nil).
	WatchConfigMap(ctx context.Context, namespace, name string, onData func(data map[string]string)) error
	GetPodAnnotations(ctx context.Context, namespace, pod string) (map[string]string, error)
	PatchPodAnnotations(ctx context.Context, namespace, pod string, set map[string]string) error
}

// ClientKube 는 Kube 의 client-go 구현이다. watch 와 그 밖의 호출이 다른 client 를 쓴다. NewClientKube 로 만든다.
type ClientKube struct {
	// Client 는 Pod annotation 읽기·쓰기에 쓴다. rest.Config.Timeout 이 걸려 있다.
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

// watchRetry 는 watch 종료 뒤 다시 시작하기까지의 간격이다.
const watchRetry = time.Second

// kubeCallTimeout 은 Pod annotation 읽기·쓰기와 watch 초기 동기화의 마감이다.
// 호출마다 ctx 로 건다. Client 의 kubeRequestTimeout 보다 짧아 지금의 호출에서는 이것이 먼저 끝난다.
const kubeCallTimeout = 10 * time.Second

// Get이 반환하는 RV는 마지막 수정 시점이라 이미 만료됐을 수 있다. 연결마다
// 현재 상태와 이후 변경을 한 watch에서 받아, 끊긴 사이의 변경도 반영한다.
func (k ClientKube) WatchConfigMap(ctx context.Context, namespace, name string, onData func(map[string]string)) error {
	opts := metav1.ListOptions{
		FieldSelector:        fields.OneTermEqualSelector("metadata.name", name).String(),
		SendInitialEvents:    new(true),
		ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
		AllowWatchBookmarks:  true,
	}
	lastReason := ""
	for {
		err := k.watchOnce(ctx, namespace, opts, onData)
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

func (k ClientKube) watchOnce(ctx context.Context, namespace string, opts metav1.ListOptions, onData func(map[string]string)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// 초기 목록이 끝난 뒤에는 변경이 없어도 연결을 유지한다.
	timer := time.AfterFunc(kubeCallTimeout, cancel)
	defer timer.Stop()
	w, err := k.Watch.CoreV1().ConfigMaps(namespace).Watch(ctx, opts)
	if err != nil {
		return err
	}
	defer w.Stop()
	var initial map[string]string
	synced := false
	for ev := range w.ResultChan() {
		if ev.Type == watch.Error {
			return apierrors.FromObject(ev.Object)
		}
		cm, ok := ev.Object.(*corev1.ConfigMap)
		if !ok {
			return fmt.Errorf("unexpected configmap watch object %T", ev.Object)
		}
		switch ev.Type {
		case watch.Bookmark:
			// 이름 하나만 구독하므로 초기 ADDED가 없으면 이 시점에 부재가 확정된다.
			if !synced && cm.Annotations[metav1.InitialEventsAnnotationKey] == "true" {
				timer.Stop()
				synced = true
				onData(initial)
				initial = nil
			}
		case watch.Added, watch.Modified:
			if synced {
				onData(cm.Data)
			} else {
				initial = cm.Data
			}
		case watch.Deleted:
			onData(nil) // 게시물 없음. 기존 Ack·파일은 유지한다
		}
	}
	if !synced {
		return fmt.Errorf("configmap watch closed before initial sync")
	}
	return nil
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
