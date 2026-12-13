// §5.14 · internal/agent · Kubernetes 경계: 역할 ConfigMap watch, 자기 Pod annotation
//
// Agent 권한은 configmaps get·watch, pods get·patch 뿐이다(1차 RBAC). Secret API 는 부르지 않는다.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	toolswatch "k8s.io/client-go/tools/watch"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Kube 는 Agent 가 Kubernetes 에서 하는 전부다. 테스트가 바꿔 끼운다.
type Kube interface {
	// WatchConfigMap 은 ConfigMap 의 data 가 바뀔 때마다 onData 를 부른다(없으면 nil). 끊기면 다시 잇는다. ctx 가 끝나면 돌아온다.
	WatchConfigMap(ctx context.Context, namespace, name string, onData func(data map[string]string)) error
	GetPodAnnotations(ctx context.Context, namespace, name string) (map[string]string, error)
	PatchPodAnnotations(ctx context.Context, namespace, name string, ann map[string]string) error
}

// ClientKube 는 client-go 구현이다.
type ClientKube struct{ Client kubernetes.Interface }

func (k ClientKube) WatchConfigMap(ctx context.Context, namespace, name string, onData func(map[string]string)) error {
	cms := k.Client.CoreV1().ConfigMaps(namespace)
	selector := fields.OneTermEqualSelector("metadata.name", name).String()
	for {
		// 첫 상태는 get 으로. 없으면 nil 로 알리고(미게시), 생길 때까지 watch 한다. get 을 반복하지 않는다(RBAC: get·watch).
		cm, err := cms.Get(ctx, name, metav1.GetOptions{})
		rv := ""
		switch {
		case apierrors.IsNotFound(err):
			onData(nil)
			rv, err = k.awaitConfigMap(ctx, namespace, selector, onData)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				time.Sleep(time.Second)
				continue
			}
		case err != nil:
			if ctx.Err() != nil {
				return nil
			}
			time.Sleep(time.Second)
			continue
		default:
			rv = cm.ResourceVersion
			onData(cm.Data)
		}
		// RetryWatcher 는 "" · "0" resourceVersion 을 받지 않는다. 위에서 실제 RV 를 얻은 뒤에만 들어온다.
		rw, err := toolswatch.NewRetryWatcherWithContext(ctx, rv, &listWatch{k: k, namespace: namespace, selector: selector})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			time.Sleep(time.Second)
			continue
		}
	events:
		for {
			select {
			case <-ctx.Done():
				rw.Stop()
				return nil
			case ev, ok := <-rw.ResultChan():
				if !ok {
					break events
				}
				switch ev.Type {
				case watch.Added, watch.Modified:
					if cm, ok := ev.Object.(*corev1.ConfigMap); ok {
						onData(cm.Data)
					}
				case watch.Deleted:
					onData(nil)
				case watch.Error:
					break events
				}
			}
		}
		rw.Stop()
	}
}

// awaitConfigMap 은 ConfigMap 이 아직 없을 때 생길 때까지 watch 한다. 처음 본 객체의 data 를 알리고 그 resourceVersion 을 돌려준다.
// RV 없이 시작한 watch 는 현재 객체를 ADDED 로 먼저 보낸 뒤 이후 변화를 보내므로 생성 순간을 놓치지 않는다.
func (k ClientKube) awaitConfigMap(ctx context.Context, namespace, selector string, onData func(map[string]string)) (string, error) {
	w, err := k.Client.CoreV1().ConfigMaps(namespace).Watch(ctx, metav1.ListOptions{FieldSelector: selector})
	if err != nil {
		return "", err
	}
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case ev, ok := <-w.ResultChan():
			if !ok {
				return "", errors.New("watch closed before the ConfigMap appeared")
			}
			if ev.Type == watch.Added || ev.Type == watch.Modified {
				if cm, ok := ev.Object.(*corev1.ConfigMap); ok {
					onData(cm.Data)
					return cm.ResourceVersion, nil
				}
			}
			if ev.Type == watch.Error {
				return "", errors.New("watch error before the ConfigMap appeared")
			}
		}
	}
}

type listWatch struct {
	k         ClientKube
	namespace string
	selector  string
}

func (l *listWatch) WatchWithContext(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	opts.FieldSelector = l.selector
	return l.k.Client.CoreV1().ConfigMaps(l.namespace).Watch(ctx, opts)
}

func (k ClientKube) GetPodAnnotations(ctx context.Context, namespace, name string) (map[string]string, error) {
	p, err := k.Client.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	return p.Annotations, nil
}

func (k ClientKube) PatchPodAnnotations(ctx context.Context, namespace, name string, ann map[string]string) error {
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": ann}})
	if err != nil {
		return err
	}
	_, err = k.Client.CoreV1().Pods(namespace).Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{})
	return err
}

// podStore 는 Kube 위에 Ack·표시 annotation 을 얹는다.
type podStore struct {
	k         Kube
	namespace string
	name      string
}

func (s podStore) Load(ctx context.Context) (contract.Ack, bool, error) {
	ann, err := s.k.GetPodAnnotations(ctx, s.namespace, s.name)
	if err != nil {
		return contract.Ack{}, false, err
	}
	raw, ok := ann[contract.AnnotationAck]
	if !ok || raw == "" {
		return contract.Ack{}, false, nil
	}
	ack, err := contract.DecodeAck(raw)
	if err != nil {
		// 다른 버전·깨진 Ack 는 이 바이너리의 Ack 가 아니다. 새 Pod 처럼 시작한다(Manager 가 version·broken 으로 본다).
		return contract.Ack{}, false, nil
	}
	return ack, true, nil
}

func (s podStore) Store(ctx context.Context, ack contract.Ack) error {
	v, err := contract.EncodeAck(ack)
	if err != nil {
		return err
	}
	return s.k.PatchPodAnnotations(ctx, s.namespace, s.name, map[string]string{contract.AnnotationAck: v})
}

func (s podStore) StoreDisplay(ctx context.Context, state, stats string) error {
	return s.k.PatchPodAnnotations(ctx, s.namespace, s.name, map[string]string{contract.AnnotationState: state, contract.AnnotationStats: stats})
}
