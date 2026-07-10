// Package watch delivers desired-state snapshots to the apply loop. The
// production source is a Kubernetes watch on the deployment's one desired
// ConfigMap — the update event itself is the apply trigger, there is no
// polling against the API server. A file-based source exists for running the
// agent against a plain directory in local PoC and development setups.
package watch

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	k8swatch "k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
	"github.com/case-88/pgbouncer-aurora-operator/internal/logging"
)

// ConfigMapSource watches a single named ConfigMap and emits every valid
// desired snapshot it observes.
type ConfigMapSource struct {
	Client    kubernetes.Interface
	Namespace string
	Name      string
	Log       logr.Logger
}

// Run blocks until ctx ends, sending parsed snapshots to out. Snapshots that
// fail contract validation are logged and dropped: a malformed desired state
// must never replace a working PgBouncer config.
func (s *ConfigMapSource) Run(ctx context.Context, out chan contract.DesiredConfigMap) error {
	selector := fields.OneTermEqualSelector("metadata.name", s.Name).String()
	listWatch := &cache.ListWatch{
		ListFunc: func(options metav1.ListOptions) (k8sruntime.Object, error) {
			options.FieldSelector = selector
			return s.Client.CoreV1().ConfigMaps(s.Namespace).List(ctx, options)
		},
		WatchFunc: func(options metav1.ListOptions) (k8swatch.Interface, error) {
			options.FieldSelector = selector
			return s.Client.CoreV1().ConfigMaps(s.Namespace).Watch(ctx, options)
		},
	}
	handle := func(obj interface{}) {
		cm, ok := obj.(*corev1.ConfigMap)
		if !ok {
			return
		}
		desired, err := contract.ParseDesiredConfigMap(cm.Data)
		if err != nil {
			logging.Error(s.Log, logging.Event{
				Summary: "desired configmap rejected",
				Detail:  "the ConfigMap failed contract validation; ignoring it so a malformed desired state cannot overwrite the working config",
				Attrs:   []any{"configmap", cm.Name},
				Err:     err,
			})
			return
		}
		send(ctx, out, desired)
	}
	informer := cache.NewSharedInformer(listWatch, &corev1.ConfigMap{}, 0)
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    handle,
		UpdateFunc: func(_, newObj interface{}) { handle(newObj) },
	}); err != nil {
		return fmt.Errorf("register configmap handler: %w", err)
	}
	informer.Run(ctx.Done())
	return nil
}

// FileSource reads desired state from a directory holding the same two files
// the ConfigMap would carry. It polls mtimes because this path only exists
// for local PoC runs where a Kubernetes API is not available.
type FileSource struct {
	Dir      string
	Interval time.Duration
	Log      logr.Logger
}

// Run blocks until ctx ends, emitting a snapshot at start and whenever either
// file changes.
func (s *FileSource) Run(ctx context.Context, out chan contract.DesiredConfigMap) error {
	interval := s.Interval
	if interval <= 0 {
		interval = 200 * time.Millisecond
	}
	var lastStamp string
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		stamp, data, err := s.read()
		if err != nil {
			logging.Error(s.Log, logging.Event{
				Summary: "desired files read failed",
				Detail:  "failed to read the desired files directory; keeping the current config",
				Attrs:   []any{"dir", s.Dir},
				Err:     err,
			})
		} else if stamp != lastStamp {
			desired, err := contract.ParseDesiredConfigMap(data)
			if err != nil {
				logging.Error(s.Log, logging.Event{
					Summary: "desired files rejected",
					Detail:  "the desired files failed contract validation; keeping the current config",
					Attrs:   []any{"dir", s.Dir},
					Err:     err,
				})
			} else {
				send(ctx, out, desired)
			}
			lastStamp = stamp
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *FileSource) read() (string, map[string]string, error) {
	data := map[string]string{}
	stamp := ""
	for _, key := range []string{contract.DesiredConfigMapPGBouncerINIKey, contract.DesiredConfigMapDesiredKey} {
		path := filepath.Join(s.Dir, key)
		info, err := os.Stat(path)
		if err != nil {
			return "", nil, err
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return "", nil, err
		}
		data[key] = string(content)
		stamp += fmt.Sprintf("%s=%d/%d;", key, info.ModTime().UnixNano(), info.Size())
	}
	return stamp, data, nil
}

// send delivers a snapshot without ever blocking the watch: when the apply
// loop is busy inside a pause window, the oldest undelivered snapshot is
// dropped so the channel always converges on the newest generation. The apply
// loop's own generation guard makes any reordering this causes harmless.
func send(ctx context.Context, out chan contract.DesiredConfigMap, desired contract.DesiredConfigMap) {
	for {
		select {
		case <-ctx.Done():
			return
		case out <- desired:
			return
		default:
		}
		select {
		case <-out:
		default:
		}
	}
}
