// §5.13 · internal/runtime · status snapshot refresher(실행 주체 5)
//
// 모든 복제본에서 --status-refresh-interval 마다 informer cache 의 CR 목록과 Agent Pod 목록을 한 번씩 읽어 불변 snapshot 을 만든다.
// Pod 에서는 state·stats annotation 원문만 꺼낸다. Ack·Ready·image·Deployment·Aurora·관측 cache 를 해석하지 않는다(1차).
package runtime

import (
	"context"
	"sort"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// StatusSnapshot 은 상태 화면이 읽는 불변 값이다.
type StatusSnapshot struct {
	TakenAt time.Time
	Items   []CRSnapshot
}

// CRSnapshot 은 CR 하나의 metadata·status 와 Agent Pod annotation 원문이다.
type CRSnapshot struct {
	Namespace  string
	Name       string
	Generation int64
	Status     v1alpha1.PgBouncerAuroraStatus
	Pods       []PodSnapshot
}

// PodSnapshot 은 Agent 가 남긴 두 annotation 의 원문이다. 해석하지 않는다.
type PodSnapshot struct {
	Name  string
	Role  string
	State string
	Stats string
}

// Refresher 는 process-component 수명의 읽기 전용 주체다.
type Refresher struct {
	Reader    client.Reader
	Namespace string // 비면 전체
	Names     map[string]bool
	Interval  time.Duration
	Clock     Clock

	snap atomic.Pointer[StatusSnapshot]
}

// NeedLeaderElection 은 false 다. follower 도 상태 화면을 제공한다.
func (r *Refresher) NeedLeaderElection() bool { return false }

// Snapshot 은 마지막으로 완성한 snapshot 이다. 아직 없으면 nil.
func (r *Refresher) Snapshot() *StatusSnapshot { return r.snap.Load() }

// Start 는 주기 loop 다. ctx 는 process-component 다.
func (r *Refresher) Start(ctx context.Context) error {
	for {
		r.refresh(ctx)
		t := r.Clock.NewTimer(r.Interval)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil
		case <-t.C():
		}
	}
}

func (r *Refresher) refresh(ctx context.Context) {
	crs := &v1alpha1.PgBouncerAuroraList{}
	if err := r.Reader.List(ctx, crs, client.InNamespace(r.Namespace)); err != nil {
		return // 읽지 못한 회차는 직전 snapshot 을 유지한다
	}
	pods := &corev1.PodList{}
	if err := r.Reader.List(ctx, pods, client.InNamespace(r.Namespace), client.HasLabels{apply.LabelCR}); err != nil {
		return
	}
	byCR := map[client.ObjectKey][]PodSnapshot{}
	for i := range pods.Items {
		p := &pods.Items[i]
		k := client.ObjectKey{Namespace: p.Namespace, Name: p.Labels[apply.LabelCR]}
		byCR[k] = append(byCR[k], PodSnapshot{Name: p.Name, Role: p.Labels[apply.LabelRole], State: p.Annotations[contract.AnnotationState], Stats: p.Annotations[contract.AnnotationStats]})
	}
	out := &StatusSnapshot{TakenAt: r.Clock.Now()}
	for i := range crs.Items {
		cr := &crs.Items[i]
		if r.Names != nil && !r.Names[cr.Name] {
			continue
		}
		k := client.ObjectKeyFromObject(cr)
		ps := byCR[k]
		sort.Slice(ps, func(i, j int) bool { return ps[i].Name < ps[j].Name })
		out.Items = append(out.Items, CRSnapshot{Namespace: cr.Namespace, Name: cr.Name, Generation: cr.Generation, Status: *cr.Status.DeepCopy(), Pods: ps})
	}
	sort.Slice(out.Items, func(i, j int) bool {
		if out.Items[i].Namespace != out.Items[j].Namespace {
			return out.Items[i].Namespace < out.Items[j].Namespace
		}
		return out.Items[i].Name < out.Items[j].Name
	})
	r.snap.Store(out)
}
