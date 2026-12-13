package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/case-88/pgbouncer-aurora-operator/api/v1alpha1"
	"github.com/case-88/pgbouncer-aurora-operator/internal/apply"
	"github.com/case-88/pgbouncer-aurora-operator/internal/contract"
)

// Refresher 는 모든 복제본에서 도는 읽기 전용 상태 snapshot 주체다(실행 주체 5).
// 해석하지 않는다 — Ack·Ready·image·Deployment 를 판정하지 않고, Aurora 와 관측 cache 도 읽지 않는다.
type Refresher struct {
	Reader    client.Reader
	Namespace string          // --watch-namespace. 비면 전체
	Names     map[string]bool // --watch-names. nil 이면 전체
	Interval  time.Duration   // --status-refresh-interval
	Clock     Clock

	snap atomic.Pointer[StatusSnapshot] // 완성된 값만 교체한다. 읽는 쪽에 잠금이 없다
}

// StatusSnapshot 은 상태 화면이 읽는 불변 값이다.
type StatusSnapshot struct {
	TakenAt time.Time
	Items   []CRSnapshot
}

// CRSnapshot 은 CR 하나의 metadata·status 와 그 CR 의 Agent Pod annotation 원문이다.
type CRSnapshot struct {
	Namespace string
	Name      string
	UID       string
	Status    v1alpha1.PgBouncerAuroraStatus
	Pods      []PodSnapshot
}

// PodSnapshot 은 Agent 가 남긴 두 annotation 의 원문이다. 해석하지 않는다.
type PodSnapshot struct {
	Name  string
	Role  string
	State string // pgbouncer-aurora.io/state 원문
	Stats string // pgbouncer-aurora.io/stats 원문
}

// NeedLeaderElection 은 항상 false 다. follower 도 상태 화면을 제공한다.
func (r *Refresher) NeedLeaderElection() bool { return false }

// Snapshot 은 마지막으로 완성한 snapshot 이다. 아직 없으면 nil.
func (r *Refresher) Snapshot() *StatusSnapshot { return r.snap.Load() }

// Start 는 Interval 마다 CR 목록과 Agent Pod 목록을 각각 한 번 읽어 snapshot 을 교체한다.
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

// refresh 는 한 주기다. 어느 목록이든 읽지 못하면 이전 snapshot 을 그대로 둔다 — 반쯤 읽은 목록을 화면에 내지 않는다.
func (r *Refresher) refresh(ctx context.Context) {
	var opts []client.ListOption
	if r.Namespace != "" {
		opts = append(opts, client.InNamespace(r.Namespace))
	}
	var crs v1alpha1.PgBouncerAuroraList
	if err := r.Reader.List(ctx, &crs, opts...); err != nil {
		return
	}
	var pods corev1.PodList
	if err := r.Reader.List(ctx, &pods, append(opts, client.HasLabels{apply.LabelCR})...); err != nil {
		return
	}
	byCR := make(map[[2]string][]PodSnapshot)
	for i := range pods.Items {
		p := &pods.Items[i]
		k := [2]string{p.Namespace, p.Labels[apply.LabelCR]}
		byCR[k] = append(byCR[k], PodSnapshot{
			Name: p.Name, Role: p.Labels[apply.LabelRole],
			State: p.Annotations[contract.AnnotationState], Stats: p.Annotations[contract.AnnotationStats],
		})
	}
	snap := &StatusSnapshot{TakenAt: r.Clock.Now(), Items: make([]CRSnapshot, 0, len(crs.Items))}
	for i := range crs.Items {
		cr := &crs.Items[i]
		if r.Names != nil && !r.Names[cr.Name] {
			continue
		}
		ps := byCR[[2]string{cr.Namespace, cr.Name}]
		sort.Slice(ps, func(a, b int) bool { return ps[a].Name < ps[b].Name })
		snap.Items = append(snap.Items, CRSnapshot{
			Namespace: cr.Namespace, Name: cr.Name, UID: string(cr.UID),
			Status: *cr.Status.DeepCopy(), Pods: ps,
		})
	}
	sort.Slice(snap.Items, func(a, b int) bool {
		if snap.Items[a].Namespace != snap.Items[b].Namespace {
			return snap.Items[a].Namespace < snap.Items[b].Namespace
		}
		return snap.Items[a].Name < snap.Items[b].Name
	})
	r.snap.Store(snap)
}

// StatusHandler 는 마지막 snapshot 을 JSON 으로 그대로 낸다. 아직 없으면 503 이다 — 빈 목록을 200 으로 내면
// "CR 이 없다" 와 "아직 읽지 못했다" 가 같아 보인다.
func StatusHandler(r *Refresher) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		snap := r.Snapshot()
		if snap == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"status snapshot not ready"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(snap)
	})
}
