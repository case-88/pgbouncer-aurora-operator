// §5.8 · internal/observe/rds · 중앙 RDS worker
//
// 리더 전체에 하나. 관리 중인 CR 의 cluster 를 한 회차에 벌크 조회해 CR 별 cache slot 으로 나눈다.
// Register·Unregister·Refresh 는 잠금 안에서 상태와 하한만 바꾸고 wake 를 보낸 뒤 즉시 반환한다. AWS 호출은 Run 하나만 한다.
// 등록 번호(epoch)가 이전 설정으로 시작한 늦은 결과를 막는다.
package rds

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// Clock·Timer·RealClock 은 observation 의 것이다(D-15). observe/pg 와 같은 값을 꽂는다.
type (
	Clock     = observation.Clock
	Timer     = observation.Timer
	RealClock = observation.RealClock
)

// Deployment 는 DescribeBlueGreenDeployments 한 항목의 원본이다. API 어댑터가 만든다.
type Deployment struct {
	Identifier string
	SourceARN  string
	TargetARN  string
	Status     observation.DeploymentStatus
	CreateTime time.Time
	Tasks      []observation.BlueGreenTask
	Relations  []observation.Relation
}

// API 는 RDS 조회 세 종류다. 한 호출이 한 페이지다. marker 가 비면 첫 페이지, 돌려준 next 가 비면 마지막 페이지다.
// db-cluster-id 필터는 식별자와 ARN 을 모두 받는다.
type API interface {
	DescribeDBClusters(ctx context.Context, clusterIDsOrARNs []string, marker string) (clusters []observation.Cluster, next string, err error)
	DescribeDBInstances(ctx context.Context, clusterIDs []string, marker string) (instances []observation.Instance, next string, err error)
	DescribeBlueGreenDeployments(ctx context.Context, sourceARNs []string, marker string) (deployments []Deployment, next string, err error)
}

// Sink 는 CR 별 RDS cache slot 이 만족하는 저장소다(D-11). 성공·실패 회차 모두 Put 한다. slot 이 LatestAttempt·LastSuccess 를 가른다.
type Sink interface {
	Put(cr observation.CRKey, round observation.RDSRound)
}

// Registration 은 CR 하나의 RDS 관측 조건이다. 바뀌면 epoch 가 는다.
type Registration struct {
	Cluster          string
	BlueGreenEnabled bool
}

// Config 는 --rds-api-interval, --rds-api-timeout(페이지 호출 하나), --rds-api-per-second 다.
type Config struct {
	Interval  time.Duration
	Timeout   time.Duration
	PerSecond int
}

type managed struct {
	reg   Registration
	epoch uint64
}

// Worker 는 관리 등록, 당겨진 시각 하한, 회차 실행을 한 수명에서 직렬로 소유한다.
type Worker struct {
	api     API
	sink    Sink
	cfg     Config
	clock   Clock
	limiter *rate.Limiter

	mu          sync.Mutex
	nextEpoch   uint64
	managed     map[observation.CRKey]managed
	wanted      map[observation.CRKey]time.Time
	lastSuccess map[observation.CRKey]time.Time // 그 CR 에 마지막으로 게시한 성공 회차의 StartedAt
	running     *time.Time                      // 진행 중 회차의 StartedAt. 없으면 nil
	failures    int
	retryAt     time.Time
	wake        chan struct{}
}

// New 는 아직 조회하지 않는다. Run 이 첫 회차를 즉시 실행한다.
func New(api API, sink Sink, cfg Config, clock Clock) *Worker {
	return &Worker{
		api: api, sink: sink, cfg: cfg, clock: clock,
		limiter:     rate.NewLimiter(rate.Limit(cfg.PerSecond), 1), // burst 1 = 몰아 쏘지 않는다
		managed:     map[observation.CRKey]managed{},
		wanted:      map[observation.CRKey]time.Time{},
		lastSuccess: map[observation.CRKey]time.Time{},
		wake:        make(chan struct{}, 1),
	}
}

// Register 는 CR 을 관리 대상에 넣고 epoch 를 돌려준다. 같은 등록은 번호를 유지하고, 내용이 바뀌거나 해제 뒤 재등록이면 새 번호다.
// 첫 결과를 다음 주기까지 기다리지 않도록 worker 를 깨운다.
func (w *Worker) Register(cr observation.CRKey, reg Registration) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if m, ok := w.managed[cr]; ok && m.reg == reg {
		return m.epoch
	}
	w.nextEpoch++
	w.managed[cr] = managed{reg: reg, epoch: w.nextEpoch}
	w.signal()
	return w.nextEpoch
}

// Unregister 는 관리 대상에서 뺀다. 진행 중 회차의 이 CR 결과는 게시되지 않는다. 미충족 wanted 도 지운다.
// runtime 은 이것을 cache 삭제보다 먼저 부른다.
func (w *Worker) Unregister(cr observation.CRKey) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.managed, cr)
	delete(w.wanted, cr)
	delete(w.lastSuccess, cr)
}

// Epoch 는 현재 등록 번호다. Snapshot 조립이 cache 결과의 Registration 과 비교한다.
func (w *Worker) Epoch(cr observation.CRKey) (uint64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	m, ok := w.managed[cr]
	return m.epoch, ok
}

// Refresh 는 "after 뒤에 시작한 성공 회차가 필요하다" 다. 결과를 기다리지 않는다.
// 이미 그런 성공이 있으면 아무 일도 하지 않는다. 진행 중 회차가 after 뒤에 시작했으면 하한만 기록한다. 아니면 하한을 기록하고 깨운다.
func (w *Worker) Refresh(cr observation.CRKey, after time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.managed[cr]; !ok {
		return
	}
	if last, ok := w.lastSuccess[cr]; ok && last.After(after) {
		return
	}
	if cur, ok := w.wanted[cr]; !ok || after.After(cur) {
		w.wanted[cr] = after
	}
	if w.running != nil && w.running.After(after) {
		return
	}
	w.signal()
}

func (w *Worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run 은 leader-work context 가 끝날 때까지 돈다. 시작 즉시 한 회차, 그 뒤 Interval 마다. wake 가 오면 앞당긴다.
// 실패 뒤에는 retryAt 전에 새 회차를 시작하지 않는다. 회차가 끝났는데 미충족 하한이 남았으면 바로 한 번 더 돈다.
func (w *Worker) Run(ctx context.Context) {
	var lastStart time.Time
	for {
		now := w.clock.Now()
		if !now.Before(w.retryAt) && w.hasManaged() {
			// 이 회차가 시작 전에 온 wake 를 모두 만족시킨다. 남은 token 이 빈 회차를 한 번 더 돌리지 않게 비운다.
			select {
			case <-w.wake:
			default:
			}
			lastStart = now
			w.round(ctx)
			if ctx.Err() != nil {
				return
			}
			// 미충족 하한이 남았고 그 하한이 지금보다 앞이면 바로 한 번 더 돈다. 하한이 지금 이후면 그 시각까지 기다린다(빈 회차 반복 방지).
			if earliest, ok := w.earliestWanted(); ok && earliest.Before(w.clock.Now()) && !w.clock.Now().Before(w.retryAt) {
				continue
			}
		}
		next := w.cfg.Interval - w.clock.Now().Sub(lastStart)
		if lastStart.IsZero() {
			next = w.cfg.Interval
		}
		if until := w.retryAt.Sub(w.clock.Now()); until > 0 && until < next {
			next = until
		}
		if earliest, ok := w.earliestWanted(); ok {
			if until := earliest.Sub(w.clock.Now()) + time.Millisecond; until > 0 && until < next {
				next = until
			}
		}
		if next < 0 {
			next = 0
		}
		t := w.clock.NewTimer(next)
		select {
		case <-t.C():
		case <-w.wake:
			t.Stop()
		case <-ctx.Done():
			t.Stop()
			return
		}
	}
}

func (w *Worker) hasManaged() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.managed) > 0
}

// earliestWanted 는 가장 이른 미충족 하한이다.
func (w *Worker) earliestWanted() (time.Time, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out time.Time
	found := false
	for _, t := range w.wanted {
		if !found || t.Before(out) {
			out, found = t, true
		}
	}
	return out, found
}

// retryBackoff 는 실패 n 번째 뒤 다음 회차까지의 대기다. 1초부터 2배, 상한 Interval.
func (w *Worker) retryBackoff(n int) time.Duration {
	d := time.Duration(float64(time.Second) * math.Pow(2, float64(n-1)))
	if d > w.cfg.Interval || d <= 0 {
		return w.cfg.Interval
	}
	return d
}

// round 는 한 회차다. 등록을 복사하고 조회 사슬을 끝까지 돈 뒤 CR 별 결과를 한 번 게시한다.
func (w *Worker) round(ctx context.Context) {
	w.mu.Lock()
	startedAt := w.clock.Now()
	scope := make(map[observation.CRKey]managed, len(w.managed))
	for k, v := range w.managed {
		scope[k] = v
	}
	w.running = &startedAt
	w.mu.Unlock()

	results, err := w.query(ctx, scope)
	if ctx.Err() != nil {
		w.mu.Lock()
		w.running = nil
		w.mu.Unlock()
		return
	}
	observedAt := w.clock.Now()

	w.mu.Lock()
	defer w.mu.Unlock()
	w.running = nil
	if err != nil {
		w.failures++
		w.retryAt = observedAt.Add(w.retryBackoff(w.failures))
	} else {
		w.failures = 0
		w.retryAt = time.Time{}
	}
	for cr, m := range scope {
		cur, ok := w.managed[cr]
		if !ok || cur.epoch != m.epoch {
			continue // 등록이 바뀌었거나 해제됐다. 결과를 버린다. wanted 는 남긴다
		}
		round := observation.RDSRound{Registration: m.epoch, StartedAt: startedAt, ObservedAt: observedAt}
		if err != nil {
			round.Err = err.Error()
			w.sink.Put(cr, round)
			continue
		}
		r := results[cr]
		round.Cluster, round.Instances, round.BlueGreen = r.cluster, r.instances, r.blueGreen
		w.sink.Put(cr, round)
		w.lastSuccess[cr] = startedAt
		if want, ok := w.wanted[cr]; ok && startedAt.After(want) {
			delete(w.wanted, cr)
		}
	}
}

type crResult struct {
	cluster   *observation.Cluster
	instances []observation.Instance
	blueGreen observation.BlueGreen
}

// query 는 조회 사슬이다. 한 페이지라도 실패하면 회차 전체가 실패다.
func (w *Worker) query(ctx context.Context, scope map[observation.CRKey]managed) (map[observation.CRKey]crResult, error) {
	clusterIDs := uniqueSorted(scope, func(m managed) string { return m.reg.Cluster })
	clusters, err := w.allClusters(ctx, clusterIDs)
	if err != nil {
		return nil, fmt.Errorf("DescribeDBClusters: %w", err)
	}
	byID := map[string]*observation.Cluster{}
	for i := range clusters {
		byID[clusters[i].Identifier] = &clusters[i]
	}
	instances, err := w.allInstances(ctx, clusterIDs)
	if err != nil {
		return nil, fmt.Errorf("DescribeDBInstances: %w", err)
	}
	byCluster := map[string][]observation.Instance{}
	for _, in := range instances {
		byCluster[in.ClusterIdentifier] = append(byCluster[in.ClusterIdentifier], in)
	}

	// Blue/Green 사슬: 수집이 켜진 등록의 source ARN 전체 → 배포 → target cluster → target instance
	var sourceARNs []string
	for _, m := range scope {
		if c := byID[m.reg.Cluster]; m.reg.BlueGreenEnabled && c != nil && c.ARN != "" {
			sourceARNs = append(sourceARNs, c.ARN)
		}
	}
	sourceARNs = dedupe(sourceARNs)
	var deployments []Deployment
	targetClusters := map[string]*observation.Cluster{}
	targetInstances := map[string][]observation.Instance{}
	if len(sourceARNs) > 0 {
		deployments, err = w.allDeployments(ctx, sourceARNs)
		if err != nil {
			return nil, fmt.Errorf("DescribeBlueGreenDeployments: %w", err)
		}
		var targetARNs []string
		for _, d := range deployments {
			if d.TargetARN != "" {
				targetARNs = append(targetARNs, d.TargetARN)
			}
		}
		targetARNs = dedupe(targetARNs)
		if len(targetARNs) > 0 {
			tcs, err := w.allClusters(ctx, targetARNs)
			if err != nil {
				return nil, fmt.Errorf("DescribeDBClusters(target): %w", err)
			}
			var targetIDs []string
			for i := range tcs {
				targetClusters[tcs[i].ARN] = &tcs[i]
				targetIDs = append(targetIDs, tcs[i].Identifier)
			}
			tis, err := w.allInstances(ctx, dedupe(targetIDs))
			if err != nil {
				return nil, fmt.Errorf("DescribeDBInstances(target): %w", err)
			}
			for _, in := range tis {
				targetInstances[in.ClusterIdentifier] = append(targetInstances[in.ClusterIdentifier], in)
			}
		}
	}

	out := make(map[observation.CRKey]crResult, len(scope))
	for cr, m := range scope {
		r := crResult{cluster: byID[m.reg.Cluster], instances: byCluster[m.reg.Cluster]}
		if m.reg.BlueGreenEnabled && r.cluster != nil {
			r.blueGreen = blueGreenOf(r.cluster.ARN, deployments, targetClusters, targetInstances)
		}
		out[cr] = r
	}
	return out, nil
}

// blueGreenOf 는 source ARN 의 배포를 고르고 target 사슬로 채운다. 배포가 여럿이면 가장 최근 CreateTime 이다.
func blueGreenOf(sourceARN string, deployments []Deployment, targetClusters map[string]*observation.Cluster, targetInstances map[string][]observation.Instance) observation.BlueGreen {
	bg := observation.BlueGreen{Checked: true}
	var chosen *Deployment
	for i := range deployments {
		d := &deployments[i]
		if d.SourceARN != sourceARN {
			continue
		}
		if chosen == nil || d.CreateTime.After(chosen.CreateTime) {
			chosen = d
		}
	}
	if chosen == nil {
		return bg
	}
	bg.Exists = true
	bg.DeploymentIdentifier, bg.Status, bg.CreateTime = chosen.Identifier, chosen.Status, chosen.CreateTime
	bg.Tasks, bg.Relations = chosen.Tasks, chosen.Relations
	tc := targetClusters[chosen.TargetARN]
	if tc == nil {
		bg.Partial = len(chosen.Relations) > 0
		return bg
	}
	bg.TargetClusterIdentifier, bg.TargetWriterEndpoint, bg.TargetReaderEndpoint, bg.TargetPort = tc.Identifier, tc.Endpoint, tc.ReaderEndpoint, tc.Port
	bg.TargetInstances = targetInstances[tc.Identifier]
	have := map[string]bool{}
	for _, in := range bg.TargetInstances {
		have[in.Identifier] = true
	}
	for _, rel := range chosen.Relations {
		if rel.TargetName != "" && !have[rel.TargetName] {
			bg.Partial = true
		}
	}
	return bg
}

// ─── 페이지 조회 ─────────────────────────────────────────────────────────────

// page 는 페이지 호출 하나다. 호출률 제한을 기다린 뒤 Timeout 안에서 부른다. 차례를 못 얻으면 버리지 않고 기다린다.
func (w *Worker) page(ctx context.Context, call func(ctx context.Context) error) error {
	if err := w.limiter.Wait(ctx); err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, w.cfg.Timeout)
	defer cancel()
	return call(pctx)
}

func (w *Worker) allClusters(ctx context.Context, ids []string) ([]observation.Cluster, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var out []observation.Cluster
	marker := ""
	for {
		var next string
		err := w.page(ctx, func(ctx context.Context) error {
			var page []observation.Cluster
			var err error
			page, next, err = w.api.DescribeDBClusters(ctx, ids, marker)
			out = append(out, page...)
			return err
		})
		if err != nil {
			return nil, err
		}
		if next == "" {
			return out, nil
		}
		marker = next
	}
}

func (w *Worker) allInstances(ctx context.Context, ids []string) ([]observation.Instance, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var out []observation.Instance
	marker := ""
	for {
		var next string
		err := w.page(ctx, func(ctx context.Context) error {
			var page []observation.Instance
			var err error
			page, next, err = w.api.DescribeDBInstances(ctx, ids, marker)
			out = append(out, page...)
			return err
		})
		if err != nil {
			return nil, err
		}
		if next == "" {
			return out, nil
		}
		marker = next
	}
}

func (w *Worker) allDeployments(ctx context.Context, sourceARNs []string) ([]Deployment, error) {
	var out []Deployment
	marker := ""
	for {
		var next string
		err := w.page(ctx, func(ctx context.Context) error {
			var page []Deployment
			var err error
			page, next, err = w.api.DescribeBlueGreenDeployments(ctx, sourceARNs, marker)
			out = append(out, page...)
			return err
		})
		if err != nil {
			return nil, err
		}
		if next == "" {
			return out, nil
		}
		marker = next
	}
}

func uniqueSorted(scope map[observation.CRKey]managed, f func(managed) string) []string {
	var out []string
	for _, m := range scope {
		out = append(out, f(m))
	}
	return dedupe(out)
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
