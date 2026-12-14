package rds

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

type (
	Clock     = observation.Clock
	Timer     = observation.Timer
	RealClock = observation.RealClock
)

// Registration 은 CR 하나의 RDS 관측 조건이다. 내용이 바뀌면 등록 번호가 는다.
type Registration struct {
	Cluster          string // spec.discovery.clusterName
	BlueGreenEnabled bool   // 배포 조회 사슬을 이 CR 에 대해 실행하는가
}

// Config 는 --rds-api-interval, --rds-api-timeout, --rds-api-per-second 다.
type Config struct {
	Interval  time.Duration // 정기 회차 주기. 실패 backoff 의 상한이기도 하다
	Timeout   time.Duration // 페이지 호출 하나의 제한. 회차 전체의 제한이 아니다
	PerSecond int           // 페이지 호출률 상한
}

// Deployment 는 DescribeBlueGreenDeployments 한 항목의 원본이다. 어댑터가 만든다.
type Deployment struct {
	Identifier string
	SourceARN  string
	TargetARN  string
	Status     observation.DeploymentStatus
	CreateTime time.Time
	Tasks      []observation.BlueGreenTask
	Relations  []observation.Relation
}

// API 는 이 패키지가 필요한 RDS 조회 세 종류다. 한 호출이 한 페이지다.
// marker 가 "" 면 첫 페이지, 돌려받은 next 가 "" 면 마지막 페이지다.
type API interface {
	DescribeDBClusters(ctx context.Context, clusterIDsOrARNs []string, marker string) (clusters []observation.Cluster, next string, err error)
	DescribeDBInstances(ctx context.Context, clusterIDs []string, marker string) (instances []observation.Instance, next string, err error)
	DescribeBlueGreenDeployments(ctx context.Context, sourceARNs []string, marker string) (deployments []Deployment, next string, err error)
}

// Sink 는 CR 별 RDS cache slot 이 만족하는 저장소다. 성공·실패·생략 회차를 모두 Put 한다.
type Sink interface {
	Put(cr observation.CRKey, round observation.RDSRound)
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
	running     *time.Time                      // 진행 중 회차의 StartedAt
	failures    int
	retryAt     time.Time
	wake        chan struct{} // 용량 1
}

// New 는 호출률 제한(burst 1)을 만든다. 조회하지 않는다.
func New(api API, sink Sink, cfg Config, clock Clock) *Worker {
	return &Worker{
		api: api, sink: sink, cfg: cfg, clock: clock,
		limiter:     rate.NewLimiter(rate.Limit(cfg.PerSecond), 1),
		nextEpoch:   1,
		managed:     map[observation.CRKey]managed{},
		wanted:      map[observation.CRKey]time.Time{},
		lastSuccess: map[observation.CRKey]time.Time{},
		wake:        make(chan struct{}, 1),
	}
}

// Register 는 같은 등록이면 번호를 유지하고, 내용이 바뀌었거나 해제 뒤 재등록이면 새 번호를 주고 깨운다.
// 새 번호는 "지금 뒤에 시작한 성공이 필요하다"는 하한을 함께 남긴다 — 등록 전에 시작한 회차는 이 등록을 묻지 않았다.
// 그래서 Run 은 wake 를 받아도 하한만 보고 예약한다. 미래 하한을 위한 Refresh 가 쓸모없는 즉시 회차를 만들지 않는다.
func (w *Worker) Register(cr observation.CRKey, reg Registration) uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if m, ok := w.managed[cr]; ok && m.reg == reg {
		return m.epoch
	}
	epoch := w.nextEpoch
	w.nextEpoch++
	w.managed[cr] = managed{reg: reg, epoch: epoch}
	if now := w.clock.Now(); !w.wanted[cr].After(now) {
		w.wanted[cr] = now
	}
	w.signal()
	return epoch
}

// Unregister 는 CR 을 관리 대상에서 뺀다. 진행 중 회차의 이 CR 결과는 게시되지 않는다.
func (w *Worker) Unregister(cr observation.CRKey) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.managed, cr)
	delete(w.wanted, cr)
	delete(w.lastSuccess, cr)
}

// Epoch 는 현재 등록 번호다. 관리 중이 아니면 (0, false).
func (w *Worker) Epoch(cr observation.CRKey) (uint64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	m, ok := w.managed[cr]
	return m.epoch, ok
}

// Refresh 는 "after 뒤에 시작한 성공 회차가 필요하다"를 남긴다. 기다리지 않는다. 비교는 모두 엄격한 초과다.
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

// signal 은 용량 1 channel 에 신호를 넣는다. 이미 하나 있으면 지나간다.
func (w *Worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}
