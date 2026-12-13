package pg

import (
	"context"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// ProbeSQL — 세 값을 매 회차 다시 읽는다. 신원은 연결 수명 동안 바뀔 수 있다(Blue/Green 이름 인계).
const ProbeSQL = `SELECT pg_is_in_recovery(), aurora_db_instance_identifier(), current_setting('transaction_read_only')`

// Subscription 은 monitor worker 하나의 신원과 연결 재료다. Coordinator 가 generation 에서 투영한다.
type Subscription struct {
	Key              observation.ProbeKey
	ExpectedIdentity string // 비어 있지 않다. 비면 Coordinator 가 좌표를 만들지 않는다
	Target           DialTarget
	Every            time.Duration
}

// SameDial 은 slot 을 이어 써도 되는지다. 주기만 다르면 true 다.
func (s Subscription) SameDial(o Subscription) bool {
	return s.Key == o.Key && s.ExpectedIdentity == o.ExpectedIdentity && s.Target.SameDial(o.Target)
}

// ProbeSink 는 monitor 회차의 저장소다. Begin 은 결과보다 먼저 회차 시작을 남긴다.
type ProbeSink interface {
	Begin(startedAt time.Time)
	Put(result observation.ProbeResult)
}

// MonitorWorker 는 좌표 하나의 반복 worker 다. link 하나를 소유한다.
type MonitorWorker struct {
	sub  Subscription
	link link
	deps Deps
	sink ProbeSink
}

// NewMonitorWorker 는 연결하지 않는다. 첫 연결은 첫 회차에서 연다.
func NewMonitorWorker(sub Subscription, deps Deps, sink ProbeSink) *MonitorWorker {
	return &MonitorWorker{sub: sub, link: link{target: sub.Target}, deps: deps, sink: sink}
}

// Run 은 ctx 가 끝날 때까지 회차와 대기를 반복하고, 돌아오기 전에 연결을 닫는다.
func (w *MonitorWorker) Run(ctx context.Context) {
	defer w.link.close()
	for {
		w.round(ctx)
		if !wait(ctx, w.deps.Clock, w.sub.Every) {
			return
		}
	}
}

func (w *MonitorWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	res := observation.ProbeResult{StartedAt: startedAt}
	if err := w.probe(rctx, &res); err != nil {
		res.Reachable, res.Err = false, err.Error()
	} else {
		res.Reachable = res.Identity == w.sub.ExpectedIdentity
	}
	if ctx.Err() != nil {
		return // 우리가 멈춘 회차다. 장애로 기록하지 않는다
	}
	res.ObservedAt = w.deps.Clock.Now()
	res.Latency = res.ObservedAt.Sub(startedAt)
	w.sink.Put(res)
}

// probe 는 ProbeSQL 한 왕복으로 res 의 응답 세 값을 채운다. 쿼리가 실패하면 그 연결을 닫는다.
func (w *MonitorWorker) probe(ctx context.Context, res *observation.ProbeResult) error {
	c, err := w.link.ensure(ctx, w.deps)
	if err != nil {
		return err
	}
	if err := scanProbe(ctx, c, res); err != nil {
		w.link.close()
		return err
	}
	return nil
}

func scanProbe(ctx context.Context, c Conn, res *observation.ProbeResult) error {
	rs, err := c.Query(ctx, ProbeSQL)
	if err != nil {
		return err
	}
	defer rs.Close()
	var inRecovery, found bool
	var identity, readOnly string
	for rs.Next() {
		if err := rs.Scan(&inRecovery, &identity, &readOnly); err != nil {
			return err
		}
		found = true
	}
	if err := rs.Err(); err != nil {
		return err
	}
	if !found {
		return errNoRow
	}
	// 행을 끝까지 읽은 뒤에만 옮긴다. 실패한 결과에 반쯤 읽은 응답 값이 남지 않는다.
	res.InRecovery, res.Identity, res.ReadOnly = inRecovery, identity, readOnly == "on"
	return nil
}
