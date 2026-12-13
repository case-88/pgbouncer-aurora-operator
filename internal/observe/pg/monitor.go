// §5.7 · internal/observe/pg · monitor worker (probe)
package pg

import (
	"context"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

// ProbeSQL 은 매 회차 다시 읽는 세 값이다. 신원은 연결 초기화 때만 읽으면 안 된다(Blue/Green 이름 인계).
const ProbeSQL = `SELECT pg_is_in_recovery(), aurora_db_instance_identifier(), current_setting('transaction_read_only')`

// Subscription 은 monitor worker 하나의 신원과 연결 재료다. Coordinator 가 discovery generation 에서 투영한다.
type Subscription struct {
	Key              observation.ProbeKey
	ExpectedIdentity string // 비어 있지 않다
	Target           DialTarget
	Every            time.Duration
}

// SameDial 은 주소·port·database·TLS·자격이 같은지다. 다르면 slot 을 초기화한다. 주기만 다르면 slot 을 유지한다.
func (s Subscription) SameDial(o Subscription) bool {
	return s.Key == o.Key && s.ExpectedIdentity == o.ExpectedIdentity && s.Target.SameDial(o.Target)
}

// ProbeSink 는 probe cache slot 이 만족하는 저장소다. Begin 이 StartedAt 을, Put 이 완료 결과를 남긴다.
type ProbeSink interface {
	Begin(startedAt time.Time)
	Put(result observation.ProbeResult)
}

// MonitorWorker 는 subscription 하나의 반복 worker 다. 연결 하나를 소유한다.
type MonitorWorker struct {
	sub  Subscription
	link link
	deps Deps
	sink ProbeSink
}

// NewMonitorWorker 는 아직 연결하지 않는다.
func NewMonitorWorker(sub Subscription, deps Deps, sink ProbeSink) *MonitorWorker {
	return &MonitorWorker{sub: sub, link: link{target: sub.Target}, deps: deps, sink: sink}
}

// Run 은 ctx 가 끝날 때까지 probe 를 반복하고, 끝나면 연결을 닫는다.
func (w *MonitorWorker) Run(ctx context.Context) {
	defer w.link.close()
	for {
		w.round(ctx)
		if !wait(ctx, w.deps.Clock, w.sub.Every) {
			return
		}
	}
}

// round 는 연결을 확보하고 probe 쿼리 한 왕복을 실행한다. 연결·쿼리·신원이 모두 맞아야 Reachable 이다.
// timeout 도 Reachable=false 의 완료 결과다. ctx 취소는 결과로 남기지 않는다.
func (w *MonitorWorker) round(ctx context.Context) {
	startedAt := w.deps.Clock.Now()
	w.sink.Begin(startedAt)
	rctx, cancel := context.WithTimeout(ctx, w.deps.Timeout)
	defer cancel()

	res := observation.ProbeResult{StartedAt: startedAt}
	c, err := w.link.ensure(rctx, w.deps)
	if err == nil {
		err = w.probe(rctx, c, &res)
		if err != nil {
			w.link.close()
		}
	}
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		res.Err = err.Error()
		res.Reachable = false
	} else {
		res.Reachable = res.Identity == w.sub.ExpectedIdentity
	}
	res.ObservedAt = w.deps.Clock.Now()
	res.Latency = res.ObservedAt.Sub(startedAt)
	w.sink.Put(res)
}

func (w *MonitorWorker) probe(ctx context.Context, c Conn, res *observation.ProbeResult) error {
	rs, err := c.Query(ctx, ProbeSQL)
	if err != nil {
		return err
	}
	defer rs.Close()
	if !rs.Next() {
		if err := rs.Err(); err != nil {
			return err
		}
		return errNoRow
	}
	var readOnly string
	if err := rs.Scan(&res.InRecovery, &res.Identity, &readOnly); err != nil {
		return err
	}
	res.ReadOnly = readOnly == "on"
	return rs.Err()
}

type noRowError struct{}

func (noRowError) Error() string { return "probe query returned no row" }

var errNoRow error = noRowError{}
