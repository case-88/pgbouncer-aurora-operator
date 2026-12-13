// §5.7 · internal/observe/pg · 완료 기준: 가짜 연결로 실패·timeout·재연결이 결과와 연결 상태로 드러난다.
package pg

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/case-88/pgbouncer-aurora-operator/internal/observation"
)

const (
	writerEP = "orders.cluster-abc.example"
	readerEP = "orders.cluster-ro-abc.example"
)

func discoverySpec(mode observation.Mode) observation.DiscoverySpec {
	return observation.DiscoverySpec{
		Lane: observation.LaneSource, Writer: observation.Endpoint{Host: writerEP, Port: 5432}, Reader: observation.Endpoint{Host: readerEP, Port: 5432},
		EndpointDomain: "abc.example", Mode: mode, Every: 3 * time.Second,
	}
}

func TestDiscoveryPrefersWriterEndpointAndDerivesTopology(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	dialer.set(writerEP, okConn(func() Rows {
		return replicaRows([2]string{"pg-2", "reader"}, [2]string{"pg-0", "writer"}, [2]string{"pg-1", "reader"})
	}))
	dialer.set(readerEP, okConn(func() Rows { return replicaRows([2]string{"stale", "writer"}) }))
	sink := newRecSink[DiscoveryRound]()
	w := NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "verify-full", observation.Credentials{Username: "m"}, deps(clock, dialer, nil), sink)
	r := Start(context.Background(), w.Run)
	defer r.Stop()

	round, ok := next(sink)
	if !ok {
		t.Fatal("결과가 오지 않았다")
	}
	if !round.Attempt.Checked || round.Attempt.Err != "" || round.Success == nil || round.Success.From != observation.SideWriter {
		t.Fatalf("writer 응답을 써야 한다: %+v", round)
	}
	tp := round.Success.Topology
	if tp.Writer != "pg-0" || tp.WriterCount != 1 || strings.Join(tp.Readers, ",") != "pg-1,pg-2" || tp.Port != 5432 {
		t.Errorf("topology = %+v", tp)
	}
	if tp.Endpoints["pg-1"] != "pg-1.abc.example" || len(tp.Rows) != 3 || tp.Rows[0].ServerID != "pg-2" {
		t.Errorf("endpoint 와 원본 행 순서: %+v", tp)
	}
	if round.Success.MemberIPs != nil {
		t.Errorf("normal mode 에는 IP 좌표가 없다")
	}
	if sink.beginCount() != 1 || round.Attempt.StartedAt != clock.Now() {
		t.Errorf("Begin 이 결과보다 먼저 시작 시각을 남겨야 한다")
	}
}

func TestDiscoveryFallsBackToReaderThenRecordsFailure(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	var readerDown atomic.Bool
	dialer.set(readerEP, func() (Conn, error) {
		return &fakeConn{query: func(ctx context.Context, sql string, args ...any) (Rows, error) {
			if readerDown.Load() {
				return nil, errors.New(readerEP + " reset")
			}
			return replicaRows([2]string{"pg-0", "writer"}), nil
		}}, nil
	})
	sink := newRecSink[DiscoveryRound]()
	w := NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "", observation.Credentials{}, deps(clock, dialer, nil), sink)
	r := Start(context.Background(), w.Run)
	defer r.Stop()

	round, _ := next(sink)
	if round.Success == nil || round.Success.From != observation.SideReader {
		t.Fatalf("writer 실패면 같은 회차의 reader 결과: %+v", round)
	}
	// 둘 다 실패: 완료된 실패 하나. 성공값은 sink 가 지키는 것이라 여기서는 Success=nil 만 본다.
	readerDown.Store(true)
	clock.Advance(3 * time.Second)
	round, _ = next(sink)
	if !round.Attempt.Checked || round.Success != nil || !strings.Contains(round.Attempt.Err, writerEP) || !strings.Contains(round.Attempt.Err, readerEP) {
		t.Fatalf("둘 다 실패면 Checked 이고 오류에 양쪽이 있어야 한다: %+v", round.Attempt)
	}
}

func TestDiscoveryBlueGreenResolvesSameRound(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	dialer.set(writerEP, okConn(func() Rows { return replicaRows([2]string{"pg-0", "writer"}, [2]string{"pg-1", "reader"}) }))
	resolver := &fakeResolver{addrs: map[string][]string{"pg-0.abc.example": {"10.0.0.9", "10.0.0.2"}}, errs: map[string]error{"pg-1.abc.example": errors.New("nxdomain")}}
	sink := newRecSink[DiscoveryRound]()
	w := NewDiscoveryWorker(discoverySpec(observation.ModeBlueGreen), "postgres", "", observation.Credentials{}, deps(clock, dialer, resolver), sink)
	r := Start(context.Background(), w.Run)
	defer r.Stop()

	round, _ := next(sink)
	ips := round.Success.MemberIPs
	if ips["pg-0.abc.example"].Address != "10.0.0.2" || ips["pg-0.abc.example"].Err != "" {
		t.Errorf("정렬한 첫 주소를 써야 한다: %+v", ips)
	}
	if ips["pg-1.abc.example"].Address != "" || ips["pg-1.abc.example"].Err != "nxdomain" {
		t.Errorf("resolve 실패는 그 hostname 에만 남는다: %+v", ips)
	}
}

func TestDiscoveryTwoWritersIsNotAWriter(t *testing.T) {
	tp := topologyOf([]observation.ReplicaRow{{ServerID: "b", Role: "writer"}, {ServerID: "a", Role: "writer"}, {ServerID: "c", Role: "reader"}}, "", 5432)
	if tp.Writer != "" || tp.WriterCount != 2 || strings.Join(tp.Readers, ",") != "c" || tp.Endpoints != nil {
		t.Errorf("MASTER 행이 둘이면 writer 를 고르지 않고, 그 행들을 reader 로 만들지도 않는다: %+v", tp)
	}
}

func TestRoundsArePacedByEveryNotByBacklog(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	dialer.set(writerEP, okConn(func() Rows { return replicaRows([2]string{"pg-0", "writer"}) }))
	sink := newRecSink[DiscoveryRound]()
	w := NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "", observation.Credentials{}, deps(clock, dialer, nil), sink)
	r := Start(context.Background(), w.Run)
	defer r.Stop()

	next(sink)
	clock.Advance(2 * time.Second)
	select {
	case <-sink.puts:
		t.Fatal("Every 전에 다음 회차가 돌았다")
	default:
	}
	clock.Advance(10 * time.Second) // 밀린 시간이 Every 의 세 배여도 회차는 하나만
	next(sink)
	select {
	case <-sink.puts:
		t.Fatal("밀린 회차를 줄 세웠다")
	default:
	}
	if dialer.count(writerEP) != 1 {
		t.Errorf("연결은 수명 안에서 재사용해야 한다: dials=%d", dialer.count(writerEP))
	}
}

func TestLinkBackoffAndLifetime(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	d := deps(clock, dialer, nil)
	l := &link{target: DialTarget{Host: "h"}}

	// 첫 실패 → 즉시 재시도. 둘째 실패 → backoff(1s + jitter 250ms·0.5).
	if _, err := l.ensure(context.Background(), d); err == nil || l.fails != 1 || !l.nextTry.Equal(clock.Now()) {
		t.Fatalf("첫 실패 뒤에는 즉시 재시도: fails=%d nextTry=%v err=%v", l.fails, l.nextTry, err)
	}
	if _, err := l.ensure(context.Background(), d); err == nil || l.fails != 2 || l.nextTry.Sub(clock.Now()) != 1125*time.Millisecond {
		t.Fatalf("둘째 실패 뒤 backoff: fails=%d wait=%v err=%v", l.fails, l.nextTry.Sub(clock.Now()), err)
	}
	if _, err := l.ensure(context.Background(), d); !errors.Is(err, errBackoff) || dialer.count("h") != 2 {
		t.Fatalf("backoff 중에는 Dial 하지 않는다: err=%v dials=%d", err, dialer.count("h"))
	}
	clock.AdvanceNow(2 * time.Second)
	dialer.set("h", okConn(func() Rows { return rowsOf() }))
	c, err := l.ensure(context.Background(), d)
	if err != nil || l.fails != 0 || c == nil {
		t.Fatalf("성공하면 fails=0: %v", err)
	}
	if got := l.expireAt.Sub(l.openedAt); got != 600*time.Second+30*time.Second {
		t.Errorf("수명 = Lifetime + jitter(10%%·0.5) 여야 한다: %v", got)
	}
	// 수명 만료 → 닫고 같은 회차에서 즉시 재연결.
	clock.AdvanceNow(631 * time.Second)
	c2, err := l.ensure(context.Background(), d)
	if err != nil || c2 == c || !c.(*fakeConn).IsClosed() || dialer.count("h") != 4 {
		t.Fatalf("만료된 연결은 닫고 즉시 다시 연다: err=%v same=%v closed=%v dials=%d", err, c2 == c, c.(*fakeConn).IsClosed(), dialer.count("h"))
	}
	// backoff 상한은 Lifetime 이다.
	if got := backoff(40, d); got != d.Lifetime {
		t.Errorf("backoff 상한 = Lifetime: %v", got)
	}
}

func TestMonitorProbeIdentityAndErrors(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	answer := struct{ recovery, identity, ro any }{false, "pg-0", "off"}
	var queryErr error
	dialer.set("pg-0.abc.example", func() (Conn, error) {
		return conn(map[string]func(args ...any) (Rows, error){
			"SELECT pg_is_in_recovery": func(...any) (Rows, error) {
				if queryErr != nil {
					return nil, queryErr
				}
				return rowsOf([]any{answer.recovery, answer.identity, answer.ro}), nil
			},
		}), nil
	})
	sub := Subscription{
		Key:              observation.ProbeKey{Lane: observation.LaneSource, Member: "pg-0", Coordinate: observation.Coordinate{Kind: observation.CoordinateName, Address: "pg-0.abc.example"}},
		ExpectedIdentity: "pg-0", Target: DialTarget{Host: "pg-0.abc.example", Port: 5432}, Every: 10 * time.Second,
	}
	sink := newRecSink[observation.ProbeResult]()
	r := Start(context.Background(), NewMonitorWorker(sub, deps(clock, dialer, nil), sink).Run)
	defer r.Stop()

	res, _ := next(sink)
	if !res.Reachable || res.Identity != "pg-0" || res.ReadOnly || res.InRecovery || res.Err != "" || res.ObservedAt.Before(res.StartedAt) {
		t.Fatalf("정상 probe: %+v", res)
	}
	// 다른 인스턴스가 답하면 Reachable=false 이되 Identity 는 남는다.
	answer.identity, answer.ro, answer.recovery = "pg-9", "on", true
	clock.Advance(10 * time.Second)
	res, _ = next(sink)
	if res.Reachable || res.Identity != "pg-9" || !res.ReadOnly || !res.InRecovery || res.Err != "" {
		t.Fatalf("신원 불일치: %+v", res)
	}
	// 쿼리 실패 → Reachable=false, Err, 연결을 닫아 다음 회차가 다시 연다.
	queryErr = errors.New("connection reset")
	clock.Advance(10 * time.Second)
	res, _ = next(sink)
	if res.Reachable || res.Err != "connection reset" || res.Identity != "" {
		t.Fatalf("쿼리 실패: %+v", res)
	}
	queryErr = nil
	clock.Advance(10 * time.Second)
	next(sink)
	if dialer.count("pg-0.abc.example") != 2 {
		t.Errorf("실패한 연결은 닫고 다음 회차에 다시 열어야 한다: dials=%d", dialer.count("pg-0.abc.example"))
	}
}

func TestMetadataPrefersTargetAndTracksSupport(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	var targetErr error
	mk := func(support bool, status string) func() (Conn, error) {
		return func() (Conn, error) {
			return conn(map[string]func(args ...any) (Rows, error){
				"SELECT to_regproc": func(args ...any) (Rows, error) {
					if args[0] != "pg_catalog.get_blue_green_fast_switchover_metadata" {
						return nil, errors.New("wrong function arg")
					}
					return rowsOf([]any{support}), nil
				},
				"SELECT endpoint, port, status FROM pg_catalog.get_blue_green_fast_switchover_metadata(NULL)": func(...any) (Rows, error) {
					if targetErr != nil && status == "SWITCHOVER_IN_PROGRESS" {
						return nil, targetErr
					}
					return rowsOf([]any{"green.cluster-abc.example", 5432, status}), nil
				},
			}), nil
		}
	}
	dialer.set("src", mk(true, "AVAILABLE"))
	dialer.set("tgt", mk(true, "SWITCHOVER_IN_PROGRESS"))
	spec := observation.MetadataSpec{Function: "pg_catalog.get_blue_green_fast_switchover_metadata", Every: time.Second,
		Source: observation.Endpoint{Host: "src", Port: 5432}, Target: &observation.Endpoint{Host: "tgt", Port: 5432}}
	sink := newRecSink[observation.Metadata]()
	r := Start(context.Background(), NewMetadataWorker(spec, "postgres", "", observation.Credentials{}, deps(clock, dialer, nil), sink).Run)
	defer r.Stop()

	m, _ := next(sink)
	if !m.Checked || m.From != observation.LaneTarget || m.Status != observation.SwitchInProgress || !m.Present || m.TargetEndpoint != "green.cluster-abc.example" || m.TargetPort != 5432 {
		t.Fatalf("target 우선: %+v", m)
	}
	if m.Support[observation.LaneSource] != observation.SupportYes || m.Support[observation.LaneTarget] != observation.SupportYes {
		t.Errorf("지원 여부는 연결마다: %+v", m.Support)
	}
	// target 쿼리 실패 → source 결과, From=source. 후퇴로 오인하지 않도록 From 이 함께 남는다.
	targetErr = errors.New("target down")
	clock.Advance(time.Second)
	m, _ = next(sink)
	if !m.Checked || m.From != observation.LaneSource || m.Status != observation.SwitchAvailable {
		t.Fatalf("target 실패면 source 결과: %+v", m)
	}

	// 둘 다 미지원: 상태 쿼리 없이 Checked, Present=false.
	dialer2 := newFakeDialer()
	dialer2.set("src", mk(false, ""))
	sink2 := newRecSink[observation.Metadata]()
	spec2 := spec
	spec2.Target = nil
	r2 := Start(context.Background(), NewMetadataWorker(spec2, "postgres", "", observation.Credentials{}, deps(clock, dialer2, nil), sink2).Run)
	defer r2.Stop()
	m, _ = next(sink2)
	if !m.Checked || m.Present || m.Support[observation.LaneSource] != observation.SupportNo || m.Support[observation.LaneTarget] != observation.SupportNotAttached {
		t.Fatalf("미지원·target 없음: %+v", m)
	}
}

func TestStopCancelsRoundAndDoesNotPut(t *testing.T) {
	clock, dialer := newFakeClock(), newFakeDialer()
	entered := make(chan struct{}, 1)
	dialer.set(writerEP, func() (Conn, error) {
		return &fakeConn{query: func(ctx context.Context, sql string, args ...any) (Rows, error) {
			entered <- struct{}{}
			<-ctx.Done() // Stop 이 취소할 때까지 붙든다
			return nil, ctx.Err()
		}}, nil
	})
	sink := newRecSink[DiscoveryRound]()
	w := NewDiscoveryWorker(discoverySpec(observation.ModeNormal), "postgres", "", observation.Credentials{}, deps(clock, dialer, nil), sink)
	r := Start(context.Background(), w.Run)
	<-entered
	r.Stop()
	select {
	case round := <-sink.puts:
		t.Fatalf("취소된 회차는 sink 에 쓰지 않는다: %+v", round)
	default:
	}
	if !w.writer.link().IsClosed() {
		t.Errorf("Stop 뒤 연결이 닫혀 있어야 한다")
	}
	r.Stop() // 두 번 불러도 막히지 않는다
}

// link() 는 테스트가 닫힘을 확인하기 위한 접근자다. 연결이 없으면 닫힌 것으로 본다.
func (l *link) link() interface{ IsClosed() bool } {
	if l.conn == nil {
		return closedConn{}
	}
	return l.conn
}

type closedConn struct{}

func (closedConn) IsClosed() bool { return true }
