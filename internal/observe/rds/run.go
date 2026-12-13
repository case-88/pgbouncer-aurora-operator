package rds

import (
	"context"
	"time"
)

// Run 은 시작 즉시 한 회차, 이후 Interval 마다 돈다. 미충족 wanted(새 등록 포함)가 앞당기고, retryAt 전에는 시작하지 않는다.
// ctx 가 끝나면 반환하고, 그 뒤 cache 에 쓰지 않는다.
func (w *Worker) Run(ctx context.Context) {
	// 정기 예약은 Interval 뒤다. 시작 직후의 회차는 등록이 남긴 하한(+1ms)이 앞당긴다 — 등록 전에 시작한 회차는 그 등록을 묻지 않았다.
	due := w.clock.Now().Add(w.cfg.Interval)
	for {
		w.mu.Lock()
		empty := len(w.managed) == 0
		w.mu.Unlock()
		if empty {
			// 필터 없는 describe 는 계정·리전 전체를 돌려준다. 관리 대상이 없으면 회차를 시작하지 않는다.
			select {
			case <-ctx.Done():
				return
			case <-w.wake:
				due = w.clock.Now().Add(w.cfg.Interval)
				continue
			}
		}

		now := w.clock.Now()
		w.mu.Lock()
		for _, after := range w.wanted {
			// 비교가 엄격한 초과라 하한과 같은 시각에 시작하면 만족하지 못한다. 1ms 뒤로 잡는다.
			at := after.Add(time.Millisecond)
			if at.Before(now) {
				at = now
			}
			if at.Before(due) {
				due = at
			}
		}
		eligible := due
		if w.retryAt.After(eligible) {
			eligible = w.retryAt // 실패 backoff 는 어떤 wake 나 wanted 도 넘지 못한다
		}
		w.mu.Unlock()

		if now.Before(eligible) {
			t := w.clock.NewTimer(eligible.Sub(now))
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-w.wake:
				t.Stop() // 새 등록과 Refresh 는 wanted 로 남았다. 처음부터 다시 계산한다
			case <-t.C():
			}
			continue
		}

		select { // 회차 직전에 남은 신호를 비운다. 비우지 않으면 끝나자마자 빈 회차를 한 번 더 돈다
		case <-w.wake:
		default:
		}
		start := w.clock.Now()
		w.round(ctx)
		if ctx.Err() != nil {
			return
		}
		due = start.Add(w.cfg.Interval)
	}
}
