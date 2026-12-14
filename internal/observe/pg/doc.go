// Package pg 는 Aurora 에 직접 SQL 을 보내 관측 사실을 만드는 유일한 자리다(§5.7).
// 한 회차가 무엇을 물어 어떤 완료 결과를 만드는가: 연결(link) → 질문 → 결과 저장(sink) → 동기 종료.
package pg
