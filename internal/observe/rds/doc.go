// Package rds 는 RDS 를 리더 전체에서 한 곳(Worker 하나)에서 물어, 관리 중인 CR 마다 어느 등록 번호로
// 언제 시작한 조회가 어떤 cluster·instance·Blue/Green 그림을 돌려줬는지를 남긴다(§5.8).
// 그 그림을 이번 판단의 근거로 믿을지는 두 곳이 나눠 정한다. runtime 이 Registration(등록 번호)이 다른 회차를 거르고,
// control 은 넘겨받은 회차의 StartedAt 으로 정한다.
package rds
