# pgbouncer-aurora-operator

**이 문서가 답하는 질문**: 이 제품은 무엇이며 어디서부터 읽는가?

## 이 프로젝트가 해결하는 문제

`pgbouncer-aurora-operator`는 Aurora 토폴로지를 관측해 고정된 Writer/Reader PgBouncer의 백엔드 호스트를 안전하게 맞추는 Kubernetes 오퍼레이터다.

애플리케이션이 접속하는 Service와 Deployment의 식별값은 토폴로지가 바뀌어도 유지한다. 데이터베이스 연결 경로만 그룹 ConfigMap의 `Desired`로 게시하고, 각 Pod의 Agent가 로컬 PgBouncer에 적용한 뒤 `Ack`로 증명한다.

이 README는 현재 제품과 현재 문서 진입점만 설명한다. 설계 근거, 실패·재시작 의미와 정확한 선언은 아래 설계 문서에서 확인한다.

## 설계 문서

설계를 읽으려면 [.blueprint/](.blueprint/README.md)에서 시작한다. Go 문법은 알지만 구현 관례가 익숙하지 않은 경우에도 상황·판단 이유·입력과 출력·작성 순서를 따라갈 수 있도록 안내한다. 직접 구현하려면 [튜토리얼](.blueprint/tutorial/README.md)의 단계표를 따른다.

[1차 설계 문서 지도](.docs/overview.md)는 제품의 배경과 원문 근거를 확인하는 보충 자료다. 구현에 필요한 계약·시나리오는 `.blueprint/` 안에 설명하며, 원문 링크로 누락을 대신하지 않는다.

## 라이선스

[Apache 2.0](LICENSE)
