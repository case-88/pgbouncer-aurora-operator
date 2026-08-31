# pgbouncer-aurora-operator

**이 문서가 답하는 질문**: 이 제품은 무엇이며 어디서부터 읽는가?


## 이 프로젝트가 해결하는 문제

`pgbouncer-aurora-operator`는 Aurora 토폴로지를 관측해 고정된 Writer/Reader PgBouncer의 백엔드 호스트를 안전하게 맞추는 Kubernetes 오퍼레이터다.

애플리케이션이 접속하는 Service와 Deployment의 식별값은 토폴로지가 바뀌어도 유지한다. 데이터베이스 연결 경로만 역할 ConfigMap의 `Desired`로 게시하고, 각 Pod의 Agent가 로컬 PgBouncer에 적용한 뒤 `Ack`로 증명한다.

이 README는 현재 제품과 현재 문서 진입점만 설명한다. 설계 근거, 실패·재시작 의미와 정확한 선언은 아래 설계 문서에서 확인한다.

## 설계 문서

처음에는 [정본 설계 문서](.docs/overview.md)를 읽는다. 제품이 해결하는 문제, 전체 구조, 책임 경계와 질문별 다음 문서를 한곳에서 설명한다.

문서별 상세 규칙과 시나리오는 `.docs/overview.md`의 문서 지도를 따라간다. 별도 C4 웹 화면은 제공하지 않는다.

정확한 API·상태·불변식과 실패 계약의 기준은 `.docs/`의 Markdown 문서다.

## 라이선스

[Apache 2.0](LICENSE)
