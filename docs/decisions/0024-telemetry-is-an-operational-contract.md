# 0024. telemetry 표면은 처음부터 운영 계약이다

날짜: 2026-08-26 · 상태: 유효

## 맥락

로그 key와 metric label은 코드 내부 이름보다 먼저 dashboard·alert·runbook에 복제된다. 그런데 이전 설계는 `Source`가 event subsystem과 Blue/Green source를 함께 뜻했고, 없는 `lane`·`member` label을 비우지 말라면서 하나의 Prometheus family에 선택적으로 붙이려 했다. 드문 transition에도 per-CR histogram을 두어 표본보다 bucket series가 많아질 수 있었다.

## 결정

PGBA가 소유한 log·metric 이름과 label은 각 계약 배치부터 안정적인 운영 계약이다. 로그는 typed Event의 `component`·공통 context·event별 `data`를 나누고, 정상/source는 숨기며 B/G target 관측만 `target=true`로 표시한다. manager와 agent는 Event schema만 공유하고 sink는 각자 소유한다.

Metric은 Prometheus의 고정 label schema를 따른다. 정상/member/B/G target family를 필요한 모양별로 나누고, registry를 주입한다. CR·member·Pod가 사라지면 series도 지운다. 반복되는 tick만 histogram으로 재고, 드문 transition은 exit별 counter와 log/status duration으로 기록한다.

## 대안과 기각 이유

| 대안 | 기각 이유 |
|---|---|
| 첫 릴리스까지 provisional | 배포 직후부터 운영 query가 붙어 실제로는 이미 외부 계약이다 |
| manager와 agent가 logger 구현 전체 공유 | agent가 operator logging stack에 묶인다 |
| 없는 label을 빈 값·sentinel로 채움 | 존재하지 않는 축이 실제 값처럼 보인다 |
| source/target을 항상 대칭 출력 | 정상 경로에 중복 정보가 붙고 `source` 의미가 겹친다 |
| transition duration histogram | per-CR 표본이 드문데 bucket series만 늘어난다 |
| controller-runtime global registry 직접 사용 | test 격리와 중복 등록 검증이 전역 상태에 묶인다 |

## 결과

B-0a가 log Event·encoder 계약을, B-0b가 metric descriptor·method를 낸다. 각 계층은 raw key-value나 collector를 직접 만지지 않는다. 계약 변경은 문서와 golden test를 함께 고치는 명시적 설계 변경이다. 세부 타입·metric 목록은 [logging.md](../logging.md)와 [metrics.md](../metrics.md)가 소유한다.
