# v0.3.0-alpha 리팩토링 실행 장부

기준 커밋: `976fbe7135af`

이 파일은 리팩토링 진행 중 반드시 다시 읽고 갱신한다. 구현 판단의 우선순위는 다음과 같다.

1. 사용자가 확정한 지시
2. `docs/assets/findings.json`의 `confirmed`와 `refuted`
3. `docs/refactor.html`
4. 세션 기록

서로 충돌하면 구현하지 않고 사용자에게 확인한다.

## 공통 규칙

- [ ] 구현자는 한 명만 둔다. 다른 에이전트는 검토만 하고 같은 작업트리를 수정하지 않는다.
- [ ] `v0.3.0-alpha` 브랜치에서 작업하고 `main` 또는 `master`에 직접 push하지 않는다.
- [ ] 배치 하나를 한 관심사로 제한하고 독립 검토 가능한 커밋으로 남긴다.
- [ ] 새 Go 파일을 만들거나 이름을 바꾸면 같은 커밋에서 `internal/layout/layout_test.go`의 `fixed`를 갱신한다.
- [ ] `api/v1alpha1/types.go`는 분할하지 않는다.
- [ ] `SaveControlCheckpoint`와 `SaveAppliedStatus` 쓰기 경계를 합치지 않는다.
- [ ] `internal/runtime/reconcile.go`는 수정하지 않는다.
- [ ] discovery의 fresh 연결과 monitor의 pooled 연결 수명을 합치지 않는다.
- [ ] `readers.go`와 `failover.go`에 Blue/Green 상태 소유권을 넣지 않는다.
- [ ] `decideBlueGreen`은 80줄 이하를 유지한다.
- [ ] `ConfigForRole`, `RenderInitConfig`, `copyBlueGreenMemberCoordinate`, `HighestCommonVersion`은 삭제 후보로 취급하지 않는다. 배선만 확인한다.
- [ ] 구조를 옮기는 배치에서 동작·상태·공개 API를 함께 바꾸지 않는다.
- [ ] 배포는 모든 배치와 검토가 끝난 뒤 사용자 승인 전에는 실행하지 않는다.

## 배치별 공통 검증

각 배치가 끝날 때 아래 명령을 모두 통과시키고 결과를 해당 배치 아래에 기록한다.

- [ ] `gofmt -l .`
- [ ] `go build ./...`
- [ ] `go test ./...`
- [ ] `go test ./internal/layout/`
- [ ] `go vet ./...`
- [ ] 필요한 영향 패키지 `go test -race`
- [ ] `git diff --check`

## 1. 죽은 코드만 삭제

상태: `완료`

- [x] `api/v1alpha1/deepcopy.go`: `copyInt32Map` 삭제
- [x] `internal/apply/workload.go`: `deploymentRenderedMetadataEqual` 삭제
- [x] `internal/control/readers.go`: `missingLongEnough` 삭제
- [x] `internal/control/bluegreen.go`: 시작 snapshot 함수 앞의 고아 문서 주석만 삭제
- [x] `staticcheck U1000` 확정분 외에는 삭제하지 않음
- 결과: 프로덕션 38줄 순감. `gofmt`, build, 전체 test, layout test, vet, 영향 패키지 race, diff-check 통과. 로컬 `staticcheck` 실행 파일은 없음.
- 커밋: `refactor: remove confirmed dead code`

## 2. 테스트 전용 프로덕션 표면 제거

상태: `완료`

- [x] `DecideWriter` 공개 래퍼 삭제, 테스트는 `decideWriter(s, evidence, DecideHealth(s))` 직접 호출
- [x] `DecideReaders` 공개 래퍼 삭제, 테스트는 `decideReaders(..., nil, nil, DecideHealth(s))` 직접 호출
- [x] `DecideAgentUpgrade` 공개 래퍼 삭제, 테스트는 `decideAgentUpgrade(..., AgentUpgradeGate{})` 직접 호출
- [x] `RDSWorker.refresh`와 `refreshBatch`를 프로덕션에서 제거하고 필요한 조립은 `reconcile_test.go` 테스트 헬퍼로 이동
- [x] 테스트 편의를 위해 새 공개 래퍼를 만들지 않음
- 결과: 프로덕션 테스트 전용 표면 45줄 삭제. 테스트는 내부 결정 함수와 `_test.go` 자유 함수로 연결. `gofmt`, build, 전체 test, layout test, vet, control/runtime race, diff-check 통과.
- 커밋: `refactor: remove test-only production helpers`

## 3. 중복만 통합

상태: `완료`

- [x] `deepcopy.go`의 스칼라 포인터 복제를 `clonePtr[T]`로 통합
- [x] `internal/apply/render.go`의 같은 형태 `copy*` 함수 통합
- [x] `internal/agent/admin.go`의 `Resume`을 기존 `exec` 경로로 통합
- [x] 의미가 다른 복사·실행 경로는 이름이 비슷해도 합치지 않음
- 결과: 128줄 순감. 중첩 pointer·slice·map·Kubernetes 객체 deep copy는 유지. `Resume`의 `not paused` 성공 회귀 시험 추가. `gofmt`, build, 전체 test, layout test, vet, API/agent/apply race, diff-check 통과.
- 커밋: `refactor: fold scalar pointer copies`

## 4. manager 진입점 분리

상태: `완료`

- [x] `cmd/manager/config.go`: `Config`, `LoadConfig`, `splitNames`, 플래그 선언과 `flag.Parse`
- [x] `cmd/manager/manager.go`: `run(cfg)`와 manager 의존성 배선
- [x] `cmd/manager/main.go`: `LoadConfig` 후 `run` 호출만 남김
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: 진입점 301줄을 config/main/manager 362줄로 분리(+61줄, 명시적 Config 필드와 경계 비용). flag 이름 32개 이동 전후 동일, `-h` 기본값 확인. `gofmt`, build, 전체 test, layout test, vet, manager race build, diff-check 통과.
- 커밋: `refactor: split manager configuration and wiring`

## 5. control 소유권 정리

상태: `완료`

- [x] `internal/control/health.go`: `HealthVerdict`, `DecideHealth`, `advanceHealth` 등 health 법칙
- [x] `internal/control/reclaim.go`: T2 Pod 회수 판단
- [x] Blue/Green status 투사와 전용 헬퍼를 `status.go`에서 `bluegreen.go`로 이동
- [x] `readers.go`와 `failover.go`의 금지 토큰 검사를 유지
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: control 함수 수 533개로 이동 전후 동일. 프로덕션 15줄 순증은 새 파일의 package/import/경계 주석 비용이며 판정·상태·저장 구조 변경 없음. `gofmt`, build, 전체 test, layout test, vet, control race, diff-check 통과.
- 커밋: `refactor: align control files with scenario ownership`

## 6. runtime 내부 책임 분리

상태: `완료`

- [x] `internal/runtime/claims.go`: `OperatorClaims`와 운영자 Deployment 신원 해석
- [x] `internal/runtime/upgrade.go`: cron과 upgrade 상태 기계
- [x] `schedule.go`에는 관측 cadence와 요청 병합만 남김
- [x] `reconcile.go`는 수정하지 않음
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: runtime 프로덕션 함수 수 59개로 이동 전후 동일. 18줄 순증은 새 파일의 package/import/경계 주석 비용이며 클레임·cron·관측 동작 변경 없음. `gofmt`, build, 전체 test, layout test, vet, runtime race, diff-check 통과.
- 커밋: `refactor: separate runtime ownership and upgrade clocks`

## 7. agent 파일 분리

상태: `완료`

- [x] `applier.go`: 적용 실행과 pause/kill/reload/resume
- [x] `runner.go`: 세대 적용과 ack
- [x] `render.go`: ini와 userlist 렌더
- [x] `kubeio.go`: ConfigMap watch/read와 ack patch
- [x] `files.go`, `secrets.go`, `init.go`: 파일·Secret·초기화 경계
- [x] `RenderInitConfig`와 `Config`는 살아있는 경계로 유지
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: 단일 `agent.go` 1,028줄을 7파일 1,080줄로 분리(+52줄 package/import/경계 주석 비용). agent 프로덕션 함수 55개로 이동 전후 동일하고 공개 타입·함수·실행 본문 변경 없음. `gofmt`, build, 전체 test, layout test, vet, agent race, diff-check 통과.
- 커밋: `refactor: split agent responsibilities`
- 교차검수: 이동 declaration 45개와 공개 표면이 이동 전후 동일하고 `admin.go`·`cmd` 무변경, 신규 7파일 layout 등록을 확인해 PASS.

## 8. apply render 파일 분리

상태: `완료`

- [x] 기존 `render.go`: Deployment 렌더와 merge
- [x] `validate.go`: 검증
- [x] `service.go`: Service와 PDB 렌더
- [x] `copytypes.go`: Kubernetes 타입 복사
- [x] `defaults.go`: API 기본값 비교 계약
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: `render.go` 978줄과 `workload.go` 739줄의 혼합 책임을 6파일 1,640줄로 정리해 77줄 순감. 타입별 slice/deep-copy 래퍼 15개를 `copySlice`·`copyDeep`로 통합하고 각 Kubernetes `DeepCopyInto` 호출을 유지. `workloadIntent`와 client I/O는 `workload.go`, agent 보안 설정은 Deployment 렌더에 남김. `gofmt`, build, 전체 test, layout test, vet, apply race, diff-check 통과.
- 커밋: `refactor: split workload rendering responsibilities`
- 교차검수: 이동·통합된 deep-copy와 API 기본값 비교 본문, workload/client I/O 소유권, 신규 4파일 layout 등록을 확인해 PASS.

## 9. observe DB 연결과 discovery 경계 정리

상태: `완료`

- [x] `internal/observe/postgres.go` 신설: credential, DSN, endpoint 조립, dial, `ProbePool`
- [x] `sql.go`를 `discovery.go`로 이름 변경
- [x] `discovery.go`: topology discovery, metadata 함수, target 선택·cache·gate
- [x] `monitor.go`: health와 role probe만 남김
- [x] observe 패키지의 `pgx` import는 `postgres.go` 한 곳으로 제한
- [x] discovery는 매번 새 연결, monitor는 pool 재사용을 유지
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: 기존 `sql.go` 380줄·`monitor.go` 507줄·`observe.go` 1,801줄의 DB/discovery 경계를 `discovery.go` 575줄·`postgres.go` 292줄·`monitor.go` 218줄·`observe.go` 1,625줄로 정리해 핵심 파일 총량은 22줄 순증. `SQLDiscoverer.CheckMetadataFunc`를 필수 계약으로 옮겨 전달 누락을 컴파일 오류로 만들고, manager가 한 `ProbePool`을 discovery metadata와 monitor에 공유한다. topology discovery의 fresh dial, metadata/monitor의 pooled wire, cadence·timeout·재시도 의미는 유지. `gofmt`, build, 전체 test, layout test, vet, observe/runtime race, diff-check 통과.
- 커밋: `refactor: separate postgres connections from discovery`
- 교차검수: 프로덕션 `pgx` import 단일화, discovery fresh dial과 metadata/monitor 공유 pool, 필수 인터페이스 배선, target discovery 소유권, monitor probe 전용 경계를 확인해 PASS.

## 10. Blue/Green 제어 파일 4분할

상태: `완료`

- [x] `bluegreen.go`: 진입, 수명주기, view, status 투사
- [x] `bluegreen_coordinates.go`: 좌표와 역할
- [x] `bluegreen_switch.go`: Green 전환, 서빙, 관측, Green reader
- [x] `bluegreen_return.go`: 원본 이름 그룹 복귀
- [x] `findings.json`의 `submodules[].functions` 목록으로 함수 누락·중복을 검사
- [x] 승인된 `advanceCoordinatePhase` 추출 외 `refuted`인 세부 함수의 추가 분해는 하지 않음
- [x] `decideBlueGreen` 80줄 이하와 시나리오 소유권 검사를 유지
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: 단일 `bluegreen.go` 2,911줄을 4파일 2,932줄로 분리(+21줄 package/import/경계 주석·승인 헬퍼 비용). 기존 함수 127개는 누락·중복 없이 보존했고, 승인된 `advanceBlueGreenMemberCoordinate` 본문 추출로 `advanceCoordinatePhase` 한 개만 추가했다. AST 본문 비교, `gofmt`, build, 전체 test, layout test, vet, 전체 race, diff-check 통과.
- 커밋: `refactor: split blue green control responsibilities`
- 교차검수: 계획 함수 118개가 정확한 파일에 있고 누락·중복·오배치가 없으며, 기존 127개 함수 중 승인된 좌표 단계 추출만 변경됐음을 독립 확인해 PASS. `decideBlueGreen`은 62줄이고 `refuted` 세부 분해 3건은 적용하지 않음.

## 11. agent 진입점 분리

상태: `완료`

- [x] `cmd/agent/config.go`: `Config`, `LoadConfig`, 플래그와 Pod 환경값 해석
- [x] `cmd/agent/agent.go`: init/sidecar 배선, watch·resync·stats 반복문
- [x] `cmd/agent/main.go`: `LoadConfig` 후 실행과 종료 코드 처리만 남김
- [x] 기존 플래그 16개와 환경값 3개를 그대로 유지
- [x] 모든 함수에 역할 주석을 추가
- [x] 같은 커밋에서 layout 고정 목록 갱신
- 결과: 진입점 269줄을 config/main/agent 303줄로 분리(+34줄, 명시적 Config와 경계 주석 비용). 프로덕션 파일 2개와 배선 함수 3개가 늘었으며 agent 동작·공개 API는 변경하지 않음. `gofmt`, build, 전체 test, layout test, vet, agent race, diff-check 통과.
- 커밋: `refactor: split agent configuration and wiring`
- 배포: 미실행. 현재 클러스터 `test.89`에는 이 후속 배치가 포함되지 않음.

## 최종 확인

- [x] 11개 배치 커밋과 검증 결과가 모두 기록됨
- [x] `docs/assets/findings.json`의 모든 `confirmed` 조치를 다시 대조함
- [x] 모든 `refuted` 항목을 건드리지 않았음을 다시 대조함
- [x] 프로덕션 Go 파일·함수·상태 필드 증감을 기록함
- [x] 전체 `go test -race ./...` 통과
- [x] 사용자에게 변경 요약과 잔여 위험을 보고할 자료를 확정함
- [x] 사용자 승인 전 build/push/deploy를 실행하지 않음

최종 수치:

- 기준 `976fbe7135af` 대비 프로덕션 Go 파일: 31개 → 53개
- 기준 대비 프로덕션 함수: 721개 → 704개
- 기준 대비 프로덕션 Go 코드: 66줄 순감
- `api/v1alpha1/types.go`, CRD, `internal/runtime/reconcile.go`, `internal/apply/save.go`: 변경 없음
- 누적: 실행 장부 커밋 1개 + 독립 배치 커밋 11개
- 검증: `gofmt`, build, 전체 test, layout test, vet, 전체 race, diff-check 통과
- 배포: `v0.3.0-alpha-test.89` (`sha256:0e44168423d5184564c3544301fcf8465b24d827c00733a3d119ea59e1fbc5eb`)
- 배포 검증: operator 2/2, reader 4/4, writer 2/2 Ready. 모든 manager/agent가 동일 digest이며 Smart upgrade `Complete`, leader lease 갱신 정상, 최근 ERROR/WARN·routing reload 0건.
- 배포 시나리오 상태: 기존 Blue/Green `Prepared`와 topology writer/readers 유지.
- 후속 배치 상태: 11번 agent 진입점 분할은 로컬 검증만 완료했으며 아직 이미지에 포함되지 않음.
