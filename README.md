# pgbouncer-aurora-operator

Aurora topology를 관측하고, 고정된 두 PgBouncer(writer/reader)의 backend host를 안전하게 맞추는 Kubernetes operator.

topology가 바뀌어도 Kubernetes routing은 건드리지 않는다. Deployment와 Service는 고정이고, 바뀌는 것은 PgBouncer의 backend host뿐이다. → [ADR 0001](docs/decisions/0001-fixed-two-dataplanes.md) · [ADR 0002](docs/decisions/0002-topology-moves-backend-only.md)

---

## 현재

재개발 중이며 코드가 없다. **설계를 먼저 닫는다** — 문서에 타입과 시그니처가 없는 것은 짜지 않는다.

## 문서

**[docs/README.md](docs/README.md) 부터 읽는다.** 무엇부터 읽어야 하는지가 거기 있다.

| | |
|---|---|
| [docs/invariants.md](docs/invariants.md) | 어떤 diff가 거부되는가 |
| [docs/boundaries.md](docs/boundaries.md) | 각 계층이 무엇을 못 하는가 |
| [docs/build/plan.md](docs/build/plan.md) | 다음에 무엇을 하는가 |

## 라이선스

[Apache 2.0](LICENSE)
