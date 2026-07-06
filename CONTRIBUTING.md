# Contributing

This project publishes versioned releases. The `PgBouncerAurora` API is
`v1alpha1`.

## Architecture & Code Layout

The reconcile pipeline has three layers: **observe → decide → apply**.
`Reconcile` is a thin conductor that calls the layers in order; scenario
logic never lives in its body.

- **Observe** — `internal/controller/snapshot.go` assembles one snapshot per
  tick (SQL discovery, monitor health, missing-instance debounce). Nothing is
  mutated during observation.
- **Decide** — the `internal/planner` package. Pure functions with no
  Kubernetes API access: snapshot in, desired routing state out. Files are
  split by topology scenario (`failover.go`, `reader_fallback.go`,
  `reader_add.go`, `reader_remove.go`, `traffic.go`).
- **Apply** — the `internal/controller` package. All Kubernetes writes happen
  here. The apply ordering rules (fallback selector first, live pod labels,
  deployment templates, cleanup, role services last) exist only in
  `applyPlan` in `controller/apply.go`.

Matching file names across `planner/` and `controller/` (for example
`failover.go`) are intentional vertical alignment: the planner side decides
*what should be*, the controller side executes *what to change*. One known
exception: the failover fast path and window recomputation live in
`controller/failover.go` because they need live observations (pod ready
counts) that a pure planner cannot make.

Rules that keep the boundaries honest:

- Merge precedence is stated once, in `planner/plan.go`:
  `traffic=none` > failover desired state > reader fallback > health policy >
  default `traffic=false`. Scenario modules must not overwrite each other's
  results ad hoc.
- A scenario module reads the snapshot and contributes only its own slice of
  desired state; it never calls into another scenario's internals.
- Predicates shared by both sides (debounce, retention, failover window)
  live in `internal/domain` — never duplicate them per package.
- `healthy` means the monitor probe succeeded, nothing else. Pod readiness is
  a separate signal (`PodsReady`); a reader serves traffic only with both.
- New topology scenarios (a Blue/Green switch handler, for example) follow the
  same vertical alignment: a decision file in `planner/`, execution code in
  `controller/`.

## Pull Requests

- Keep changes focused.
- Use short branches such as `feat/...`, `fix/...`, `docs/...`, or `chore/...`.
- Explain user-visible behavior, CRD, or manifest changes in the PR body.
- Add or update tests when controller, planner, discovery, monitor, or rendering
  behavior changes.
- Update README examples or configuration tables when user-facing options
  change.

## Local Checks

Run the relevant checks before opening a PR:

```bash
go test -count=1 ./...
go vet ./...
go run golang.org/x/vuln/cmd/govulncheck@latest ./...
```

For Docker changes:

```bash
docker buildx build --platform linux/amd64 -t pgbouncer-aurora-operator:dev --load .
```

The helper script is also available:

```bash
./hack/check.sh
```

## Versioning

Release tags use:

```text
vMAJOR.MINOR.PATCH[-PRERELEASE]
```

Examples:

- `v0.1.0`
- `v0.1.1`
- `v0.2.0`
- `v0.2.0-alpha.1`

Rules:

- `v0.x` is unstable; breaking changes are allowed but must be documented.
- Do not move or reuse released Git tags.
- Do not push different images to an existing release image tag.
- Prefer explicit version tags in documentation and examples.
- Keep Git tag, GitHub Release, Quay image tag, and raw manifest URLs aligned.

## When To Cut A New Release

Cut a new release when an installable artifact changes:

- operator code
- CRD schema
- deployment manifests
- Quay image
- install flow based on versioned raw GitHub URLs

README wording-only changes usually do not need a new release.

## Release Checklist

1. Open a release PR and pass the repository ruleset requirements.
2. Merge the release PR to `main`.
3. From the merged `main` commit, run tests and vulnerability checks.
4. Create and push the release Git tag for that exact commit.
5. Build and push the multi-arch Quay image from the tagged commit.
6. Verify the image with `docker buildx imagetools inspect`.
7. Verify the raw CRD URL for the tag returns HTTP 200.
8. Create a GitHub Release for the tag, including the image tag/digest and raw
   CRD URL.

## Security

- Never commit real credentials, private keys, or production endpoints.
- Keep example secrets as placeholders only.
- Do not commit local `example/` manifests with real environment values.
- The status endpoint exposes topology metadata; production deployments should
  restrict access.
