#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

COMMON_SET=(
  --set skipCRDCheck=true
  --set discovery.clusterName=pg-poc
  --set discovery.domainName=example.ap-northeast-2.rds.amazonaws.com
  --set pgbouncer.image=db/pgbouncer:1.25.2
)

expect_fail() {
  local name="$1"
  shift
  echo "==> expect fail: ${name}"
  if "$@" >/tmp/pgbouncer-aurora-helm-expected-fail.out 2>&1; then
    echo "expected failure but command succeeded: ${name}" >&2
    cat /tmp/pgbouncer-aurora-helm-expected-fail.out >&2
    exit 1
  fi
}

echo "==> helm dependency build"
helm dependency build charts/pgbouncer-aurora --skip-refresh

echo "==> helm lint crds"
helm lint charts/pgbouncer-aurora-crds

echo "==> helm lint operator"
helm lint charts/pgbouncer-aurora-operator

echo "==> helm lint instance"
helm lint charts/pgbouncer-aurora "${COMMON_SET[@]}"

echo "==> template crds keep on"
helm template pgbouncer-aurora-crds charts/pgbouncer-aurora-crds >/tmp/pgbouncer-aurora-crds-keep.yaml
grep -q "helm.sh/resource-policy: keep" /tmp/pgbouncer-aurora-crds-keep.yaml

echo "==> template crds keep off"
helm template pgbouncer-aurora-crds charts/pgbouncer-aurora-crds --set resourcePolicy.keep=false >/tmp/pgbouncer-aurora-crds-delete.yaml
if grep -q "helm.sh/resource-policy: keep" /tmp/pgbouncer-aurora-crds-delete.yaml; then
  echo "resource-policy keep should not render when resourcePolicy.keep=false" >&2
  exit 1
fi

echo "==> template shared operator"
helm template shared charts/pgbouncer-aurora-operator --namespace db-pgbouncer >/tmp/pgbouncer-aurora-operator.yaml
grep -q -- '--leader-election-id=$(LEADER_ELECTION_ID)' /tmp/pgbouncer-aurora-operator.yaml
grep -q 'value: "shared-pgbouncer-aurora-operator"' /tmp/pgbouncer-aurora-operator.yaml

echo "==> template shared instance"
helm template pg-poc charts/pgbouncer-aurora --namespace db-pgbouncer "${COMMON_SET[@]}" >/tmp/pgbouncer-aurora-instance.yaml
grep -q "kind: PgBouncerAurora" /tmp/pgbouncer-aurora-instance.yaml
grep -q 'name: "pgbouncer-operator-db-auth"' /tmp/pgbouncer-aurora-instance.yaml

echo "==> template dedicated instance"
helm template pg-poc charts/pgbouncer-aurora --namespace db-pgbouncer "${COMMON_SET[@]}" \
  --set operator.enabled=true >/tmp/pgbouncer-aurora-dedicated.yaml
grep -q 'name: WATCH_NAMES' /tmp/pgbouncer-aurora-dedicated.yaml
grep -q 'value: "pg-poc"' /tmp/pgbouncer-aurora-dedicated.yaml

echo "==> template ExternalSecret mode"
helm template pg-poc charts/pgbouncer-aurora --namespace db-pgbouncer "${COMMON_SET[@]}" \
  --set operatorAuth.existingSecretName= \
  --set operatorAuth.externalSecret.enabled=true \
  --set operatorAuth.externalSecret.secretStoreRef.name=main-store \
  --set operatorAuth.externalSecret.remoteRefs.username.key=/db/user \
  --set operatorAuth.externalSecret.remoteRefs.password.key=/db/pass \
  --set userlist.existingSecretName= \
  --set userlist.externalSecret.enabled=true \
  --set userlist.externalSecret.secretStoreRef.name=main-store \
  --set userlist.externalSecret.remoteRefs.userlist.key=/db/userlist \
  >/tmp/pgbouncer-aurora-externalsecret.yaml
grep -q "kind: ExternalSecret" /tmp/pgbouncer-aurora-externalsecret.yaml
grep -q "secretKey: userlist.txt" /tmp/pgbouncer-aurora-externalsecret.yaml

expect_fail "CRD check without skipCRDCheck" \
  helm template pg-poc charts/pgbouncer-aurora --namespace db-pgbouncer \
    --set discovery.clusterName=pg-poc \
    --set discovery.domainName=example.ap-northeast-2.rds.amazonaws.com \
    --set pgbouncer.image=db/pgbouncer:1.25.2

expect_fail "operatorAuth mutual exclusion" \
  helm template pg-poc charts/pgbouncer-aurora --namespace db-pgbouncer "${COMMON_SET[@]}" \
    --set operatorAuth.create=true \
    --set operatorAuth.values.username=mon \
    --set operatorAuth.values.password=pw

echo "helm check ok"
