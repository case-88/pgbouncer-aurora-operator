#!/usr/bin/env bash
#
# config.yaml 하나로 e2e 환경을 세운다.
#
#   ./setup.sh                config.yaml 을 읽어 세운다
#   ./setup.sh -c other.yaml  다른 설정으로
#   ./setup.sh --teardown     지운다 (minikube 프로파일째)
#
# **이것은 배포가 아니라 테스트의 setup 이다.** e2e 러너가 생기면 이 순서가 그대로
# 러너 안으로 들어간다. 그때까지 손으로 부르는 참조 구현이다. README 의 "e2e setup 명세".
#
set -uo pipefail

CFG="config.yaml"; TEARDOWN=0
while [ $# -gt 0 ]; do
  case "$1" in
    -c|--config) CFG="$2"; shift 2 ;;
    --teardown)  TEARDOWN=1; shift ;;
    *) echo "모르는 인자: $1"; exit 2 ;;
  esac
done

cd "$(dirname "$0")"
step=0
head2(){ step=$((step+1)); printf '\n\033[1m%d. %s\033[0m\n' "$step" "$1"; }
ok()   { printf '  \033[32mOK\033[0m   %s\n' "$1"; }
bad()  { printf '  \033[31mFAIL\033[0m %s\n' "$1"; }
info() { printf '       %s\n' "$1"; }
die()  { bad "$1"; [ $# -gt 1 ] && info "$2"; exit 1; }

[ -f "$CFG" ] || die "$CFG 가 없다" "cp config.example.yaml config.yaml 후 값을 채운다"

# ── 설정 읽기 ─────────────────────────────────────────────────────────────
# yq 를 요구하지 않는다. python3 + PyYAML 로 읽는다.
python3 -c 'import yaml' 2>/dev/null || die "python3 에서 PyYAML 을 불러오지 못했다" "python3 -m pip install pyyaml"
CFG_VARS=$(python3 - "$CFG" <<'PY'
import sys, yaml, shlex
d = yaml.safe_load(open(sys.argv[1])) or {}
def g(path, default=""):
    cur = d
    for k in path.split("."):
        if not isinstance(cur, dict) or k not in cur or cur[k] is None: return default
        cur = cur[k]
    return cur
out = {
  "AWS_PROFILE_CFG": g("aws.profile"),
  "AWS_REGION_CFG":  g("aws.region"),
  "CLUSTER_ID":      g("aurora.clusterIdentifier"),
  "ENDPOINT_DOMAIN": g("aurora.endpointDomain"),
  "PORT":            str(g("aurora.port", 5432)),
  "DATABASE":        g("aurora.database", "postgres"),
  "MANAGER_SECRET":  g("aurora.managerSecretName", "pgba-manager"),
  "USERLIST_SECRET": g("aurora.userlistSecretName", "pgba-userlist"),
  "MK_PROFILE":      g("minikube.profile", "pgba-e2e"),
  "MK_DRIVER":       g("minikube.driver", "docker"),
  "MK_SUBNET":       g("minikube.subnet"),
  "MK_K8S":          g("minikube.kubernetesVersion"),
  "NAMESPACE":       g("minikube.namespace", "pgba-e2e"),
  "CR_NAME":         g("minikube.crName", "e2e"),
  "OPERATOR_IMAGE":  g("minikube.operatorImage", "pgbouncer-aurora-operator:e2e"),
  "PGBOUNCER_IMAGE": g("minikube.pgbouncerImage"),
}
for k, v in out.items():
    print(f"{k}={shlex.quote(str(v))}")
PY
) || die "$CFG 를 읽지 못했다"
eval "$CFG_VARS"

# manager 는 자기 namespace 에 선다(deploy/manager.yaml 고정). CR 은 minikube.namespace 에.
MANAGER_NS="pgbouncer-aurora-system"

# ── teardown ──────────────────────────────────────────────────────────────
if [ "$TEARDOWN" = "1" ]; then
  head2 "teardown"
  minikube delete -p "$MK_PROFILE" 2>&1 | tail -2 || die "프로파일 '$MK_PROFILE' 삭제 실패"
  ok "프로파일 '$MK_PROFILE' 제거"
  info "AWS 자원은 건드리지 않았다"
  exit 0
fi

printf '\033[1mconfig\033[0m  %s\n' "$CFG"
printf '        프로파일 %s · namespace %s · CR %s\n' "$MK_PROFILE" "$NAMESPACE" "$CR_NAME"

# ── 1. 필수값 ─────────────────────────────────────────────────────────────
head2 "설정 검증"
for kv in CLUSTER_ID:aurora.clusterIdentifier ENDPOINT_DOMAIN:aurora.endpointDomain \
          AWS_PROFILE_CFG:aws.profile AWS_REGION_CFG:aws.region; do
  v=${kv%%:*}
  [ -n "${!v}" ] || die "$CFG 의 ${kv#*:} 가 비어 있다"
done
ok "필수값 있음"

# ── 2. Aurora 도달 ────────────────────────────────────────────────────────
head2 "Aurora 도달 확인"
export PGHOST="${CLUSTER_ID}.cluster-${ENDPOINT_DOMAIN}" PGPORT="$PORT"
if ./check.sh >/tmp/pgba-check.$$ 2>&1; then
  ok "$PGHOST:$PORT"
else
  cat /tmp/pgba-check.$$; rm -f /tmp/pgba-check.$$
  die "Aurora 에 닿지 않는다" "사내 네트워크인지 확인한다. README 의 '네트워크 전제'"
fi
rm -f /tmp/pgba-check.$$

# ── 3. AWS 세션 ───────────────────────────────────────────────────────────
head2 "AWS 세션"
if ! aws sts get-caller-identity --profile "$AWS_PROFILE_CFG" >/dev/null 2>&1; then
  die "SSO 세션이 없다" "aws sso login --profile $AWS_PROFILE_CFG"
fi
ok "profile=$AWS_PROFILE_CFG"

# ── 4. minikube ───────────────────────────────────────────────────────────
head2 "minikube"
if minikube status -p "$MK_PROFILE" >/dev/null 2>&1; then
  ok "이미 있다 ($MK_PROFILE). 재사용한다"
else
  args=(start -p "$MK_PROFILE" --driver="$MK_DRIVER")
  [ -n "$MK_SUBNET" ] && args+=(--subnet="$MK_SUBNET")
  [ -n "$MK_K8S" ]    && args+=(--kubernetes-version="$MK_K8S")
  info "minikube ${args[*]}"
  minikube "${args[@]}" >/dev/null 2>&1 || die "minikube 생성 실패" "minikube ${args[*]} 를 직접 실행해 원인을 본다"
  ok "생성됨"
fi
KCTL=(kubectl --context "$MK_PROFILE")
NODE_CIDR=$(docker network inspect "$MK_PROFILE" --format '{{range .IPAM.Config}}{{.Subnet}}{{end}}' 2>/dev/null)
[ -n "$NODE_CIDR" ] && info "노드 대역 $NODE_CIDR"

# ── 5. pod 에서 도달 ──────────────────────────────────────────────────────
head2 "pod 에서 Aurora 도달"
# 상대가 PostgreSQL 인지는 2 단계(check.sh)가 랩탑에서 이미 확인했다.
# 여기서 볼 것은 **pod 도 같은 곳에 닿는가** 하나뿐이다.
R=$("${KCTL[@]}" run pgba-probe --rm -i --restart=Never --image=busybox:1.36 --command -- \
      sh -c "nc -w 5 -z $PGHOST $PORT && echo PGBA_REACH_OK || echo PGBA_REACH_NG" 2>/dev/null)
case "$R" in
  *PGBA_REACH_OK*) ok "pod → $PGHOST:$PORT" ;;
  *PGBA_REACH_NG*) die "pod 에서 닿지 않는다" "노드 대역($NODE_CIDR)이 VPC 와 겹치는지 본다. minikube.subnet 을 바꾼다" ;;
  *)               die "프로브가 응답하지 않았다" "kubectl --context $MK_PROFILE run 이 되는지 본다" ;;
esac

# ── 6. namespace ──────────────────────────────────────────────────────────
head2 "namespace"
for ns in "$NAMESPACE" "$MANAGER_NS"; do
  "${KCTL[@]}" get ns "$ns" >/dev/null 2>&1 || "${KCTL[@]}" create ns "$ns" >/dev/null \
    || die "$ns namespace 생성 실패"
  ok "$ns"
done

# ── 7. AWS 자격증명 Secret ────────────────────────────────────────────────
head2 "AWS 자격증명 Secret"
info "manager 가 LoadDefaultConfig 로 찾는다. pod 에는 IMDS 도 ~/.aws 도 없다"
if aws configure export-credentials --profile "$AWS_PROFILE_CFG" --format env-no-export 2>/dev/null \
   | "${KCTL[@]}" create secret generic aws-creds -n "$MANAGER_NS" \
       --from-env-file=/dev/stdin --dry-run=client -o yaml \
   | "${KCTL[@]}" apply -f - >/dev/null 2>&1; then
  ok "aws-creds ($MANAGER_NS)"
  "${KCTL[@]}" patch secret aws-creds -n "$MANAGER_NS" \
      -p "{\"stringData\":{\"AWS_REGION\":\"$AWS_REGION_CFG\"}}" >/dev/null 2>&1 \
    || die "aws-creds 에 AWS_REGION 을 넣지 못했다"
  info "AWS_REGION=$AWS_REGION_CFG 추가"
  info "SSO 세션이 끝나면 낡는다. 그때 setup 을 다시 돌린다"
else
  die "자격증명을 뽑지 못했다" "aws sso login --profile $AWS_PROFILE_CFG"
fi

# ── 8. DB Secret ──────────────────────────────────────────────────────────
head2 "DB Secret"
if "${KCTL[@]}" get secret "$MANAGER_SECRET" -n "$NAMESPACE" >/dev/null 2>&1; then
  ok "$MANAGER_SECRET 이미 있다"
else
  info "$MANAGER_SECRET 이 없다. Aurora 관측 계정과 PgBouncer 콘솔 계정을 따로 입력한다"
  printf '       Aurora discovery username: '; read -r DBU
  printf '       Aurora discovery password: '; read -rs DBP; echo
  printf '       PgBouncer admin username: '; read -r ADU
  printf '       PgBouncer admin password: '; read -rs ADP; echo
  printf '       PgBouncer stats username: '; read -r STU
  printf '       PgBouncer stats password: '; read -rs STP; echo
  for v in DBU DBP ADU ADP STU STP; do
    [ -n "${!v}" ] || die "계정 이름과 비밀번호를 모두 입력해야 한다"
  done
  printf 'discovery_username=%s\ndiscovery_password=%s\nadmin_username=%s\nadmin_password=%s\nstats_username=%s\nstats_password=%s\n' \
      "$DBU" "$DBP" "$ADU" "$ADP" "$STU" "$STP" |
    "${KCTL[@]}" create secret generic "$MANAGER_SECRET" -n "$NAMESPACE" \
      --from-env-file=/dev/stdin >/dev/null || die "$MANAGER_SECRET 생성 실패"
  unset DBP ADP STP
  ok "$MANAGER_SECRET 생성"
fi
# 값이 있는 키의 이름만 출력한다.
KEYS=$("${KCTL[@]}" get secret "$MANAGER_SECRET" -n "$NAMESPACE" -o go-template='{{range $k, $v := .data}}{{if $v}}{{$k}} {{end}}{{end}}') || die "$MANAGER_SECRET 조회 실패"
for k in discovery_username discovery_password admin_username admin_password stats_username stats_password; do
  case " $KEYS " in *" $k "*) ;; *) die "$MANAGER_SECRET 에 $k 가 없거나 비어 있다" "kubectl --context $MK_PROFILE -n $NAMESPACE delete secret $MANAGER_SECRET 후 다시 setup" ;; esac
done
ok "$MANAGER_SECRET 필수 키 6개 확인"
if "${KCTL[@]}" get secret "$USERLIST_SECRET" -n "$NAMESPACE" >/dev/null 2>&1; then
  ok "$USERLIST_SECRET 이미 있다"
else
  info "$USERLIST_SECRET 이 없다. userlist에는 PgBouncer admin·stats 계정만 실린다"
  info "앱 사용자를 넣으려면:"
  info "kubectl --context $MK_PROFILE create secret generic $USERLIST_SECRET -n $NAMESPACE \\"
  info "  --from-file=userlist.txt=<경로>"
fi

# ── 9. 이미지 ─────────────────────────────────────────────────────────────
head2 "이미지"
NODE_ARCH=$("${KCTL[@]}" get nodes -o jsonpath='{.items[0].status.nodeInfo.architecture}' 2>/dev/null)
[ -n "$NODE_ARCH" ] || die "노드 아키텍처를 읽지 못했다" "kubectl --context $MK_PROFILE get nodes 가 되는지 본다"
info "build: $OPERATOR_IMAGE (linux/$NODE_ARCH)"
if (cd ../.. && make image IMAGE="$OPERATOR_IMAGE" PLATFORM="linux/$NODE_ARCH" >/dev/null 2>&1); then
  ok "빌드"
else
  die "빌드 실패" "cd ../.. && make image IMAGE=$OPERATOR_IMAGE PLATFORM=linux/$NODE_ARCH 로 원인을 본다"
fi
minikube image load -p "$MK_PROFILE" "$OPERATOR_IMAGE" >/dev/null 2>&1 \
  && ok "load" || die "image load 실패"
info "manager 와 agent 가 같은 이미지다 (D-50)"

# ── 10. CRD + manager ─────────────────────────────────────────────────────
head2 "CRD 와 manager"
"${KCTL[@]}" apply --server-side -f ../../deploy/crd.yaml >/dev/null 2>&1 \
  && ok "CRD" || die "CRD 적용 실패"

# manager.yaml 에는 envFrom 이 없다. setup 이 자격증명 Secret 을 물려 준다.
sed "s#image: IMAGE#image: $OPERATOR_IMAGE#" ../../deploy/manager.yaml \
  | python3 -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin) if d]
for d in docs:
    if d.get("kind") == "Deployment":
        for c in d["spec"]["template"]["spec"]["containers"]:
            c.setdefault("envFrom", []).append({"secretRef": {"name": "aws-creds"}})
print(yaml.safe_dump_all(docs))' \
  | "${KCTL[@]}" apply -f - >/dev/null 2>&1 \
  && ok "manager ($MANAGER_NS) · envFrom: aws-creds 주입" || die "manager 적용 실패"

# **이미지 태그가 같으면 apply 만으로는 새 이미지가 안 뜬다.** Deployment spec 이
# 그대로라 k8s 가 변화를 못 본다. load 한 이미지를 반드시 반영시킨다.
"${KCTL[@]}" -n "$MANAGER_NS" rollout restart deploy/pgbouncer-aurora-operator >/dev/null 2>&1 \
  && ok "rollout restart (같은 태그로 새 이미지를 올렸으므로)" || die "rollout restart 실패"
if "${KCTL[@]}" -n "$MANAGER_NS" rollout status deploy/pgbouncer-aurora-operator --timeout=90s >/dev/null 2>&1; then
  ok "manager 기동"
else
  bad "manager 가 Ready 가 되지 않았다"
  "${KCTL[@]}" -n "$MANAGER_NS" get pods --no-headers 2>/dev/null | sed 's/^/       /'
  info "kubectl --context $MK_PROFILE -n $MANAGER_NS describe pod -l app.kubernetes.io/name=pgbouncer-aurora-operator"
  exit 1
fi

"${KCTL[@]}" apply -n "$NAMESPACE" -f ../../deploy/agent-rbac.yaml >/dev/null 2>&1 \
  && ok "agent RBAC ($NAMESPACE)" || die "agent RBAC 적용 실패"

# ── 11. CR ────────────────────────────────────────────────────────────────
head2 "CR"
python3 - "$CR_NAME" "$NAMESPACE" "$MANAGER_SECRET" "$USERLIST_SECRET" \
          "$CLUSTER_ID" "$ENDPOINT_DOMAIN" "$PORT" "$DATABASE" "$PGBOUNCER_IMAGE" <<'PY' > /tmp/pgba-cr.$$ || { rm -f /tmp/pgba-cr.$$; die "CR 렌더 실패"; }
import sys, yaml
name, ns, msec, usec, cid, dom, port, db, pgb = sys.argv[1:10]
d = yaml.safe_load(open("../../deploy/example-cr.yaml"))
d["metadata"] = {"name": name, "namespace": ns}
d["spec"]["secrets"] = {"manager": msec, "user": usec}
d["spec"]["discovery"].update({
    "clusterName": cid, "endpointDomain": dom, "port": int(port), "database": db})
d["spec"]["agent"].pop("image", None)          # 비우면 manager 이미지를 쓴다
if pgb: d["spec"]["pgbouncer"]["image"] = pgb
print(yaml.safe_dump(d, allow_unicode=True, sort_keys=False))
PY
if CR_OUT=$("${KCTL[@]}" apply -f /tmp/pgba-cr.$$ 2>&1); then
  ok "$NAMESPACE/$CR_NAME"
  [ -z "$PGBOUNCER_IMAGE" ] && info "minikube.pgbouncerImage 가 비어 example 값을 쓴다"
else
  rm -f /tmp/pgba-cr.$$
  bad "CR 적용 실패"; printf '%s\n' "$CR_OUT" | head -3
  exit 1
fi
rm -f /tmp/pgba-cr.$$

# ── 끝 ────────────────────────────────────────────────────────────────────
printf '\n\033[1m준비됨\033[0m\n'
printf '  kubectl --context %s -n %s get pods\n' "$MK_PROFILE" "$NAMESPACE"
printf '  kubectl --context %s -n %s logs deploy/pgbouncer-aurora-operator -f\n' "$MK_PROFILE" "$MANAGER_NS"
printf '  ./setup.sh --teardown\n\n'
