#!/usr/bin/env bash
#
# live 하네스 사전 확인. Aurora 까지 경로가 살아 있는지 60 초 안에 답한다.
#
#   ./check.sh          경로만 확인한다. 비밀번호가 필요 없다
#   ./check.sh --query   로그인해서 관측 쿼리까지 돌린다
#
# 접속 정보는 psql 표준 환경변수로 받는다. 별도 규약을 만들지 않는다.
#
#   export PGHOST=<cluster>.cluster-<endpointDomain>
#   export PGPORT=5432 PGUSER=<user> PGDATABASE=postgres PGSSLMODE=require
#   read -rs PGPASSWORD && export PGPASSWORD     # --query 일 때만
#
set -uo pipefail

QUERY=0
[ "${1:-}" = "--query" ] && QUERY=1

ok=0; fail=0
pass() { printf '  \033[32mOK\033[0m   %s\n' "$1"; ok=$((ok+1)); }
bad()  { printf '  \033[31mFAIL\033[0m %s\n' "$1"; fail=$((fail+1)); }
info() { printf '       %s\n' "$1"; }
head2(){ printf '\n\033[1m%s\033[0m\n' "$1"; }

: "${PGHOST:?PGHOST 가 필요하다. 파일 상단 주석 참고}"
: "${PGPORT:=5432}"

head2 "대상"
info "$PGHOST:$PGPORT"

# ── ① 이름 해석 ───────────────────────────────────────────────────────────
head2 "① 이름 해석"
ADDR=$(dig +short "$PGHOST" 2>/dev/null | grep -E '^[0-9]+\.' | head -1)
if [ -z "$ADDR" ]; then
  bad "이름이 주소로 풀리지 않는다"
  info "RDS 엔드포인트는 공개 DNS 에 있다. 이름이나 DNS 설정을 확인한다"
  exit 1
fi
pass "$ADDR"
case "$ADDR" in
  10.*|192.168.*|172.1[6-9].*|172.2[0-9].*|172.3[01].*)
    info "사설 주소다. 정상" ;;
  *)
    info "공인 주소다. publiclyAccessible 클러스터일 수 있다" ;;
esac

# ── ② 도달 ───────────────────────────────────────────────────────────────
head2 "② 도달"
if nc -w 5 -z "$ADDR" "$PGPORT" 2>/dev/null; then
  pass "$ADDR:$PGPORT 열림"
else
  bad "$ADDR:$PGPORT 에 닿지 않는다"
  info "사내 네트워크인지 확인한다. VPN·사무실 회선이 경로를 만든다"
  exit 1
fi

# 대조군: 가짜 응답을 주는 중간 장비가 없는지 본다
CTRL_PORT=9999
[ "$PGPORT" = "$CTRL_PORT" ] && CTRL_PORT=9998
if nc -w 3 -z "$ADDR" "$CTRL_PORT" 2>/dev/null; then
  bad "닫힌 포트($CTRL_PORT)도 열렸다고 나온다"
  info "중간의 무엇인가가 가짜 응답을 준다. 이후 결과를 믿을 수 없다"
  exit 1
fi
pass "대조군 통과 (닫힌 포트는 닫혀 보인다)"

# ── ③ PostgreSQL 확인 ────────────────────────────────────────────────────
head2 "③ PostgreSQL 확인"
R=$(python3 - "$ADDR" "$PGPORT" <<'PY' 2>/dev/null
import socket, struct, sys
try:
    s = socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=8)
    s.sendall(struct.pack("!ii", 8, 80877103))   # SSLRequest. 인증 이전 단계다
    print(s.recv(1).decode("latin1"))
except Exception:
    print("")
PY
)
case "$R" in
  S) pass "PostgreSQL (SSL 지원)" ;;
  N) pass "PostgreSQL (SSL 미지원)" ;;
  *) bad "PostgreSQL 이 아니거나 응답이 없다"; exit 1 ;;
esac

# ── ④ 경로 MTU ───────────────────────────────────────────────────────────
head2 "④ 경로 MTU"
M=$(python3 - "$ADDR" "$PGPORT" <<'PY' 2>/dev/null
import socket, sys
try:
    s = socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=8)
    print(s.getsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG))
except Exception:
    print("")
PY
)
if [ -n "$M" ]; then
  pass "MSS $M (경로 MTU $((M+40)))"
  [ "$M" -lt 1400 ] && info "1500 보다 작다. 경로에 터널이 있다는 뜻이고 정상이다"
else
  info "측정하지 못했다"
fi

# ── ⑤ 관측 ───────────────────────────────────────────────────────────────
if [ "$QUERY" = "1" ]; then
  head2 "⑤ 관측"
  if ! command -v psql >/dev/null; then
    bad "psql 이 없다"
    info "brew install libpq  또는  docker run --rm -e PGHOST ... postgres:17-alpine psql"
  elif [ -z "${PGPASSWORD:-}" ]; then
    bad "PGPASSWORD 가 비어 있다"
    info "read -rs PGPASSWORD && export PGPASSWORD"
  else
    export PGSSLMODE="${PGSSLMODE:-require}"
    if psql -X -At -c "SELECT 1" >/dev/null 2>&1; then
      pass "로그인"
      printf '\n'
      psql -X -c "SELECT version();"
      psql -X -c "SELECT pg_is_in_recovery() AS in_recovery, inet_server_addr() AS addr;"
      psql -X -c "SELECT server_id, session_id, replica_lag_in_msec, last_update_timestamp
                    FROM aurora_replica_status() ORDER BY server_id;"
      psql -X -c "SELECT coalesce(
                    to_regproc('pg_catalog.get_blue_green_fast_switchover_metadata')::text,
                    '(없음)') AS bluegreen_metadata_func;"
    else
      bad "로그인 실패"
      info "$(psql -X -At -c 'SELECT 1' 2>&1 | head -2)"
    fi
  fi
fi

head2 "결과"
printf '  통과 %d · 실패 %d\n\n' "$ok" "$fail"
[ "$fail" -eq 0 ]
