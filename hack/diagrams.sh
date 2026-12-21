#!/usr/bin/env bash
# .blueprint/workspace.dsl 하나에서 정적 구조 그림을 뽑고, 저장된 결과와 문서에 붙인 블록이 그것과 같은지 검사한다.
#
#   hack/diagrams.sh export   .blueprint/diagrams/<view>.mmd 를 다시 만든다
#   hack/diagrams.sh check    (1) workspace.dsl 검증 (2) 임시 디렉터리에 다시 export해 저장된 .mmd와 비교
#                             (3) 저장된 .mmd마다 문서에 <!-- diagram: diagrams/<view>.mmd --> 참조가 정확히 한 번 있고
#                                 그 다음 ```mermaid 블록이 파일과 같은지 비교
#
# 흐름: structurizr export -format json  →  hack/diagrams.py 가 view 마다 Mermaid flowchart 를 만든다.
# Structurizr 자체 Mermaid exporter 는 쓰지 않는다(점선·HTML 라벨·겹침). 규칙은 .blueprint/02-constraints.md 에 있다.
set -euo pipefail
cd "$(dirname "$0")/.."

DSL=.blueprint/workspace.dsl
OUT=.blueprint/diagrams
WANT=2026.06.28   # structurizr version 이 "structurizr: <WANT>" 를 찍어야 한다

require_tool() {
  command -v structurizr >/dev/null || { echo "structurizr 가 없다. brew install structurizr" >&2; exit 2; }
  command -v python3 >/dev/null || { echo "python3 가 없다" >&2; exit 2; }
  local have
  have=$(structurizr version 2>&1 | sed -n 's/.*structurizr: \([0-9.]*\).*/\1/p')
  [ "$have" = "$WANT" ] || { echo "structurizr $have 가 설치돼 있다. 이 저장소는 $WANT 로 고정한다" >&2; exit 2; }
}

# $1 = 출력 디렉터리. DSL → JSON → view 별 <view>.mmd. 임시 디렉터리에 전부 만든 뒤에만 $1 의 .mmd 를 바꾼다.
export_to() {
  local dir=$1 tmp
  tmp=$(mktemp -d)
  trap "rm -rf '$tmp'" EXIT
  structurizr export -workspace "$DSL" -format json -output "$tmp" >/dev/null
  python3 hack/diagrams.py "$tmp"/*.json "$tmp/mmd" >/dev/null
  mkdir -p "$dir"
  rm -f "$dir"/*.mmd
  mv "$tmp"/mmd/*.mmd "$dir"/
}

export_all() {
  require_tool
  export_to "$OUT"
  ls "$OUT"
}

check() {
  require_tool
  local fail=0 tmp f view docs doc target

  # (1) DSL 자체가 유효한가
  structurizr validate -workspace "$DSL" >/dev/null 2>&1 || { echo "DSL INVALID  $DSL"; return 1; }

  # (2) DSL 이 바뀌었는데 export 를 안 했는가
  tmp=$(mktemp -d)
  export_to "$tmp"
  for f in "$tmp"/*.mmd; do
    view=$(basename "$f")
    if [ ! -f "$OUT/$view" ]; then
      echo "NOT EXPORTED  $OUT/$view  (hack/diagrams.sh export 를 실행하라)"; fail=1
    elif ! diff -q "$f" "$OUT/$view" >/dev/null; then
      echo "STALE  $OUT/$view  (workspace.dsl 이 바뀌었다. hack/diagrams.sh export 를 실행하라)"; fail=1
    fi
  done
  for f in "$OUT"/*.mmd; do
    view=$(basename "$f")
    [ -f "$tmp/$view" ] || { echo "ORPHAN  $OUT/$view  (DSL 에 없는 view)"; fail=1; }
  done
  rm -rf "$tmp"

  # (3) 저장된 view 마다 문서 참조가 정확히 한 번이고, 그 블록이 파일과 같은가
  for f in "$OUT"/*.mmd; do
    target="diagrams/$(basename "$f")"
    docs=$(grep -rlx --include='*.md' -- "<!-- diagram: $target -->" .blueprint || true)
    case $(printf '%s\n' "$docs" | sed '/^$/d' | wc -l | tr -d ' ') in
      0) echo "UNREFERENCED  $target  (문서에 marker 가 없다)"; fail=1; continue ;;
      1) ;;
      *) echo "MULTI-REFERENCED  $target  in: $docs"; fail=1; continue ;;
    esac
    doc=$docs
    if ! awk -v t="$target" '
          $0 == ("<!-- diagram: " t " -->") { want = 1; next }
          want == 1                        { if ($0 != "```mermaid") exit 1; want = 2; next }
          want == 2 && /^```/              { want = 3; exit }
          want == 2                        { print }
          END                              { if (want != 3) exit 1 }
        ' "$doc" | diff -q - "$f" >/dev/null; then
      echo "MISMATCH  $doc  <->  $f  (export 결과를 블록에 다시 붙여라)"; fail=1
    fi
  done

  [ "$fail" -eq 0 ] && echo "diagrams: OK"
  return "$fail"
}

case "${1:-}" in
  export) export_all ;;
  check)  check ;;
  *) echo "usage: $0 export|check" >&2; exit 2 ;;
esac
