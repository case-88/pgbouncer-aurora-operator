#!/usr/bin/env python3
"""structurizr 의 JSON export 를 읽어 view 마다 Mermaid flowchart 하나를 만든다.

    hack/diagrams.py <workspace.json> <출력 디렉터리>

Structurizr 자체 Mermaid exporter 는 점선 화살표·HTML 라벨·바깥 subgraph 를 만들어 GitHub 와 어두운 테마에서
읽기 어렵다. 이 스크립트는 같은 모델에서 다음 규칙으로 다시 그린다.

- 화살표는 실선, 라벨은 짧게. 긴 라벨은 ` · ` 에서 줄을 바꾼다.
- 사람은 둥근 상자, 외부 시스템은 회색, 우편함(Mailbox 태그)은 원통, 컴포넌트는 모서리 둥근 상자.
- 컨테이너 view 는 시스템을, 컴포넌트 view 는 컨테이너를, 배치 view 는 배치 노드를 subgraph 로 묶는다.
- 방향은 DSL 의 autolayout(lr/tb) 을 따른다.

표준 라이브러리만 쓴다.
"""
import json
import os
import re
import sys

WRAP = 18  # 이 글자 수를 넘는 라벨은 ` · ` 에서 줄을 바꾼다


def esc(text):
    """Mermaid 라벨 안에 못 들어가는 글자를 바꾼다."""
    return text.replace('"', "#quot;").replace("<", "&lt;").replace(">", "&gt;")


def wrap(text):
    """` · ` 를 경계로 WRAP 글자 안에 들어가게 줄을 나눈다."""
    if len(text) <= WRAP or " · " not in text:
        return text
    lines, cur = [], ""
    for part in text.split(" · "):
        cand = part if not cur else f"{cur} · {part}"
        if cur and len(cand) > WRAP:
            lines.append(cur)
            cur = part
        else:
            cur = cand
    lines.append(cur)
    return "<br/>".join(lines)


class Model:
    def __init__(self, ws):
        self.el = {}      # id -> dict(name, description, technology, tags, kind, parent)
        self.rel = {}     # id -> dict(source, destination, description)
        m = ws["model"]
        for p in m.get("people", []):
            self.add(p, "person", None)
        for s in m.get("softwareSystems", []):
            self.add(s, "system", None)
            for c in s.get("containers", []):
                self.add(c, "container", s["id"])
                for k in c.get("components", []):
                    self.add(k, "component", c["id"])
        for d in m.get("deploymentNodes", []):
            self.add_deploy(d, None)

    def add(self, e, kind, parent):
        self.el[e["id"]] = {
            "name": e["name"],
            "description": e.get("description", ""),
            "technology": e.get("technology", ""),
            "tags": set(e.get("tags", "").split(",")),
            "kind": kind,
            "parent": parent,
            "group": e.get("group", ""),
        }
        for r in e.get("relationships", []):
            self.rel[r["id"]] = {
                "source": r["sourceId"],
                "destination": r["destinationId"],
                "description": r.get("description", ""),
            }

    def add_deploy(self, d, parent):
        self.add(d, "node", parent)
        for c in d.get("children", []):
            self.add_deploy(c, d["id"])
        for ci in d.get("containerInstances", []):
            base = self.el[ci["containerId"]]
            inst = dict(ci, name=base["name"], description=base["description"], technology=base["technology"])
            inst["tags"] = ",".join(base["tags"])
            inst["group"] = ""   # 배치 노드가 이미 묶으므로 DSL group 은 잇지 않는다
            self.add(inst, "container", d["id"])
        for si in d.get("softwareSystemInstances", []):
            base = self.el[si["softwareSystemId"]]
            inst = dict(si, name=base["name"], description=base["description"], technology=base["technology"])
            inst["tags"] = ",".join(base["tags"])
            inst["group"] = ""
            self.add(inst, "system", d["id"])
        for i in d.get("infrastructureNodes", []):
            self.add(i, "infra", d["id"])


def node_label(e):
    parts = [f"<b>{esc(e['name'])}</b>"]
    if e["technology"]:
        parts.append(f"<i>{esc(e['technology'])}</i>")
    if e["description"]:
        parts.append(wrap(esc(e["description"])))
    return "<br/>".join(parts)


def node_line(nid, e):
    label = node_label(e)
    if e["kind"] == "person":
        return f'{nid}(["{label}"]):::person'
    if "Mailbox" in e["tags"]:
        return f'{nid}[("{label}")]:::mailbox'
    if "External" in e["tags"]:
        return f'{nid}["{label}"]:::external'
    if e["kind"] == "component":
        return f'{nid}("{label}"):::component'
    if e["kind"] == "infra":
        return f'{nid}["{label}"]:::infra'
    return f'{nid}["{label}"]:::container'


# 테마와 색은 지정하지 않는다. 뷰어(VS Code·Orca·GitHub)의 밝은/어두운 테마를 그대로 따르고, 손으로 그린 다른 그림과 톤을 맞춘다.
# 종류 구분은 모양(사람=stadium, 우편함=cylinder, component=rounded, 나머지=rect)과 외부 시스템의 점선 테두리로만 한다.
HEADER = [
    '%%{init: {"flowchart": {"curve": "basis"}}}%%',
]
CLASSES = [
    "classDef external stroke-dasharray: 6 4",
]


def direction(view):
    rd = (view.get("automaticLayout") or {}).get("rankDirection", "TopBottom")
    return {"TopBottom": "TB", "LeftRight": "LR", "BottomTop": "BT", "RightLeft": "RL"}.get(rd, "TB")


def render_view(model, view, scope_ids, group_kinds):
    """view 에 든 요소를 subgraph 로 묶어 Mermaid 로 만든다.

    scope_ids  : subgraph 로 그릴 부모 id 집합(컨테이너 view 의 시스템, 컴포넌트 view 의 컨테이너).
    group_kinds: 배치 view 처럼 부모 자체가 view 요소인 경우 재귀로 묶을 kind.
    DSL 의 `group "이름" { … }` 은 JSON 의 element.group 으로 오고, 같은 부모 아래 같은 group 은 subgraph 하나로 묶는다.
    """
    ids = [e["id"] for e in view.get("elements", [])]
    inview = set(ids)
    out = list(HEADER)
    out.append(f"flowchart {direction(view)}")
    out.extend("  " + c for c in CLASSES)
    emitted = set()
    group_ids = {}  # DSL group subgraph id 의 영숫자 몸통 -> 이 view 에서 쓴 횟수

    children = {}
    for i in ids:
        p = model.el[i]["parent"]
        children.setdefault(p, []).append(i)

    def emit_one(i, indent):
        e = model.el[i]
        if e["kind"] in group_kinds and (i in children or e["kind"] == "node"):
            title = esc(e["name"])
            if e["technology"]:
                title += f" · {esc(e['technology'])}"
            if e["description"]:
                title += f" — {esc(e['description'])}"
            out.append(f'{indent}subgraph g{i}["{title}"]')
            emit(i, indent + "  ")
            out.append(f"{indent}end")
            out.append(f"{indent}class g{i} group")
        else:
            out.append(f"{indent}{node_line('n' + i, e)}")
            emitted.add(i)

    def emit(parent, indent):
        """parent 의 자식을 그린다. DSL group 이 있는 자식은 group 이름별 subgraph 로 묶는다."""
        plain, grouped, order = [], {}, []
        for i in children.get(parent, []):
            g = model.el[i]["group"]
            if g:
                if g not in grouped:
                    grouped[g] = []
                    order.append(g)
                grouped[g].append(i)
            else:
                plain.append(i)
        for i in plain:
            emit_one(i, indent)
        for g in order:
            # 몸통은 한글 이름에서 parent id 만 남으므로 서로 다른 group 이 같아질 수 있다. 두 번째부터 순번을 붙인다.
            gid = "grp" + re.sub(r"[^0-9A-Za-z]", "", g + str(parent))
            seen = group_ids.get(gid, 0)
            group_ids[gid] = seen + 1
            if seen:
                gid = f"{gid}_{seen}"
            out.append(f'{indent}subgraph {gid}["{esc(g)}"]')
            for i in grouped[g]:
                emit_one(i, indent + "  ")
            out.append(f"{indent}end")
            out.append(f"{indent}class {gid} group")

    # 최상위: 부모가 view 밖이거나 없는 요소들. scope 부모는 subgraph 로 감싼다.
    for p in [p for p in children if p is None or p not in inview]:
        if p is not None and p in scope_ids:
            e = model.el[p]
            title = esc(e["name"])
            if e["technology"]:
                title += f" · {esc(e['technology'])}"
            out.append(f'  subgraph g{p}["{title}"]')
            emit(p, "    ")
            out.append("  end")
            out.append(f"  class g{p} group")
        else:
            emit(p, "  ")

    for r in view.get("relationships", []):
        rel = model.rel.get(r["id"])
        if not rel or rel["source"] not in inview or rel["destination"] not in inview:
            continue
        for end in (rel["source"], rel["destination"]):
            if end not in emitted:
                raise SystemExit(f"view {view['key']}: 관계 {r['id']} 의 끝 {end} 가 노드로 그려지지 않았다")
        label = wrap(esc(rel["description"]))
        if label:
            out.append(f'  n{rel["source"]} -->|"{label}"| n{rel["destination"]}')
        else:
            out.append(f'  n{rel["source"]} --> n{rel["destination"]}')
    return "\n".join(out) + "\n"


def main(path, outdir):
    ws = json.load(open(path, encoding="utf-8"))
    model = Model(ws)
    views = ws["views"]
    os.makedirs(outdir, exist_ok=True)
    made = []
    for v in views.get("systemContextViews", []):
        made.append((v["key"], render_view(model, v, set(), set())))
    for v in views.get("containerViews", []):
        made.append((v["key"], render_view(model, v, {v["softwareSystemId"]}, set())))
    for v in views.get("componentViews", []):
        made.append((v["key"], render_view(model, v, {v["containerId"]}, set())))
    for v in views.get("deploymentViews", []):
        made.append((v["key"], render_view(model, v, set(), {"node"})))
    for key, text in made:
        with open(os.path.join(outdir, f"{key}.mmd"), "w", encoding="utf-8") as f:
            f.write(text)
    print("\n".join(k for k, _ in made))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: diagrams.py <workspace.json> <outdir>")
    main(sys.argv[1], sys.argv[2])
