# -*- coding: utf-8 -*-
# Interactive whole-program call-flow map (rooted at manager.main) with a
# floating "?" popover per function: role / params / when-called / callers.
import collections
import html
import json
import pathlib
import sys

REPO = pathlib.Path(sys.argv[1]).resolve()
GRAPH = pathlib.Path(sys.argv[2]).resolve()
DESCRIPTIONS = pathlib.Path(sys.argv[3]).resolve()

G = json.load(GRAPH.open(encoding="utf-8"))
NODES = G["nodes"]
EDGES = [tuple(e) for e in G["edges"]]
try:
    RAW = json.load(DESCRIPTIONS.open(encoding="utf-8"))  # id -> {role,when,params} | str
except Exception:
    RAW = {}

adj = collections.defaultdict(list)
callers = collections.defaultdict(set)
for a, b in EDGES:
    adj[a].append(b); callers[b].add(a)
for k in adj: adj[k] = sorted(set(adj[k]))

# runtime-loop boundary
adj["manager.run"] = [x for x in adj.get("manager.run", []) if not x.endswith(".Start")] + ["__mgrstart"]
NODES["__mgrstart"] = {"id": "__mgrstart", "label": "manager.Start(signals)", "pkg": "ext", "recv": "", "file": "", "line": 0}
adj["__mgrstart"] = ["runtime.Reconciler.Reconcile", "observe.ObservationCoordinator.Start", "runtime.Scheduler.Start", "runtime.RDSWorker.Start", "web.Server.Start"]
for L in adj["__mgrstart"]:
    callers[L].add("__mgrstart")

ROOT = "manager.main"
parent = {ROOT: None}; order = [ROOT]; q = collections.deque([ROOT])
while q:
    n = q.popleft()
    for c in adj.get(n, []):
        if c not in parent:
            parent[c] = n; order.append(c); q.append(c)
tree_children = collections.defaultdict(list)
for n in order:
    if parent[n] is not None:
        tree_children[parent[n]].append(n)

PKG_COLOR = {"manager":"op","runtime":"op","observe":"svc","control":"cr","apply":"wl",
             "agent":"cfg","v1alpha1":"muted","ext":"muted","web":"svc","logging":"muted","contract":"cfg"}
LOOP = {"runtime.Reconciler.Reconcile","observe.ObservationCoordinator.Start","runtime.Scheduler.Start","runtime.RDSWorker.Start","web.Server.Start"}
PREOPEN = {ROOT,"manager.run","__mgrstart","runtime.Reconciler.Reconcile","runtime.Scheduler.Start",
           "runtime.RDSWorker.Start","observe.ObservationCoordinator.Start","observe.Observer.Observe","control.Decide","apply.Apply"}

def esc(s): return html.escape(str(s))
def node_label(n):
    if n == "__mgrstart": return "manager.Start(signals) ⟳"
    nd = NODES[n]; r = nd.get("recv", "")
    return (r + "." if r else "") + nd["label"]

# INFO map for popovers
INFO = {}
for n in order:
    if n not in RAW: continue
    v = RAW[n]
    if isinstance(v, str): v = {"role": v, "when": "", "params": ""}
    cs = sorted(callers.get(n, set()))
    cs = [c for c in cs if c != "__mgrstart"]
    INFO[n] = {"r": v.get("role",""), "w": v.get("when",""), "p": v.get("params",""), "c": cs}

def render(n, depth):
    nd = NODES.get(n, {"pkg":"muted","file":"","line":0,"label":n})
    pkg = nd.get("pkg","muted"); color = PKG_COLOR.get(pkg,"muted")
    kids = tree_children.get(n, [])
    lab = esc(node_label(n))
    badge = f'<span class="pk pk-{color}">{esc(pkg)}</span>'
    src = ""
    if nd.get("file"):
        src = f'<a class="src" href="../{esc(nd["file"])}#L{nd["line"]}" title="{esc(nd["file"])}:{nd["line"]}">{esc(nd["file"].split("/")[-1])}:{nd["line"]}</a>'
    loopcls = " loop" if n in LOOP else ""
    qbtn = f'<button class="q" type="button" data-id="{esc(n)}" aria-label="설명">?</button>' if n in INFO else ''
    head = f'{badge}<span class="lab{loopcls}">{lab}</span>{qbtn}{src}'
    if not kids:
        return f'<li class="row leaf">{head}</li>'
    op = " open" if (n in PREOPEN or depth < 1) else ""
    inner = "\n".join(render(c, depth + 1) for c in kids)
    return (f'<li><details{op}><summary>{head}<span class="cc">{len(kids)}</span></summary>'
            f'<ul>{inner}</ul></details></li>')

tree_html = render(ROOT, 0)
pkgcount = collections.Counter(NODES[n]["pkg"] for n in order if n in NODES)
reach = len(order)

CSS = """
:root{color-scheme:light dark;
 --bg:#eef1f7;--panel:#fff;--panel2:#f2f5fb;--line:#d4dae6;--fg:#161b26;--muted:#5a6479;--faint:#8791a4;
 --op:#5b52e0;--svc:#1e6fd6;--cr:#8b3fd6;--wl:#1f9d55;--cfg:#c98600;
 --mono:ui-monospace,"SF Mono","JetBrains Mono",Menlo,Consolas,monospace;
 --sans:system-ui,-apple-system,"Segoe UI",Roboto,"Noto Sans KR","Apple SD Gothic Neo",sans-serif;}
@media (prefers-color-scheme:dark){:root:not([data-theme]){--bg:#080b12;--panel:#141a29;--panel2:#1a2135;--line:#2a3348;--fg:#eef2fb;--muted:#a6b2c8;--faint:#71809a;--op:#9a94ff;--svc:#5aa9ff;--cr:#c98bff;--wl:#4fdd92;--cfg:#ffce4d;}}
:root[data-theme=dark]{--bg:#080b12;--panel:#141a29;--panel2:#1a2135;--line:#2a3348;--fg:#eef2fb;--muted:#a6b2c8;--faint:#71809a;--op:#9a94ff;--svc:#5aa9ff;--cr:#c98bff;--wl:#4fdd92;--cfg:#ffce4d;}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font-family:var(--sans);line-height:1.5;font-size:14px}
.wrap{max-width:1100px;margin:0 auto;padding:24px clamp(16px,4vw,40px) 140px}
header.top{position:sticky;top:0;z-index:20;background:color-mix(in srgb,var(--bg) 88%,transparent);backdrop-filter:blur(10px);border-bottom:1px solid var(--line);padding:12px clamp(16px,4vw,40px);display:flex;gap:14px;align-items:center;flex-wrap:wrap}
header.top .t{font-family:var(--mono);font-weight:700;font-size:14px}
header.top .t .dot{display:inline-block;width:9px;height:9px;border-radius:2px;background:var(--op);margin-right:8px}
header.top .m{font-family:var(--mono);font-size:12px;color:var(--faint)}
header.top .sp{flex:1}
header.top button{font-family:var(--mono);font-size:12px;border:1px solid var(--line);background:var(--panel);color:var(--muted);border-radius:7px;padding:6px 11px;cursor:pointer}
header.top button:hover{color:var(--fg);border-color:var(--op)}
h1{font-size:clamp(21px,3vw,28px);letter-spacing:-.02em;margin:22px 0 6px}
.lede{color:var(--muted);max-width:76ch;margin:0 0 4px}
.legend{display:flex;gap:8px 16px;flex-wrap:wrap;margin:16px 0 4px;font-family:var(--mono);font-size:12px;color:var(--muted)}
.legend .k{display:inline-flex;align-items:center;gap:7px}
.legend .k i{width:11px;height:11px;border-radius:3px;display:inline-block}
.tree{margin-top:14px;font-family:var(--mono);font-size:12.5px}
.tree ul{list-style:none;margin:0;padding-left:20px;border-left:1px solid var(--line)}
.tree>ul{padding-left:0;border-left:none}
.tree li{margin:2px 0}
details>summary{cursor:pointer;list-style:none;display:flex;align-items:center;gap:8px;padding:3px 6px;border-radius:7px}
details>summary::-webkit-details-marker{display:none}
details>summary:hover{background:var(--panel2)}
details>summary::before{content:"▸";color:var(--faint);font-size:11px;width:10px;display:inline-block;transition:transform .12s}
details[open]>summary::before{transform:rotate(90deg)}
.row{display:flex;align-items:center;gap:8px;padding:3px 6px;border-radius:7px}
.row.leaf{padding-left:24px}
.row:hover{background:var(--panel2)}
.pk{font-family:var(--mono);font-size:10px;font-weight:700;padding:1px 6px;border-radius:5px;flex:none}
.pk-op{color:var(--op);background:color-mix(in srgb,var(--op) 14%,transparent)}
.pk-svc{color:var(--svc);background:color-mix(in srgb,var(--svc) 14%,transparent)}
.pk-cr{color:var(--cr);background:color-mix(in srgb,var(--cr) 14%,transparent)}
.pk-wl{color:var(--wl);background:color-mix(in srgb,var(--wl) 14%,transparent)}
.pk-cfg{color:var(--cfg);background:color-mix(in srgb,var(--cfg) 16%,transparent)}
.pk-muted{color:var(--faint);background:color-mix(in srgb,var(--faint) 14%,transparent)}
.lab{color:var(--fg)}
.lab.loop{font-weight:700;color:var(--op)}
.cc{font-family:var(--mono);font-size:10px;color:var(--faint);background:var(--panel2);border:1px solid var(--line);border-radius:20px;padding:0 6px}
a.src{margin-left:auto;font-family:var(--mono);font-size:11px;color:var(--faint);text-decoration:none;border:1px solid var(--line);padding:1px 7px;border-radius:6px;white-space:nowrap}
a.src:hover{color:var(--op);border-color:var(--op)}
.q{flex:none;width:16px;height:16px;border-radius:50%;border:1px solid var(--line);background:transparent;color:var(--faint);font-family:var(--mono);font-size:10px;font-weight:700;line-height:1;cursor:pointer;padding:0;display:inline-flex;align-items:center;justify-content:center}
.q:hover{color:var(--op);border-color:var(--op);background:color-mix(in srgb,var(--op) 10%,transparent)}
.q.on{color:#fff;background:var(--op);border-color:var(--op)}
#tip{position:absolute;z-index:100;max-width:390px;background:var(--panel);border:1px solid var(--line);border-radius:10px;padding:12px 14px;box-shadow:0 16px 40px -14px rgba(0,0,0,.45);font-family:var(--sans);font-size:12.5px;line-height:1.55}
#tip .tsec{margin:0 0 8px}
#tip .tsec:last-child{margin-bottom:0}
#tip b{display:block;font-family:var(--mono);font-size:10px;letter-spacing:.5px;text-transform:uppercase;color:var(--faint);margin-bottom:2px}
#tip .role{color:var(--fg)}
#tip .params,#tip .when{color:var(--muted)}
#tip .callers{color:var(--muted);font-family:var(--mono);font-size:11px}
#tip[hidden]{display:none}
"""

JS = """
(function(){
 var r=document.documentElement;
 function cur(){return r.getAttribute('data-theme')||(matchMedia('(prefers-color-scheme:dark)').matches?'dark':'light');}
 try{var t=localStorage.getItem('pba-theme');if(t)r.setAttribute('data-theme',t);}catch(e){}
 var tb=document.getElementById('tt');function p(){tb.textContent=cur()==='dark'?'\\u2600':'\\u263e';}p();
 tb.onclick=function(){var n=cur()==='dark'?'light':'dark';r.setAttribute('data-theme',n);try{localStorage.setItem('pba-theme',n);}catch(e){}p();};
 document.getElementById('exp').onclick=function(){document.querySelectorAll('.tree details').forEach(function(d){d.open=true;});};
 document.getElementById('col').onclick=function(){document.querySelectorAll('.tree details').forEach(function(d){d.open=false;});};
 var tip=document.getElementById('tip'), curBtn=null;
 function esc(s){return String(s==null?'':s).replace(/[&<>]/g,function(c){return {'&':'&amp;','<':'&lt;','>':'&gt;'}[c];});}
 function hide(){tip.hidden=true;if(curBtn){curBtn.classList.remove('on');curBtn=null;}}
 function show(btn){
   var id=btn.getAttribute('data-id'), d=INFO[id]; if(!d) return;
   var h='<div class="tsec"><b>역할</b><div class="role">'+esc(d.r)+'</div></div>';
   if(d.p) h+='<div class="tsec"><b>인자</b><div class="params">'+esc(d.p)+'</div></div>';
   if(d.w) h+='<div class="tsec"><b>호출 조건 · 시점</b><div class="when">'+esc(d.w)+'</div></div>';
   var c=(d.c&&d.c.length)?d.c.slice(0,10).join(', ')+(d.c.length>10?' 외 '+(d.c.length-10):''):'진입점 (외부에서 호출)';
   h+='<div class="tsec"><b>호출부</b><div class="callers">'+esc(c)+'</div></div>';
   tip.innerHTML=h; tip.hidden=false;
   var rc=btn.getBoundingClientRect();
   var maxL=window.scrollX+document.documentElement.clientWidth-tip.offsetWidth-10;
   tip.style.top=(rc.bottom+window.scrollY+6)+'px';
   tip.style.left=Math.max(8,Math.min(rc.left+window.scrollX,maxL))+'px';
   btn.classList.add('on'); curBtn=btn;
 }
 document.addEventListener('click',function(e){
   var b=e.target.closest?e.target.closest('.q'):null;
   if(b){ e.preventDefault(); e.stopPropagation(); if(curBtn===b){hide();return;} hide(); show(b); return; }
   if(!e.target.closest('#tip')) hide();
 },true);
 window.addEventListener('scroll',hide,{passive:true});
 window.addEventListener('resize',hide);
})();
"""

legend_keys=[("manager / runtime","op"),("observe","svc"),("control","cr"),("apply","wl"),("agent / contract","cfg"),("기타/외부","muted")]
legend_html="".join(f'<span class="k"><i style="background:var(--{c})"></i>{esc(l)}</span>' for l,c in legend_keys)
stats=" · ".join(f"{esc(p)} {c}" for p,c in pkgcount.most_common())
info_json=json.dumps(INFO, ensure_ascii=False)

OUT=f"""<!doctype html><html lang="ko"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>pgbouncer-aurora-operator — 프로그램 호출 흐름 지도</title>
<style>{CSS}</style></head><body>
<header class="top"><span class="t"><span class="dot"></span>call-flow map</span>
<span class="m">root: main() · {reach} funcs</span><span class="sp"></span>
<button id="exp">모두 펼치기</button><button id="col">모두 접기</button><button id="tt">☾</button></header>
<div class="wrap">
<h1>프로그램 호출 흐름 지도</h1>
<p class="lede">프로세스 시작(<code>main()</code>)부터 무엇이 무엇을 호출하는지 실제 코드에서 추출했습니다. 노드를 펼치면 호출하는 함수들이, 각 함수의 <b>?</b>를 누르면 역할·인자·호출 조건·호출부가 뜹니다. <b>굵은 보라</b>는 프로세스가 띄우는 상시 루프입니다.</p>
<div class="legend">{legend_html}</div>
<div class="legend" style="color:var(--faint)">도달 함수 {reach} · {stats}</div>
<div class="tree"><ul>{tree_html}</ul></div>
</div>
<div id="tip" hidden></div>
<script>var INFO={info_json};</script>
<script>{JS}</script>
</body></html>"""

output = REPO / "docs" / "flowmap.html"
output.parent.mkdir(parents=True, exist_ok=True)
output.write_text(OUT, encoding="utf-8")
print("flowmap.html 생성 · 도달", reach, "· INFO(설명) 노드", len(INFO))
