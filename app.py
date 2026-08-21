#!/usr/bin/env python3
import json, os, random, threading, time, uuid
from collections import deque
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler

LOCK = threading.RLock()
START = time.time()
state = {
    "pool_target": 4, "next_pod": 5, "sessions": [], "events": deque(maxlen=80),
    "metrics": {"requests": 12, "warm_hits": 11, "cold_starts": 1, "avg_ms": 184},
    "pods": [
        {"id": "runner-01", "state": "warm", "progress": 100, "session": None},
        {"id": "runner-02", "state": "warm", "progress": 100, "session": None},
        {"id": "runner-03", "state": "warm", "progress": 100, "session": None},
        {"id": "runner-04", "state": "warm", "progress": 100, "session": None},
    ]
}

def event(kind, title, detail):
    with LOCK:
        state["events"].appendleft({"id": uuid.uuid4().hex[:7], "ts": time.time(), "kind": kind, "title": title, "detail": detail})

def snapshot():
    with LOCK:
        out = {k: v for k, v in state.items() if k not in ("events",)}
        out["pods"] = [dict(p) for p in state["pods"]]
        out["sessions"] = [dict(s) for s in state["sessions"][-12:]][::-1]
        out["events"] = list(state["events"])
        out["uptime"] = int(time.time() - START)
        return out

def replenish():
    with LOCK:
        n = state["next_pod"]; state["next_pod"] += 1
        pod = {"id": f"runner-{n:02d}", "state": "provisioning", "progress": 5, "session": None}
        state["pods"].append(pod)
    event("info", "Replacement requested", f"Helm created {pod['id']}")
    for pct, label in [(28,"image pulled"),(53,"git mounted"),(77,"Python + MCP ready"),(100,"health check passed")]:
        time.sleep(.34)
        with LOCK:
            if pod not in state["pods"] or pod["state"] == "failed": return
            pod["progress"] = pct
        event("info", f"{pod['id']} · {label}", f"Readiness {pct}%")
    with LOCK: pod["state"] = "warm"
    event("ok", "Warm capacity restored", f"{pod['id']} pushed to Redis warm queue")

def run_session(user="Maya Chen", harness="swe-bench", model="replica-code-2"):
    sid = "ses_" + uuid.uuid4().hex[:6]
    begun = time.time()
    with LOCK:
        warm = next((p for p in state["pods"] if p["state"] == "warm"), None)
        state["metrics"]["requests"] += 1
        if warm:
            warm["state"]="assigned"; warm["session"]=sid; hit=True
            state["metrics"]["warm_hits"] += 1
        else:
            hit=False; state["metrics"]["cold_starts"] += 1
            n=state["next_pod"]; state["next_pod"]+=1
            warm={"id":f"runner-{n:02d}","state":"provisioning","progress":8,"session":sid}
            state["pods"].append(warm)
        session={"id":sid,"user":user,"harness":harness,"model":model,"pod":warm["id"],"status":"claiming","hit":hit,"duration":None,"pr":None,"started":begun}
        state["sessions"].append(session)
    event("ok" if hit else "warn", "Atomic claim: warm hit" if hit else "Warm queue empty: cold start", f"Redis LPOP → {warm['id']} in {random.randint(7,18)}ms")
    if hit: threading.Thread(target=replenish, daemon=True).start()
    else:
        for pct in (25,55,80,100):
            time.sleep(.45); warm["progress"]=pct
        warm["state"]="assigned"
    stages=[("cloning","Repository cloned","git clone replicas/demo-repo"),("editing","Agent edited README.md","+ Add runner attribution badge"),("committing","Commit created","git commit -m 'Add attribution badge'"),("opening_pr","Opening pull request","GitHub API stub · POST /pulls")]
    for status,title,detail in stages:
        with LOCK: session["status"]=status
        event("work", title, f"{warm['id']} · {detail}")
        time.sleep(random.uniform(.25,.48))
    duration=int((time.time()-begun)*1000)
    with LOCK:
        session.update(status="complete", duration=duration, pr="#"+str(random.randint(184,999)))
        warm["state"]="draining"
        vals=[s["duration"] for s in state["sessions"] if s["duration"]]
        state["metrics"]["avg_ms"]=int(sum(vals)/len(vals))
    event("ok","Pull request opened",f"{session['pr']} · {duration}ms · attribution saved")
    time.sleep(.8)
    with LOCK:
        if warm in state["pods"]: state["pods"].remove(warm)
    event("info", "Runner destroyed", f"{warm['id']} drained; workspace erased")

def resize_pool(target):
    target=max(1,min(8,int(target)))
    with LOCK: state["pool_target"]=target
    event("info","Pool target changed",f"Desired warm capacity → {target}")
    def reconcile():
        while True:
            with LOCK:
                ready=[p for p in state["pods"] if p["state"] in ("warm","provisioning") and not p["session"]]
                delta=state["pool_target"]-len(ready)
                if delta < 0:
                    victim=ready[-1]; state["pods"].remove(victim)
                    event("warn","Pod scaled down",f"{victim['id']} removed by reconciler")
                elif delta == 0: return
            if delta > 0: replenish()
            time.sleep(.15)
    threading.Thread(target=reconcile,daemon=True).start()

def fail_pod():
    with LOCK:
        pod=next((p for p in state["pods"] if p["state"]=="warm"),None)
        if not pod: event("warn","Failure skipped","No warm runner available"); return
        pod["state"]="failed"
    event("error","Node failure injected",f"{pod['id']} stopped responding")
    def recover():
        time.sleep(.65)
        with LOCK:
            if pod in state["pods"]: state["pods"].remove(pod)
        event("warn","Health controller evicted pod",f"Redis entry removed for {pod['id']}")
        replenish()
    threading.Thread(target=recover,daemon=True).start()

event("ok","Control plane ready","Redis state restored · 4 warm runners available")

HTML = r'''<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Warm Pool Control Plane</title><style>
:root{--bg:#080b12;--panel:#101522;--line:#202a3c;--text:#edf2ff;--muted:#8994aa;--green:#55e6a5;--purple:#9d7bff;--orange:#ffb55c;--red:#ff647c;--blue:#55b8ff}*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at 50% -20%,#202453 0,transparent 36%),var(--bg);color:var(--text);font:14px Inter,ui-sans-serif,system-ui}.shell{max-width:1380px;margin:auto;padding:28px}.top{display:flex;justify-content:space-between;align-items:center;margin-bottom:24px}.brand{display:flex;gap:13px;align-items:center}.logo{width:38px;height:38px;border-radius:11px;background:linear-gradient(135deg,var(--purple),#5c5dff);display:grid;place-items:center;font-weight:900}.eyebrow{color:var(--green);font-size:11px;letter-spacing:.14em;text-transform:uppercase}.title{font-size:20px;font-weight:650}.live{color:var(--green);border:1px solid #2c6c56;background:#102a25;padding:7px 11px;border-radius:99px}.live:before{content:'';display:inline-block;width:7px;height:7px;background:var(--green);border-radius:50%;margin-right:7px;box-shadow:0 0 12px var(--green)}.metrics{display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:14px}.card,.panel{background:linear-gradient(180deg,#121825,#0d121d);border:1px solid var(--line);border-radius:13px}.metric{padding:16px}.metric .label{color:var(--muted);font-size:11px;text-transform:uppercase;letter-spacing:.08em}.metric .value{font-size:27px;margin-top:6px;font-weight:650}.metric .sub{font-size:11px;color:var(--muted)}.main{display:grid;grid-template-columns:1.55fr .85fr;gap:14px}.panel{padding:18px}.head{display:flex;justify-content:space-between;align-items:center;margin-bottom:16px}.head h2{font-size:13px;margin:0;letter-spacing:.04em}.redis{display:flex;align-items:center;gap:7px;color:var(--muted);font-size:11px}.dot{width:7px;height:7px;background:var(--green);border-radius:50%}.flow{display:grid;grid-template-columns:150px 1fr 145px;gap:14px;align-items:center;margin-bottom:17px}.flowbox{height:72px;border:1px solid var(--line);background:#0a0f19;border-radius:10px;display:grid;place-items:center;text-align:center}.flowbox b{display:block;color:var(--blue)}.arrow{text-align:center;color:#4e5c75}.arrow:after{content:' atomic LPOP  →';font-size:11px}.pods{display:grid;grid-template-columns:repeat(4,minmax(110px,1fr));gap:10px;min-height:210px}.pod{position:relative;padding:13px;border-radius:10px;background:#0b101a;border:1px solid var(--line);overflow:hidden;transition:.25s}.pod.warm{border-color:#245c49}.pod.assigned{border-color:#6c54bf;box-shadow:0 0 20px #6d51d52c}.pod.provisioning{border-color:#72532f}.pod.failed{border-color:#773244;animation:shake .25s}.podname{font:600 12px ui-monospace,monospace}.state{display:inline-block;margin-top:10px;padding:4px 7px;border-radius:5px;font-size:10px;text-transform:uppercase;background:#16202b;color:var(--green)}.assigned .state{color:#c6b8ff}.provisioning .state{color:var(--orange)}.failed .state{color:var(--red)}.bar{height:3px;background:#263044;margin-top:16px}.bar i{display:block;height:100%;background:var(--orange);transition:.3s}.sessiontag{font-size:10px;color:var(--muted);margin-top:10px}.controls{display:flex;gap:9px;margin-top:17px;align-items:center;flex-wrap:wrap}button{border:0;border-radius:8px;padding:10px 13px;color:white;background:#242c3d;font-weight:600;cursor:pointer}button.primary{background:linear-gradient(135deg,#7055e9,#8e6af1)}button.danger{color:#ff9aac;background:#321923;border:1px solid #6b2939}button:hover{filter:brightness(1.18)}button:disabled{opacity:.5}.range{margin-left:auto;color:var(--muted);font-size:11px}input[type=range]{accent-color:var(--purple);vertical-align:middle}.events{height:460px;overflow:auto}.evt{position:relative;padding:0 0 15px 20px;border-left:1px solid #293248;margin-left:5px}.evt:before{content:'';position:absolute;width:8px;height:8px;border-radius:50%;left:-5px;top:3px;background:var(--blue);box-shadow:0 0 8px currentColor}.evt.ok:before{background:var(--green)}.evt.error:before{background:var(--red)}.evt.warn:before{background:var(--orange)}.evt b{font-size:12px}.evt p{margin:4px 0;color:var(--muted);font:10px ui-monospace,monospace}.evt time{float:right;color:#566176;font-size:9px}.bottom{margin-top:14px}.tablewrap{overflow:auto}table{width:100%;border-collapse:collapse;font-size:12px}th{text-align:left;color:var(--muted);font-size:10px;text-transform:uppercase;padding:10px;border-bottom:1px solid var(--line)}td{padding:11px 10px;border-bottom:1px solid #192130}.pill{padding:3px 6px;border-radius:99px;background:#162820;color:var(--green);font-size:10px}.pill.miss{background:#302318;color:var(--orange)}.status{color:var(--purple)}@keyframes shake{50%{transform:translateX(3px)}}@media(max-width:850px){.metrics{grid-template-columns:repeat(2,1fr)}.main{grid-template-columns:1fr}.pods{grid-template-columns:repeat(2,1fr)}.flow{grid-template-columns:1fr}.arrow{display:none}.range{margin-left:0}}
</style></head><body><div class="shell"><div class="top"><div class="brand"><div class="logo">R</div><div><div class="eyebrow">Replicas infrastructure</div><div class="title">Warm-Pool Control Plane</div></div></div><div class="live">LIVE · LOCAL CLUSTER</div></div><div class="metrics" id="metrics"></div><div class="main"><section class="panel"><div class="head"><h2>RUNNER TOPOLOGY</h2><span class="redis"><i class="dot"></i> REDIS CONNECTED</span></div><div class="flow"><div class="flowbox"><div><b>POST /session</b><small>request queue</small></div></div><div class="arrow"></div><div class="flowbox"><div><b>GitHub stub</b><small>pull requests</small></div></div></div><div class="pods" id="pods"></div><div class="controls"><button class="primary" onclick="launch()">▶ Launch session</button><button onclick="burst()">⚡ Burst ×3</button><button class="danger" onclick="fail()">☠ Break a runner</button><label class="range">Pool target <b id="target">4</b> &nbsp;<input id="slider" type="range" min="1" max="8" value="4" oninput="setPool(this.value)"></label></div></section><aside class="panel"><div class="head"><h2>LIVE EVENT STREAM</h2><span class="redis">K8S · REDIS · GIT</span></div><div class="events" id="events"></div></aside></div><section class="panel bottom"><div class="head"><h2>SESSION ATTRIBUTION</h2><span class="redis">Redis hash · session:*</span></div><div class="tablewrap"><table><thead><tr><th>Session</th><th>User</th><th>Harness</th><th>Model</th><th>Runner</th><th>Allocation</th><th>Duration</th><th>Result</th></tr></thead><tbody id="rows"></tbody></table></div></section></div><script>
let lastTarget=null;const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
async function api(path,body={}){return fetch(path,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(body)})}
function launch(){api('/api/session',{user:'Maya Chen',harness:'swe-bench',model:'replica-code-2'})} function burst(){for(let i=0;i<3;i++)setTimeout(launch,i*110)} function fail(){api('/api/fail')} function setPool(v){document.querySelector('#target').textContent=v;clearTimeout(window.rt);window.rt=setTimeout(()=>api('/api/pool',{target:+v}),180)}
function render(s){let m=s.metrics, warm=s.pods.filter(p=>p.state==='warm').length,active=s.pods.filter(p=>p.state==='assigned').length;document.querySelector('#metrics').innerHTML=[['Warm capacity',warm+' / '+s.pool_target,'ready runners'],['Active sessions',active,'isolated workspaces'],['Warm hit rate',Math.round(m.warm_hits/m.requests*100)+'%',m.warm_hits+' of '+m.requests],['Avg. request → PR',m.avg_ms+'ms','rolling average'],['Cold starts',m.cold_starts,'avoided: '+m.warm_hits]].map(x=>`<div class="card metric"><div class="label">${x[0]}</div><div class="value">${x[1]}</div><div class="sub">${x[2]}</div></div>`).join('');document.querySelector('#pods').innerHTML=s.pods.map(p=>`<div class="pod ${p.state}"><div class="podname">⬡ ${esc(p.id)}</div><span class="state">${esc(p.state)}</span>${p.state==='provisioning'?`<div class="bar"><i style="width:${p.progress}%"></i></div>`:''}<div class="sessiontag">${p.session?'↳ '+esc(p.session):p.state==='warm'?'Redis queue · ready':'controller reconciling'}</div></div>`).join('');document.querySelector('#events').innerHTML=s.events.map(e=>`<div class="evt ${e.kind}"><time>${new Date(e.ts*1000).toLocaleTimeString([],{hour12:false})}</time><b>${esc(e.title)}</b><p>${esc(e.detail)}</p></div>`).join('');document.querySelector('#rows').innerHTML=(s.sessions.length?s.sessions:[{id:'ses_a3f902',user:'Ari Patel',harness:'repo-fix',model:'replica-code-2',pod:'runner-07',hit:true,duration:176,pr:'#418',status:'complete'},{id:'ses_92cd11',user:'Maya Chen',harness:'swe-bench',model:'replica-code-2',pod:'runner-03',hit:true,duration:191,pr:'#417',status:'complete'}]).map(x=>`<tr><td><code>${esc(x.id)}</code></td><td>${esc(x.user)}</td><td>${esc(x.harness)}</td><td>${esc(x.model)}</td><td>${esc(x.pod)}</td><td><span class="pill ${x.hit?'':'miss'}">${x.hit?'WARM HIT':'COLD'}</span></td><td>${x.duration?x.duration+'ms':'—'}</td><td class="status">${x.pr?esc(x.pr):esc(x.status)}</td></tr>`).join('');if(lastTarget===null){document.querySelector('#slider').value=s.pool_target;document.querySelector('#target').textContent=s.pool_target;lastTarget=s.pool_target}}
async function poll(){try{render(await fetch('/api/state').then(r=>r.json()))}catch(e){}setTimeout(poll,350)}poll();
</script></body></html>'''

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args): pass
    def send(self, code, body, ctype="application/json"):
        data=body.encode(); self.send_response(code); self.send_header("Content-Type",ctype); self.send_header("Content-Length",len(data)); self.send_header("Cache-Control","no-store"); self.end_headers(); self.wfile.write(data)
    def do_GET(self):
        if self.path == "/": self.send(200,HTML,"text/html; charset=utf-8")
        elif self.path == "/api/state": self.send(200,json.dumps(snapshot()))
        elif self.path == "/health": self.send(200,'{"ok":true}')
        else: self.send(404,'{"error":"not found"}')
    def do_POST(self):
        try:
            n=int(self.headers.get("Content-Length",0)); body=json.loads(self.rfile.read(n) or b"{}")
            if self.path == "/api/session": threading.Thread(target=run_session,args=(body.get("user","Maya Chen"),body.get("harness","swe-bench"),body.get("model","replica-code-2")),daemon=True).start()
            elif self.path == "/api/fail": fail_pod()
            elif self.path == "/api/pool": resize_pool(body.get("target",4))
            else: return self.send(404,'{"error":"not found"}')
            self.send(202,'{"accepted":true}')
        except Exception as exc: self.send(400,json.dumps({"error":str(exc)}))

if __name__ == "__main__":
    port=int(os.environ.get("PORT","8000")); print(f"Warm Pool demo → http://localhost:{port}",flush=True)
    ThreadingHTTPServer(("0.0.0.0",port),Handler).serve_forever()
