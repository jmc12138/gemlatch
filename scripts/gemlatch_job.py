#!/usr/bin/env python3
"""Managed Gemini Lead job MCP facade; reuses one running GemLatch gateway.

The host submits the user's request unchanged. A Gemini planner returns a
validated DAG, the gateway executes it, an independent Gemini reviewer checks
the actual results, and the controller repeats bounded repairs. No model API
or new network listener is used. Run 'mcp' as a stdio MCP server.
"""
from __future__ import annotations
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid

TERMINAL = {"completed", "failed", "cancelled", "paused"}
BATCH_TERMINAL = {"completed", "failed", "cancelled", "paused", "completed_with_errors"}
ID = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
MAX_PLAN_TASKS = 12
MAX_REPAIRS = 2
MAX_PROMPT = 24 * 1024
PROTECTED = {".git", ".mcp-trash", ".runtime", "secret.key", "lead.key", "allowlist.toml"}

class Pause(Exception):
    pass

class Stop(Exception):
    pass

def canonical(p):
    return Path(p).resolve(strict=True)

def allowed_workspace(root):
    roots=os.environ.get("GEMLATCH_JOB_ALLOWED_ROOTS","").split(os.pathsep)
    # This operator-owned config lives alongside gateway control files, outside project roots.
    cfg=Path(__file__).resolve().parent.parent/".runtime"/"managed-lead-settings.json"
    if cfg.is_file():
        settings=json.loads(cfg.read_text(encoding="utf-8"))
        configured=settings.get("allowed_workspace_roots",[])
        if not isinstance(configured,list) or any(not isinstance(x,str) for x in configured):
            raise ValueError("invalid managed Lead workspace policy")
        roots.extend(configured)
    for raw in roots:
        if not raw.strip():continue
        try:
            allowed=canonical(raw)
            if root.is_relative_to(allowed):return True
        except OSError:continue
    return False

def digest(raw):
    return hashlib.sha256(raw).hexdigest()

def file_digest(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""):
            h.update(chunk)
    return h.hexdigest()

def dump(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    with open(temp, "w", encoding="utf-8", newline="\n") as f:
        f.write(dump(value))
        f.flush()
        os.fsync(f.fileno())
    for attempt in range(10):
        try:
            os.replace(temp, path)
            return
        except PermissionError:
            time.sleep(0.02 * (attempt + 1))
    os.replace(temp, path)

def load(path):
    return json.loads(path.read_text(encoding="utf-8"))

@contextlib.contextmanager
def lock(path, wait=False):
    path.parent.mkdir(parents=True, exist_ok=True)
    f = open(path, "a+b")
    try:
        if f.tell() == 0:
            f.write(b"0")
            f.flush()
        while True:
            try:
                f.seek(0)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if not wait:
                    yield False
                    return
                time.sleep(0.5)
        try:
            yield True
        finally:
            f.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(f.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(f, fcntl.LOCK_UN)
    finally:
        f.close()

class Gateway:
    def __init__(self, port):
        self.port = int(port)
        if not 1 <= self.port <= 65535:
            raise ValueError("invalid port")
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    def call(self, path, body=None, timeout=20):
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}",
            data=None if body is None else dump(body).encode("utf-8"),
            headers={"Content-Type":"application/json"})
        try:
            with self.opener.open(req, timeout=timeout) as res:
                raw = res.read(16*1024*1024 + 1)
                if len(raw) > 16*1024*1024:
                    raise Pause("gateway reply too large")
                return json.loads(raw)
        except urllib.error.HTTPError as e:
            detail = e.read(2048).decode("utf-8", errors="replace")
            raise Pause(f"gateway {e.code}: {detail}") from e
    def health(self):
        return self.call("/health", timeout=5)
    def active_batches(self):
        return [b for b in self.call("/local/batches?summary=true") if b.get("status") in {"queued","running","pending","resuming"}]
    def switch(self,root):
        return self.call("/local/workspace",{"root":str(root)})
    def batch(self, batch_id):
        if not ID.fullmatch(batch_id):
            raise ValueError("invalid batch id")
        return self.call("/local/batches/" + batch_id)
    def cancel(self, batch_id):
        return self.call("/local/batches/" + batch_id + "/cancel",
                         {"abort_inflight":True,"cancelled_by":"local_host"})

def relative_file(path):
    if not isinstance(path, str) or not path or len(path)>300 or "\\" in path or ":" in path:
        raise ValueError("write paths must be exact POSIX-style workspace-relative file paths")
    p = PurePosixPath(path)
    if p.is_absolute() or any(x in ("", ".", "..") or x.lower() in PROTECTED for x in path.split("/")):
        raise ValueError("protected or non-relative path")
    if re.search(r'[*?\[\]{}<>|"\x00-\x1f]', path):
        raise ValueError("write paths must be exact, not wildcards")
    if any(x.endswith((".", " ")) for x in p.parts):
        raise ValueError("invalid Windows path")
    return str(p)

def target(root, path):
    path = relative_file(path)
    resolved = (root / path).resolve()
    if not resolved.is_relative_to(root):
        raise ValueError("path escapes workspace")
    if any((root / Path(*PurePosixPath(path).parts[:i])).is_symlink()
           for i in range(1,len(PurePosixPath(path).parts)+1)):
        raise ValueError("symlink output paths are not allowed")
    return resolved

def parse_json(text):
    text = text.strip()
    if text.startswith("\x60\x60\x60"):
        text = re.sub(r"^\x60\x60\x60(?:json)?\s*|\s*\x60\x60\x60$", "", text, flags=re.I)
    return json.loads(text)

def validate_plan(value, root):
    if not isinstance(value, dict) or set(value)-{"tasks","summary","review"}:
        raise ValueError("invalid plan object")
    tasks = value.get("tasks")
    if not isinstance(tasks, list) or not 1 <= len(tasks) <= MAX_PLAN_TASKS:
        raise ValueError("plan must contain 1..12 tasks")
    seen = set()
    result = []
    for t in tasks:
        if not isinstance(t, dict) or set(t)-{"id","prompt","write_paths","depends_on","acceptance_note","acceptance_presets"}:
            raise ValueError("unknown task fields")
        tid, prompt = t.get("id"), t.get("prompt")
        if not isinstance(tid,str) or not ID.fullmatch(tid) or tid in seen:
            raise ValueError("invalid or duplicate task ID")
        if not isinstance(prompt,str) or not prompt.strip() or len(prompt.encode())>12000:
            raise ValueError("invalid task prompt")
        paths, deps = t.get("write_paths",[]),t.get("depends_on",[])
        if not isinstance(paths,list) or len(paths)>40 or not isinstance(deps,list) or any(not isinstance(d,str) for d in deps):
            raise ValueError("invalid task write paths/dependencies")
        paths = [relative_file(p) for p in paths]
        for p in paths: target(root,p)
        if len({p.casefold() for p in paths})!=len(paths):
            raise ValueError("duplicate file paths")
        note = t.get("acceptance_note","")
        if not isinstance(note,str) or len(note)>2000:
            raise ValueError("invalid acceptance note")
        presets=t.get("acceptance_presets",[])
        if not isinstance(presets,list) or len(presets)>4 or any(not isinstance(x,str) or not re.fullmatch(r"preset:[A-Za-z0-9_-]{1,64}",x) for x in presets):
            raise ValueError("only named, configured acceptance presets are allowed")
        if presets and not paths:raise ValueError("read-only task cannot run acceptance commands")
        result.append(dict(id=tid,prompt=prompt,write_paths=paths,depends_on=deps,acceptance_note=note,acceptance_presets=presets))
        seen.add(tid)
    completed = set()
    remaining = list(result)
    while remaining:
        ready = [t for t in remaining if set(t["depends_on"]) <= completed]
        if not ready:
            raise ValueError("cycle or unknown dependency")
        completed.update(t["id"] for t in ready)
        remaining = [t for t in remaining if t not in ready]
    for k in ("review","summary"):
        if not isinstance(value.get(k,""),str) or len(value.get(k,""))>5000:
            raise ValueError("invalid plan metadata")
    plan={"tasks":result,"summary":value.get("summary",""),"review":value.get("review","")}
    if len(dump(plan).encode())>16*1024:raise ValueError("plan exceeds 16 KiB; use coarse tasks")
    return plan

PLAN = """You are Gemini Lead and are responsible for end-to-end delivery.
Inspect the authorized workspace using MCP. Do not edit. Design the solution
yourself; the host is only a message relay. Return ONLY one JSON object inside
the requested nonce delimiters, no Markdown prose, schema:
{"summary":"brief design","tasks":[{"id":"implement","prompt":"full instructions for Gemini worker","write_paths":["relative/exact-file.txt"],"depends_on":[],"acceptance_note":"objective checks"}],"review":"what an independent Gemini reviewer must verify"}
Use one task for simple requests and independent/coarse-grained tasks when
parallelism helps. A read-only analysis task has write_paths []. List exact
relative files each writer may change (NO globs, no absolute paths, no secrets,
no runtime files). List all generated outputs. Keep every dependency explicit.
Max 12 tasks, no overlapping independent writers. Optionally supply
acceptance_presets (list of exact preconfigured preset:name values) ONLY if
the user explicitly specifies them or you know they exist. Never invent shell
commands or presets. Use scoped verification tools where available.
Do not ask the host to plan,
execute or review. Preserve original user requirements; reject out-of-scope
actions. The controller will dispatch and independently review your result.
USER REQUEST (verbatim):
"""

REVIEW = """You are an independent Gemini Reviewer, not the original author.
Use MCP to read actual delivered files and the original input and compare them
against the user request and plan. Do NOT edit. Check completeness, correctness,
consistency, and actual output existence. Return ONLY JSON inside required
nonce delimiters:
{"verdict":"pass|revise|blocked","summary":"specific checks and results","repair_prompt":"precise repair instructions only if revise","write_paths":["exact relative file paths needing repair"]}
Do not pass based on worker claims alone. Only request changes to previously
authorized files. Be honest about uncertainty. A blocker requires human input.
"""

def git(root, *args, data=None, check=True):
    result = subprocess.run(["git","-C",str(root),*args],input=data,stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,timeout=60,check=False)
    if check and result.returncode:
        raise Pause("git " + args[0] + " failed: " + result.stderr.decode(errors="replace")[:500])
    return result

def clean_git(root):
    try:
        top=git(root,"rev-parse","--show-toplevel").stdout.decode("utf-8").strip()
        return canonical(top)==root and not git(root,"status","--porcelain","--untracked-files=all").stdout
    except (OSError,Pause):
        return False

def batch_item(t, isolate=False):
    write=bool(t["write_paths"])
    entry={"id":t["id"],"prompt":t["prompt"],"template":"build" if write else "recon",
           "access":"write" if write else "read_only","isolate":bool(isolate and write),
           "acceptance_note":[t.get("acceptance_note","")] if t.get("acceptance_note") else [],
           "timeout_sec":1200}
    if write:
        entry["allow_write"]=t["write_paths"]
        if t.get("acceptance_presets"):entry["acceptance"]=t["acceptance_presets"]
    return entry

class Runner:
    def __init__(self, home, jid, port):
        self.home=home
        self.jid=jid
        self.dir=home/jid
        self.gw=Gateway(port)
        self.req=load(self.dir/"request.json")
        self.root=canonical(self.req["workspace"])
        self.s=load(self.dir/"state.json")
    def persist(self, **changes):
        self.s.update(changes,updated_at=time.time())
        save(self.dir/"state.json",self.s)
    def check_stop(self):
        if (self.dir/"cancel").exists():
            stage=self.s.get("active_stage")
            if stage:
                batch=self.s["stages"][stage].get("batch_id")
                if batch:
                    self.gw.cancel(batch)
            raise Stop("cancelled by user")
    def wait_idle(self):
        for _ in range(1800):
            self.check_stop()
            health=self.gw.health()
            if not health.get("active_task_ids") and not health.get("in_flight_calls"):
                current=canonical(health["root"])
                if current==self.root:return
                if not self.req.get("allow_workspace_switch") or not allowed_workspace(self.root):
                    raise Pause("gateway workspace changed; target is not in operator-authorized workspace roots")
                if not self.gw.active_batches():
                    # Record before issuing the gateway's existing atomic idle-only switch.
                    transition=self.s.get("workspace_transition")
                    if transition and canonical(transition["prior_root"])!=current:
                        raise Pause("workspace changed again after this job switched it; preserve external work")
                    if not transition:
                        self.persist(workspace_transition={"prior_root":str(current),"target_root":str(self.root)})
                    self.gw.switch(self.root)
                    if canonical(self.gw.health()["root"])!=self.root:raise Pause("workspace switch not confirmed")
                    return
            time.sleep(2)
        raise Pause("shared gateway busy; no other task was cancelled")
    def restore_workspace(self):
        transition=self.s.get("workspace_transition")
        if not transition:return
        try:
            h=self.gw.health()
            if canonical(h["root"])!=self.root or h.get("active_task_ids") or h.get("in_flight_calls") or self.gw.active_batches():
                self.persist(workspace_restore="left unchanged: other workspace or work is active")
                return
            self.gw.switch(canonical(transition["prior_root"]))
            self.persist(workspace_restore="restored")
        except Exception as exc:
            self.persist(workspace_restore="not restored: "+str(exc)[:300])
    def stage(self, name, tasks, parallel=1):
        self.check_stop()
        stages=self.s.setdefault("stages",{})
        rec=stages.get(name)
        if rec and rec.get("done"):
            return rec["items"]
        if rec is None:
            bid=f"{self.jid}-{name}"
            if not ID.fullmatch(bid): raise ValueError("stage ID too long")
            manifest={"batch_id":bid,"max_parallel":parallel,"stop_on_error":True,
                      "workspace_root":str(self.root),"tasks":tasks}
            rec={"batch_id":bid,"body":{"manifest":manifest,"max_parallel":parallel,
                 "workspace_root":str(self.root),"idempotency_key":bid,
                 "origin":"local_host","stop_on_error":True}}
            stages[name]=rec
            self.persist(active_stage=name,status=name)
        self.persist(active_stage=name,status=name)
        if not rec.get("submitted"):
            try:
                prior=self.gw.batch(rec["batch_id"])
            except Pause as e:
                if "gateway 404" not in str(e): raise
                prior=None
            if prior is None:
                self.wait_idle()
                self.check_stop()
                ans=self.gw.call("/local/batches:submit",rec["body"])
                if ans.get("batch_id") != rec["batch_id"] or ans.get("semantic_duplicate"):
                    raise Pause("gateway returned an unrelated/duplicate batch; refusing to claim it")
            rec["submitted"]=True
            self.persist()
        until=time.monotonic()+3600
        while True:
            self.check_stop()
            batch=self.gw.batch(rec["batch_id"])
            st=batch.get("status")
            self.s["progress"]={"stage":name,"batch_id":rec["batch_id"],"batch_status":st,
                 "items":[{"id":i.get("id"),"status":i.get("status"),"send_phase":i.get("send_phase"),
                           "task_id":i.get("task_id"),"exit_reason":i.get("exit_reason")} for i in batch.get("items",[])]}
            self.persist()
            if st in BATCH_TERMINAL or (batch.get("items") and all(i.get("exit_code") is not None for i in batch["items"]) and st not in {"running","queued","pending"}):
                break
            if time.monotonic()>until:
                raise Pause("batch still running; inspect it before any retry")
            time.sleep(2)
        if st != "completed" or any(i.get("status")!="completed" or i.get("exit_code")!=0 for i in batch.get("items",[])):
            raise Pause(f"stage {name} not fully successful: {st}; original batch retained")
        items=batch.get("items",[])
        if len(items)!=len(tasks): raise Pause("unexpected batch item count")
        reports=[]
        for item in items:
            reports.append(self.report(item))
        rec.update(done=True,items=reports,merge_readiness=batch.get("merge_readiness"))
        self.persist(active_stage=None)
        return reports
    def report(self,item):
        path=canonical(item["report_path"])
        roots=[self.root/".mcp-trash"/"reports",self.home.parent/"reports"]
        if not any(path.is_relative_to(r.resolve()) for r in roots) or path.suffix!=".json":
            raise Pause("report path outside authorized report roots")
        if path.stat().st_size>16*1024*1024: raise Pause("report too large")
        report=load(path)
        if report.get("task_id")!=item.get("task_id") or report.get("exit_code")!=0:
            raise Pause("report identity or result mismatch")
        return {"id":item["id"],"task_id":item["task_id"],"report_path":str(path),
                "summary":report.get("summary",""),"commit_sha":item.get("commit_sha"),
                "base_head":item.get("base_head"),"artifact_status":item.get("artifact_status"),
                "web_model":report.get("web_model"),"changed_files":report.get("changed_files",[]),
                "verification":report.get("verification")}
    def merge(self,name,reports,tasks):
        self.check_stop()
        rec=self.s["stages"][name]
        if rec.get("merged"): return
        if rec.get("merge_pending"):
            raise Pause("previous merge was interrupted; verify existing changes manually before resuming")
        self.wait_idle()
        if not clean_git(self.root):
            raise Pause("workspace changed before merge; isolated deliveries preserved")
        allowed={t["id"]:set(t["write_paths"]) for t in tasks}
        head=git(self.root,"rev-parse","HEAD").stdout.decode().strip()
        patches=[]
        changed=set()
        for r in reports:
            if not allowed[r["id"]]: continue
            sha,base=r.get("commit_sha"),r.get("base_head")
            if not sha or base!=head or r.get("artifact_status")!="verified":
                raise Pause("isolated delivery is not verified against current base")
            if not re.fullmatch(r"[0-9a-f]{40,64}",sha) or git(self.root,"rev-parse",sha+"^").stdout.decode().strip()!=head:
                raise Pause("unexpected delivery commit ancestry")
            files=git(self.root,"diff","--name-only","-z",head,sha).stdout.decode("utf-8").strip("\0").split("\0")
            if not files or any(not x or x not in allowed[r["id"]] for x in files) or changed.intersection(files):
                raise Pause("overlapping or unauthorized delivery paths")
            for f in files: target(self.root,f)
            changed.update(files)
            patches.append(git(self.root,"diff","--binary","--no-ext-diff",head,sha,"--",*files).stdout)
        if not patches:
            rec["merged"]=True;self.persist();return
        patch=b"".join(patches)
        git(self.root,"apply","--check","--whitespace=nowarn","-",data=patch)
        rec.update(merge_pending=True,patch_sha256=digest(patch),merge_paths=sorted(changed))
        self.persist()
        git(self.root,"apply","--whitespace=nowarn","-",data=patch)
        rec.update(merge_pending=False,merged=True)
        self.persist()
    def run(self):
        self.check_stop()
        if not self.s.get("plan"):
            plan_task={"id":"lead","prompt":PLAN+self.req["prompt"],"write_paths":[]}
            report=self.stage("planning",[batch_item(plan_task)])[0]
            plan=validate_plan(parse_json(report["summary"]),self.root)
            self.persist(plan=plan)
        plan=self.s["plan"]
        tasks=plan["tasks"]
        done=set(self.s.get("finished_tasks",[]))
        wave=int(self.s.get("wave",0))
        reports=self.s.get("worker_reports",[])
        while len(done)<len(tasks):
            self.check_stop()
            ready=[t for t in tasks if t["id"] not in done and set(t["depends_on"])<=done]
            if not ready: raise Pause("dependency deadlock")
            name=f"work{wave}"
            saved=self.s["stages"].get(name)
            if saved:
                picks=[t for t in ready if t["id"] in {i["id"] for i in saved["body"]["manifest"]["tasks"]}]
                isolated=any(i.get("isolate") for i in saved["body"]["manifest"]["tasks"])
            else:
                picks=[]; used=set()
                for t in ready:
                    paths={p.casefold() for p in t["write_paths"]}
                    if paths & used: continue
                    if len(picks)>=self.req["max_parallel"]: break
                    picks.append(t);used.update(paths)
                isolated=len(picks)>1 and any(t["write_paths"] for t in picks)
                if isolated and not clean_git(self.root):
                    picks=ready[:1];isolated=False
            items=[]
            for t in picks:
                item=dict(t)
                item["prompt"]="Execute only the assigned part of the user's request. Use GemLatch MCP, read files before editing, write only listed exact files, verify your result. Original user request:\n"+self.req["prompt"]+"\nAssigned work:\n"+t["prompt"]
                items.append(batch_item(item,isolated))
            rs=self.stage(name,items,len(items))
            if isolated:self.merge(name,rs,picks)
            reports.extend(rs);done.update(t["id"] for t in picks);wave+=1
            self.persist(finished_tasks=sorted(done),wave=wave,worker_reports=reports)
        allowed={p for t in tasks for p in t["write_paths"]}
        for attempt in range(MAX_REPAIRS+1):
            self.check_stop()
            evidence=[{"id":r["id"],"summary":r["summary"][:1400],"files":r["changed_files"]} for r in self.s["worker_reports"]]
            review_prompt=REVIEW+"\nUSER REQUEST:\n"+self.req["prompt"]+"\nPLAN:\n"+dump(plan)+"\nWORKER REPORTS (claims only):\n"+dump(evidence)[0:14000]
            rr=self.stage(f"review{attempt}",[batch_item({"id":"reviewer","prompt":review_prompt,"write_paths":[]})])[0]
            review=parse_json(rr["summary"])
            if not isinstance(review,dict) or review.get("verdict") not in {"pass","revise","blocked"} or not isinstance(review.get("summary"),str):
                raise Pause("review returned invalid structured verdict")
            self.persist(review=review,review_report=rr["report_path"])
            if review["verdict"]=="pass":
                artifacts=[]
                for p in sorted(allowed):
                    f=target(self.root,p)
                    if f.is_file():
                        artifacts.append({"path":p,"sha256":file_digest(f),"bytes":f.stat().st_size})
                    else: raise Pause("review passed but expected artifact is missing: "+p)
                self.persist(status="completed",active_stage=None,artifacts=artifacts,completed_at=time.time())
                return
            if review["verdict"]=="blocked" or attempt==MAX_REPAIRS:
                raise Pause("independent review did not pass: "+review["summary"][:500])
            paths=review.get("write_paths",[])
            instruction=review.get("repair_prompt")
            if not isinstance(paths,list) or not paths or not all(isinstance(p,str) and p in allowed for p in paths) or not isinstance(instruction,str) or not instruction.strip():
                raise Pause("review requests changes outside approved plan or needs input")
            t={"id":"repair","prompt":"Correct the independent reviewer findings. Original user request:\n"+self.req["prompt"]+"\nReviewer instruction:\n"+instruction,"write_paths":paths}
            repairs=self.stage(f"repair{attempt}",[batch_item(t)])
            existing=self.s["worker_reports"]
            if not any(r["task_id"]==repairs[0]["task_id"] for r in existing):
                self.persist(worker_reports=existing+repairs)
    def safe_run(self):
        with lock(self.dir/"worker.lock") as held:
            if not held:return
            with lock(self.home/"scheduler.lock",wait=True):
                self.s=load(self.dir/"state.json")
                if self.s["status"] in TERMINAL:return
                try:self.run()
                except Stop as e:self.persist(status="cancelled",error=str(e))
                except Pause as e:self.persist(status="paused",error=str(e))
                except Exception as e:self.persist(status="failed",error=f"{type(e).__name__}: {e}")
                finally:self.restore_workspace()

class Jobs:
    def __init__(self, home, port):
        self.home=Path(home).resolve();self.home.mkdir(parents=True,exist_ok=True);self.port=port
    def path(self,jid):
        if not re.fullmatch(r"j_[0-9a-f]{20}",jid):raise ValueError("invalid job ID")
        p=self.home/jid
        if not (p/"state.json").is_file():raise ValueError("job not found")
        return p
    def spawn(self,jid):
        p=self.path(jid)
        with open(p/"runner.log","ab") as log:
            kwargs={"stdin":subprocess.DEVNULL,"stdout":log,"stderr":log,"close_fds":True}
            if os.name=="nt":kwargs["creationflags"]=subprocess.DETACHED_PROCESS|subprocess.CREATE_NEW_PROCESS_GROUP|subprocess.CREATE_NO_WINDOW
            else:kwargs["start_new_session"]=True
            subprocess.Popen([sys.executable,str(Path(__file__).resolve()),"--home",str(self.home),"--port",str(self.port),"run",jid],**kwargs)
    def submit(self,prompt,workspace=None,idempotency_key=None,max_parallel=4):
        if not isinstance(prompt,str) or not prompt.strip() or len(prompt.encode())>MAX_PROMPT:raise ValueError("prompt must be 1..24 KiB; use a workspace file for longer input")
        if type(max_parallel)!=int or not 1<=max_parallel<=4:raise ValueError("max_parallel must be 1..4")
        if idempotency_key is not None and (not isinstance(idempotency_key,str) or not 1<=len(idempotency_key)<=180):
            raise ValueError("invalid idempotency key")
        existing_id="j_"+digest(idempotency_key.encode())[:20] if idempotency_key else None
        existing=(self.home/existing_id/"request.json") if existing_id else None
        if existing is not None and existing.is_file():
            saved=load(existing)
            root=canonical(workspace or saved["workspace"])
            switch_allowed=saved.get("allow_workspace_switch",False)
        else:
            health=Gateway(self.port).health()
            if not workspace and health.get("active_task_ids"):
                raise Pause("specify workspace explicitly while the shared gateway is busy")
            root=canonical(workspace or health["root"])
            if not root.is_dir():raise ValueError("workspace must be directory")
            switch_allowed=workspace is not None and allowed_workspace(root)
            if not health.get("active_task_ids") and canonical(health["root"])!=root and not switch_allowed:
                raise Pause("workspace mismatches configured gateway root and is not in operator-authorized Job roots")
        request={"prompt":prompt,"workspace":str(root),"max_parallel":max_parallel,"mode":"gemini_lead"}
        if switch_allowed:request["allow_workspace_switch"]=True
        jid=existing_id or "j_"+digest(dump(request).encode())[:20]
        p=self.home/jid
        with lock(self.home/"submit.lock",wait=True):
            if (p/"request.json").exists():
                if load(p/"request.json")!=request:raise ValueError("idempotency conflict")
            else:
                p.mkdir(parents=True,exist_ok=True)
                save(p/"request.json",request)
                save(p/"state.json",{"job_id":jid,"status":"queued","mode":"gemini_lead","stages":{},"created_at":time.time()})
        s=self.status(jid)
        if s["status"] not in TERMINAL:self.spawn(jid)
        return s
    def recover(self):
        # Only automatically restart nonterminal Jobs, never paused or cancelled ones.
        ids=[]
        for p in self.home.iterdir():
            if p.is_dir() and re.fullmatch(r"j_[0-9a-f]{20}",p.name):
                try:
                    if self.status(p.name)["status"] not in TERMINAL:
                        self.spawn(p.name);ids.append(p.name)
                except (ValueError,OSError):continue
        return {"recovered_jobs":ids}
    def status(self,jid):
        p=self.path(jid);s=load(p/"state.json")
        return {k:s[k] for k in ("job_id","status","mode","active_stage","progress","error","created_at","updated_at","review","artifacts","workspace_restore") if k in s}
    def wait(self,jid,timeout_ms=12000):
        deadline=time.monotonic()+min(15000,max(0,int(timeout_ms)))/1000
        while True:
            s=self.status(jid)
            if s["status"] in TERMINAL or time.monotonic()>=deadline:return s
            time.sleep(0.4)
    def cancel(self,jid):
        p=self.path(jid);s=self.status(jid)
        if s["status"] in TERMINAL:return s
        (p/"cancel").touch(exist_ok=True)
        self.spawn(jid)
        return dict(s,cancellation_requested=True)
    def result(self,jid):
        s=load(self.path(jid)/"state.json")
        result=self.status(jid)
        result["plan_summary"]=s.get("plan",{}).get("summary")
        result["reports"]=[{**{k:r.get(k) for k in ("id","task_id","report_path","web_model","changed_files")},"summary":r.get("summary","")[:1200]} for r in s.get("worker_reports",[])]
        result["review_report"]=s.get("review_report")
        return result

def schema(props,required=()):
    return {"type":"object","properties":props,"required":list(required),"additionalProperties":False}

S={"type":"string"}
J={"job_id":S}
TOOLS=[
 {"name":"job_submit","description":"DEFAULT: forward the user's original prompt unchanged to Gemini Lead. It plans, dispatches, verifies, repairs and delivers autonomously. Do not write a manifest or perform the work yourself. Returns immediately; the durable job keeps running after the host exits.","inputSchema":schema({"prompt":S,"workspace":S,"idempotency_key":S,"max_parallel":{"type":"integer","minimum":1,"maximum":4}},["prompt"])},
 {"name":"job_status","description":"Check one persistent Gemini Lead job; no dispatch.","inputSchema":schema(J,["job_id"])},
 {"name":"job_wait","description":"Wait briefly for a job. It keeps running even if you exit; do not repeatedly call unless user explicitly wants to wait.","inputSchema":schema({**J,"timeout_ms":{"type":"integer","minimum":0,"maximum":15000}},["job_id"])},
 {"name":"job_cancel","description":"Request safe cancellation of this exact job only; preserve outputs.","inputSchema":schema(J,["job_id"])},
 {"name":"job_result","description":"Return final review, artifacts, and full local report handles.","inputSchema":schema(J,["job_id"])}]

def mcp(jobs):
    methods={"job_submit":jobs.submit,"job_status":jobs.status,"job_wait":jobs.wait,"job_cancel":jobs.cancel,"job_result":jobs.result}
    for line in sys.stdin:
        rid=None
        try:
            req=json.loads(line);rid=req.get("id")
            if rid is None:continue
            method=req.get("method");params=req.get("params",{})
            if method=="initialize":
                result={"protocolVersion":params.get("protocolVersion","2024-11-05"),"capabilities":{"tools":{}},"serverInfo":{"name":"gemlatch-gemini-lead","version":"0.1.0"},"instructions":"Forward the original user task to job_submit. Gemini Lead owns planning/execution/review; do not duplicate its work. Report job ID and status."}
            elif method=="tools/list":result={"tools":TOOLS}
            elif method=="ping":result={}
            elif method=="tools/call":
                try:
                    fn=methods[params["name"]];value=fn(**params.get("arguments",{}))
                    result={"content":[{"type":"text","text":dump(value)}],"structuredContent":value}
                except Exception as e:result={"isError":True,"content":[{"type":"text","text":f"{type(e).__name__}: {e}"}]}
            else:
                print(dump({"jsonrpc":"2.0","id":rid,"error":{"code":-32601,"message":"method not found"}}),flush=True);continue
            print(dump({"jsonrpc":"2.0","id":rid,"result":result}),flush=True)
        except Exception as e:
            if rid is not None:print(dump({"jsonrpc":"2.0","id":rid,"error":{"code":-32603,"message":str(e)}}),flush=True)

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--port",type=int,default=3006)
    p.add_argument("--home",default=os.environ.get("GEMLATCH_JOB_HOME",str(Path(__file__).resolve().parent.parent/".runtime"/"3006"/"jobs")))
    sub=p.add_subparsers(dest="action",required=True)
    sub.add_parser("mcp")
    sub.add_parser("call")
    sub.add_parser("recover")
    r=sub.add_parser("run");r.add_argument("job_id")
    for name in ("status","result","cancel"):
        r=sub.add_parser(name);r.add_argument("job_id")
    args=p.parse_args()
    jobs=Jobs(args.home,args.port)
    if args.action=="mcp":mcp(jobs)
    elif args.action=="call":
        query=json.load(sys.stdin)
        methods={"job_submit":jobs.submit,"job_status":jobs.status,"job_wait":jobs.wait,"job_cancel":jobs.cancel,"job_result":jobs.result}
        try:print(dump(methods[query["name"]](**query.get("arguments",{}))))
        except Exception as exc:print(dump({"error":f"{type(exc).__name__}: {exc}"}))
    elif args.action=="recover":print(dump(jobs.recover()))
    elif args.action=="run":Runner(jobs.home,args.job_id,args.port).safe_run()
    else:print(dump(getattr(jobs,args.action)(args.job_id)))
if __name__=="__main__":main()
