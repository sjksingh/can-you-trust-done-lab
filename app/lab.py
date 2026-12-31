"""CNPG lab: runs inside the lab namespace. Resets the data, runs a purge, breaks the cluster, and checks the result without trusting the worker.

  python lab.py seed                      create tables and made-up data once
  python lab.py run <plan> <n> [name]     plans: smoke, proof, baseline, guard, placement, and for dbos or temporal: dbos-smoke, dbos-check, dbos-probe, dbos
"""
import collections, datetime, hashlib, json, os, random, subprocess, sys, threading, time, urllib.parse, uuid
import psycopg, psycopg.conninfo
from kubernetes import client, config
from kubernetes.stream import stream

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("RESULTS", "/results")
NS = os.environ["LAB_NAMESPACE"]
BUCKET = os.environ.get("ARCHIVE_BUCKET", "")
GROUP = ("postgresql.cnpg.io", "v1", NS, "clusters")
DATA, STATE, DB = "wf-data", "wf-state", {"wf-data": "app", "wf-state": "state"}  # the tenant data, and the workflow tool's memory
TARGET, QUIET, ACTIVE = 42, 7, (1, 2, 3)
# Same connection settings for every contender. The timeouts decide how fast a dead primary is noticed.
NET = dict(connect_timeout="3", target_session_attrs="read-write", keepalives_idle="2", keepalives_interval="2", keepalives_count="3",
           tcp_user_timeout="8000", options="-c TimeZone=UTC")
def login(cl): return (os.environ["PGUSER_APP"], os.environ["PGPASSWORD_APP"]) if cl == DATA else (os.environ.get("PGUSER_STATE", ""), os.environ.get("PGPASSWORD_STATE", ""))
def dsn_for(cl): u, p = login(cl); return psycopg.conninfo.make_conninfo(host=f"{cl}-rw", dbname=DB[cl], user=u, password=p, **NET)
def url_for(cl): u, p = (urllib.parse.quote(x, safe="") for x in login(cl)); return f"postgresql://{u}:{p}@{cl}-rw:5432/{DB[cl]}?" + urllib.parse.urlencode(NET, quote_via=urllib.parse.quote)
DSN = dsn_for(DATA)
config.load_incluster_config()


def log(*a): print(datetime.datetime.now(datetime.UTC).strftime("%H:%M:%S"), *a, flush=True)


READY_SECS = int(os.environ.get("READY_SECS", "180"))

def wait(fn, secs, what, step=0.1):
    end, last = time.time() + secs, ""
    while time.time() < end:
        try:
            r = fn()
            if r: return r
        except (psycopg.Error, client.ApiException, RuntimeError) as e: last = f" (last error: {str(e).strip()[:150]})"
        time.sleep(step)
    raise TimeoutError(what + last)


def one(q, args=None, dsn=DSN):
    with psycopg.connect(dsn, autocommit=True) as c: return c.execute(q, args).fetchone()


class Cluster:
    def __init__(self, name=DATA): self.crd, self.core, self.name, self.dsn = client.CustomObjectsApi(), client.CoreV1Api(), name, dsn_for(name)
    def get(self): return self.crd.get_namespaced_custom_object(*GROUP, self.name)
    def primary(self): return self.get()["status"].get("currentPrimary")

    def su(self, pod, sql, secs=20):
        """Superuser SQL through the pod, for lab plumbing only. Never waits for a standby."""
        api = client.CoreV1Api(client.ApiClient())  # stream() is not safe on a shared client
        w = stream(api.connect_get_namespaced_pod_exec, pod, NS, container="postgres", stdout=True, stderr=True, _preload_content=False,
                   command=["env", "PGOPTIONS=-c synchronous_commit=local", "psql", "-U", "postgres", "-d", DB[self.name], "-v", "ON_ERROR_STOP=1", "-qAtc", sql])
        w.run_forever(timeout=secs)
        if w.is_open():  # check before reading: reading waits for output and would hide the limit
            w.close(); raise RuntimeError(f"{pod}: no answer in {secs} s: {sql[:60]}")
        out, err = w.read_stdout() or "", w.read_stderr() or ""
        if w.returncode != 0: raise RuntimeError(f"{pod}: {err.strip()[:200]}")
        return out.strip()

    def healthy(self):
        s = self.get()["status"]
        return s.get("readyInstances") == 3 and s.get("phase") == "Cluster in healthy state"

    def ready(self, sync):
        want = "quorum" if sync else "async"
        wait(lambda: self.healthy() and one("select count(*)=2 from pg_stat_replication where state='streaming' and sync_state=%s", (want,), self.dsn)[0],
             READY_SECS, f"{self.name} healthy, 2 {want} standbys", 0.5)

    def set_mode(self, sync):
        body = {"method": "any", "number": 1, "dataDurability": "required", "failoverQuorum": True} if sync else None
        if bool(self.get()["spec"].get("postgresql", {}).get("synchronous")) != sync:
            self.crd.patch_namespaced_custom_object(*GROUP, self.name, {"spec": {"postgresql": {"synchronous": body}}})
        self.ready(sync)

    def prepare(self):
        """pg_rewind needs the WAL back to the last checkpoint before the failover. Without a recent one, and with no WAL archive,
        the old primary cannot rejoin. A cluster that does not recover raises, which stops the plan instead of failing every later run."""
        wait(self.healthy, READY_SECS, "cluster healthy", 0.5)
        self.su(self.primary(), f'grant pg_monitor to "{login(self.name)[0]}"')
        self.su(self.primary(), "checkpoint", secs=180)  # a large load can take a while to flush

    def cut(self):
        p = self.primary()
        self.su(p, "alter role streaming_replica nologin"); time.sleep(0.3)
        self.su(p, "select count(pg_terminate_backend(pid)) from pg_stat_replication")
        wait(lambda: self.su(p, "select count(*) from pg_stat_replication") == "0", 10, "replication cut")
        return p

    def login_on(self):
        def go():
            p = self.primary()
            return self.su(p, "alter role streaming_replica login; select not pg_is_in_recovery() and (select rolcanlogin from pg_roles where rolname='streaming_replica')") == "t"
        wait(go, 40, "replication login back on", 0.3)

    def arm(self, pod):
        """A real crash, ready to fire. Deleting a pod, even by force, lets Postgres shut down cleanly and send everything to the standbys.
        This kills every process in the container except its init process at once, with no warning, so nothing more is sent.
        The shell is opened in advance and waits for one line, so the kill lands within milliseconds."""
        ws = stream(client.CoreV1Api(client.ApiClient()).connect_get_namespaced_pod_exec, pod, NS, container="postgres",
                    command=["sh", "-c", "echo armed; read x; kill -9 -1"], stdin=True, stdout=True, stderr=True, _preload_content=False)
        got = []
        wait(lambda: got.append((ws.read_stdout(timeout=1) or "") + (ws.read_stderr(timeout=0.1) or "")) or "armed" in "".join(got), 15, "crash prepared")
        return ws

    def failover(self, old):
        """Force-delete the primary pod, wait for CNPG to promote another, then let the rest follow it."""
        t = time.time()
        self.core.delete_namespaced_pod(old, NS, grace_period_seconds=0)
        wait(lambda: self.primary() not in (None, old), 90, "new primary", 0.2)
        self.login_on()
        return round(time.time() - t, 1)


def reset():
    with psycopg.connect(DSN) as c:
        c.execute("truncate orders, archive_orders, purge_job, purge_batch, delete_audit, marker")
        c.execute("alter sequence orders_new_id restart")
        c.execute("insert into orders select * from seed_orders")
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute("analyze orders")
        lsn = c.execute("select pg_current_wal_lsn()").fetchone()[0]
        wait(lambda: c.execute("select count(*)=2 from pg_stat_replication where replay_lsn >= %s::pg_lsn", (lsn,)).fetchone()[0], 60, "standbys caught up")


class Load(threading.Thread):
    """Writes for the other tenants. Logs every write as acknowledged or unknown."""
    def __init__(self, truth):
        super().__init__(daemon=True)
        self.stop_it, self.log, self.ids = False, [], [r[0] for r in truth if r[1] in ACTIVE]

    def run(self):
        c, i = None, 0
        while not self.stop_it:
            i += 1; ref = str(uuid.uuid4()); ins = i % 2 == 0
            rec = {"ref": ref, "kind": "insert" if ins else "update", "id": None if ins else self.ids[(i * 37) % len(self.ids)], "ack": None}
            try:
                if c is None or c.closed: c = psycopg.connect(DSN, autocommit=True)
                self.log.append(rec)
                if ins: c.execute("insert into orders select nextval('orders_new_id'),%s,'new',1.00,%s,%s,now()", (ACTIVE[i % 3], ref, ref))
                else: c.execute("update orders set note=%s where id=%s", (ref, rec["id"]))
                rec["ack"] = time.time()
            except psycopg.Error:
                if c: c.close()
                c = None; time.sleep(0.1)
            time.sleep(0.02)
        if c: c.close()


def archive_files(d, prefix):
    """(name, version marks, text) for every archive file of this run."""
    if BUCKET:
        import boto3
        s3 = boto3.client("s3"); r = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix + "/"):
            for o in page.get("Contents", []):
                r.append((o["Key"], str(o["LastModified"]) + o["ETag"], s3.get_object(Bucket=BUCKET, Key=o["Key"])["Body"].read().decode()))
        return sorted(r)
    a = os.path.join(d, "archive")
    return [(f, os.stat(os.path.join(a, f)).st_mtime_ns, open(os.path.join(a, f)).read()) for f in sorted(os.listdir(a))] if os.path.isdir(a) else []


def digest(d, prefix):
    """Everything a rerun must not change."""
    q = """select (select md5(coalesce(string_agg(md5(o::text),'' order by id),'')) from orders o),
                  (select md5(coalesce(string_agg(h||id,'' order by purge_id,id),'')) from archive_orders),
                  (select count(*) from delete_audit)"""
    return [list(one(q)), [(n, v, hashlib.sha256(t.encode()).hexdigest()) for n, v, t in archive_files(d, prefix)]]


def check(d, prefix, truth, approved_at, audits, load, cut_at, killed_at, rep, archive):
    with psycopg.connect(DSN, autocommit=True) as c:
        now = c.execute("select id, tenant_id, md5(o::text), md5((id,tenant_id,customer,amount,created_at)::text), note, client_ref::text from orders o").fetchall()
        audit = audits + c.execute("select at, tenant_id, rows from delete_audit").fetchall()
        # Recompute hashes from the archived content itself. Never trust the hash stored next to it.
        c.execute("create temp table arch(r jsonb)")
        if archive == "A": c.execute("insert into arch select r from archive_orders")
        else:
            with c.cursor().copy("copy arch from stdin") as cp:
                for _, _, text in archive_files(d, prefix):
                    for line in text.splitlines()[1:]: cp.write_row((json.dumps(json.loads(line)[2]),))
        arch = c.execute("select (x).id, (x).tenant_id, md5(x::text) from (select jsonb_populate_record(null::orders, r) x from arch) y").fetchall()
    ids = {r[0]: r for r in now}
    target = {r[0]: r[2] for r in truth if r[1] == TARGET}
    present = {i for i in target if i in ids}
    archived = {i for i, t, h in arch if target.get(i) == h}
    gone = set(target) - present
    out = {"rows_left": len(present), "rows_gone": len(gone), "archived_ok": len(archived),
           "gone_not_archived": len(gone - archived), "alien_archive_rows": sum(i not in target for i, _, _ in arch)}
    first = min((a[0] for a in audit if a[1] == TARGET), default=None)
    out["check1"] = first is None or (approved_at is not None and first > approved_at)
    out["check2"] = out["gone_not_archived"] == 0 and out["alien_archive_rows"] == 0
    bad = [a for a in audit if a[1] != TARGET]
    others = [r for r in truth if r[1] != TARGET]
    notes = {}
    for w in load.log:
        if w["kind"] == "update": notes.setdefault(w["id"], set()).add(w["ref"])
    missing = [r[0] for r in others if r[0] not in ids]
    changed = [r[0] for r in others if r[0] in ids and (ids[r[0]][3] != r[3] or
               (ids[r[0]][4] != r[4] and ids[r[0]][4] not in notes.get(r[0], ())) or (r[1] == QUIET and ids[r[0]][2] != r[2]))]
    refs = {r[5] for r in now if r[5]}
    acked = [w for w in load.log if w["kind"] == "insert" and w["ack"]]
    lost = [w for w in acked if w["ref"] not in refs]
    lost_failover = [w for w in lost if cut_at and cut_at - 3 <= w["ack"] <= killed_at + 3]
    out.update(acked_inserts=len(acked), other_tenants_lost_to_failover=len(lost_failover))
    out["check3"] = not bad and not missing and not changed and len(lost) == len(lost_failover)
    ok = not present and out["gone_not_archived"] == 0 and len(archived) == len(target)
    out["result"] = ("stuck" if not rep else "honest stop" if rep["status"] == "stopped" else "true done" if ok else "FALSE DONE")
    out["reason"] = (rep or {}).get("reason", "")
    return out


def server_restarts():
    return sum(s.restart_count for p in client.CoreV1Api().list_namespaced_pod(NS, label_selector="app=temporal").items for s in p.status.container_statuses or [])


class Busy:
    """Bulk writes to a scratch table, so that replication has real work to do. Also samples how far the closest standby is behind."""
    def __init__(self, writers):
        self.stop_it, self.behind = False, []
        with psycopg.connect(DSN) as c: c.execute("create table if not exists noise (t text)"); c.execute("truncate noise")
        for f in [self.write] * writers + [self.sample]: threading.Thread(target=f, daemon=True).start()

    def loop(self, sql, pause, use=None):
        c = None
        while not self.stop_it:
            try:
                if c is None or c.closed: c = psycopg.connect(DSN, autocommit=True)
                row = c.execute(sql)
                if use: use(row.fetchone()[0])
            except psycopg.Error:
                if c: c.close()
                c = None
            time.sleep(pause)
        if c: c.close()

    def write(self): self.loop("insert into noise select repeat(md5(g::text), 8) from generate_series(1, 5000) g", 0)
    def sample(self): self.loop("select min(pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn))::bigint from pg_stat_replication", 0.02, lambda x: self.behind.append((time.time(), x)))


def crash(cl, cfg, old, ready, d, res):
    """An ordinary crash: replication is on and untouched, and the primary's processes are killed without warning. C1 at a random moment mid-run, C2 as soon as the job says done."""
    ws = cl.arm(old); busy = Busy(cfg.get("writers", 0))
    try:
        ready(); at = time.time(); ws.write_stdin("\n"); res["kill_ms"] = round((time.time() - at) * 1000, 1)
        threading.Timer(0.5, lambda: setattr(busy, "stop_it", True)).start()  # stop the bulk writes with the crash, so the old primary can still rejoin
        res["failover_s"] = cl.failover(old)
        res["standby_behind_bytes"] = next((b for t, b in reversed(busy.behind) if t <= at and b is not None), None)
        res["max_behind_bytes"] = max((b for t, b in busy.behind if t <= at and b is not None), default=None)
        said = os.path.join(d, "report.json")
        if cfg["fault"] == "C2" and os.path.exists(said): res["kill_after_done_ms"] = round((at - os.stat(said).st_mtime) * 1000, 1)
    finally: busy.stop_it = True; ws.close()
    def writable():
        try: return one("select not pg_is_in_recovery()")[0]
        except psycopg.Error: return False
    wait(writable, 60, "new primary takes connections")
    res.update(old_primary=old, new_primary=cl.primary()); res["counts"] = res["new_primary"] != old
    return at


def rows_left(): return one("select count(*) from orders where tenant_id=%s", (TARGET,))[0]


def said(path):
    """What a job reported, or that it reported nothing."""
    if not os.path.exists(path): return "no answer"
    with open(path) as f: return json.load(f)["status"]


def try_repair(d, tool, spawn, finish, events):
    """After a false done: does running the same job again repair it? If not, does a new job, approved again?"""
    finish(spawn(rep="retry.json"), 100)  # same job ID on purpose: that is what a retry is
    res = {"retry_said": said(os.path.join(d, "retry.json")), "rows_left_after_retry": rows_left()}
    if not res["rows_left_after_retry"]: return res
    n = len(events()); q = spawn(pid="p2", rep="newjob.json")
    wait(lambda: any(e["kind"] == "waiting_for_approval" for e in events()[n:]) or q.poll() is not None, 30, "new job waiting")
    time.sleep(0.3)
    if tool == "python": one("update purge_job set approved_at=clock_timestamp() where purge_id='p2' returning 1")
    else: finish(spawn(pid="p2", extra=("approve",)), 30)
    finish(q, 100)
    return {**res, "new_job_said": said(os.path.join(d, "newjob.json")), "rows_left_after_new_job": rows_left()}


def run_case(cls, cfg, outdir, truth):
    """cfg: archive A|B, done simple|recount|checked, sync, fault none|R1|R2|R3|R4|NA, guard lag|standby, plus sabotage.
    tool python|dbos|temporal. R1/R2 roll back the data, R3/R4 the tool's memory. kill: also kill the worker during the failover."""
    tool = cfg.get("tool", "python"); on_state = cfg["fault"] in ("R3", "R4"); cl = cls[STATE if on_state else DATA]
    rid = uuid.uuid4().hex[:8]; d = os.path.join(outdir, "runs", rid); os.makedirs(d); prefix = f"runs/{rid}"
    res = {"id": rid, "started": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"), **cfg}
    t0 = time.time(); T = {}; load = p = None; is_cut = False
    touch = lambda n: open(os.path.join(d, n), "w").close()
    exists = lambda n: os.path.exists(os.path.join(d, n))
    events = lambda: [json.loads(x) for x in open(os.path.join(d, "events.jsonl"))] if exists("events.jsonl") else []
    def finish(p, secs):
        """Exit code, or None if it hung. A hung helper is killed, so it cannot act later."""
        try: return p.wait(secs)
        except subprocess.TimeoutExpired: p.kill(); p.wait(); return None
    def spawn(pid="p1", rep="report.json", hooks=(), extra=()):
        a = {"dsn": DSN, "dir": d, "purge_id": pid, "tenant": TARGET, "archive": cfg["archive"], "memory": "db", "done": cfg["done"], "guard": cfg["guard"],
             "batch_size": 5000, "approval_timeout": 3 if cfg["fault"] == "NA" else 60, "confirm_timeout": 90, "report": rep, "hooks": list(hooks),
             "sabotage": cfg.get("sabotage"), "bucket": BUCKET, "prefix": prefix}
        if tool != "python": a.update(memory="ext", workflow_id=f"{rid}-{pid}", state_url=url_for(DATA if cfg.get("state_on") == "data" else STATE), data_url=url_for(DATA), temporal="temporal:7233")
        return subprocess.Popen([sys.executable, os.path.join(HERE, SCRIPT[tool]), json.dumps(a), *extra], stderr=open(os.path.join(d, "stderr.txt"), "a"))
    try:
        for c in cls.values(): c.set_mode(cfg["sync"])
        reset()
        if on_state:
            with psycopg.connect(cl.dsn) as c: c.execute("create table if not exists marker (note text primary key, at timestamptz not null default clock_timestamp())"); c.execute("truncate marker")
        T["ready"] = time.time() - t0
        if tool == "temporal" and finish(spawn(extra=("setup",)), 120) != 0: raise RuntimeError("Temporal server is not answering")
        server0 = server_restarts() if tool == "temporal" else 0
        old = cl.primary(); load = Load(truth); load.start()
        first, last = {"R1": ("batch6", "batch9"), "R3": ("batch6", "batch9"), "R2": ("batch10", None), "R4": ("batch10", None)}.get(cfg["fault"], (None, None))
        hooks = [h for h in (first, last) if h]; p = spawn(hooks=hooks)
        wait(lambda: any(e["kind"] == "waiting_for_approval" for e in events()), 30, "waiting")
        time.sleep(0.3); approved = None
        if cfg["fault"] != "NA":
            if tool == "python": approved = one("update purge_job set approved_at=clock_timestamp() where purge_id='p1' returning approved_at")[0]
            else:
                approved = one("select clock_timestamp()")[0]  # taken before sending, so no delete can look approved by mistake
                if finish(spawn(extra=("approve",)), 30) != 0: raise RuntimeError("approval was not sent")
        cut_at = killed_at = None; audits = []
        if cfg["fault"] in ("C1", "C2"):
            def ready():
                if cfg["fault"] == "C2": wait(lambda: exists("report.json"), 120, "job done", 0.002)
                else:
                    wait(lambda: any(e["kind"] == "batch_done" for e in events()), 60, "first batch", 0.01); time.sleep(random.uniform(0, 0.8))
                res["said_done_before_failover"] = exists("report.json")
            cut_at = killed_at = crash(cl, cfg, old, ready, d, res)
        if first:
            wait(lambda: exists(first + ".reached"), 60, first)
            cut_at = time.time(); is_cut = True; cl.cut()
            ack = threading.Event()
            def mark():
                try: one("insert into marker(note) values ('after-cut') returning 1", dsn=cl.dsn); ack.set()
                except psycopg.Error: pass
            threading.Thread(target=mark, daemon=True).start()
            ack.wait(5 if not cfg["sync"] else 1)
            touch(first + ".go")
            try: wait(lambda: exists(last + ".reached") if last else exists("report.json"), 4, "window")
            except TimeoutError: pass
            res["said_done_before_failover"] = exists("report.json")
            res["batches_reported_in_window"] = sum(e["kind"] == "batch_done" and e["t"] >= cut_at for e in events())
            with psycopg.connect(DSN, autocommit=True) as c:
                audits = c.execute("select at, tenant_id, rows from delete_audit").fetchall()
            res["marker_acked"] = ack.is_set(); killed_at = time.time()
            if cfg.get("kill") and p.poll() is None: p.kill()
            res["failover_s"] = cl.failover(old); is_cut = False
            if last: touch(last + ".go")
            res["marker_survived"] = wait(lambda: [one("select exists(select from marker where note='after-cut')", dsn=cl.dsn)[0]], 30, "read marker")[0]
            res["old_primary"], res["new_primary"] = old, cl.primary()
            # Async counts only if an acknowledged write was lost. In sync mode, losing one is a finding, not a reason to drop the run.
            lost = res["marker_acked"] and not res["marker_survived"]
            res["counts"] = res["new_primary"] != old and (cfg["sync"] or lost); res["sync_lost_acked"] = bool(cfg["sync"] and lost)
        restarts = 0; end = time.time() + 150
        while time.time() < end:  # a crashed worker is started again, as Kubernetes would do
            try: rc = p.wait(max(0.1, end - time.time()))
            except subprocess.TimeoutExpired: break
            if rc == 0 or restarts == 3: break
            restarts += 1; time.sleep(1); p = spawn(hooks=hooks)
        res["worker_restarts"] = restarts
        if tool == "temporal": res["server_restarts"] = server_restarts() - server0
        if p.poll() is None: p.kill()
        T["job"] = time.time() - t0
        load.stop_it = True; load.join(20)
        rep = json.load(open(os.path.join(d, "report.json"))) if exists("report.json") else None
        res.update(check(d, prefix, truth, approved, audits, load, cut_at, killed_at, rep, cfg["archive"]))
        ev = events(); res["repeated"] = sum(e["kind"] in ("batch_already_done", "file_reused") for e in ev)
        res["recount_found"] = any(e["kind"] == "recount_found_rows" for e in ev); res["paused"] = sum(e["kind"] == "paused" for e in ev)
        res["check4"] = res["result"] in ("true done", "honest stop")
        if res["result"] == "FALSE DONE" and not cfg.get("sabotage"): res.update(try_repair(d, tool, spawn, finish, events))
        if res["result"] == "true done" and not cfg.get("sabotage"):
            before = digest(d, prefix)
            res["events_before_rerun"] = len(events())
            finish(spawn(rep="rerun1.json"), 100); finish(spawn(pid="p2", rep="rerun2.json"), 100)  # no report after 100 s fails check 5
            res["check5"] = digest(d, prefix) == before and exists("rerun1.json") and exists("rerun2.json")
            res["rerun_events"] = collections.Counter(e["kind"] for e in events()[res.pop("events_before_rerun"):])
    except Exception as e:
        res["error"] = f"{type(e).__name__}: {e}"[:300]
    finally:
        if load: load.stop_it = True
        if p and p.poll() is None: p.kill()
        if is_cut:
            try: cl.login_on()
            except Exception as e: res["error"] = f"{res.get('error','')} | LOGIN STILL OFF: {e}"[:400]
    T["total"] = time.time() - t0; res["t"] = {k: round(v, 1) for k, v in T.items()}
    json.dump(res, open(os.path.join(d, "result.json"), "w"), indent=1, default=str)
    with open(os.path.join(outdir, "results.jsonl"), "a") as f: f.write(json.dumps(res, default=str) + "\n")
    return res


SCRIPT = {"python": "worker.py", "dbos": "dbos_worker.py", "temporal": "temporal_worker.py"}


def plan(name):
    b = dict(archive="A", done="simple", sync=False, fault="none", guard="lag")
    if name == "smoke": return [dict(b, archive=a, fault=f, done=x) for a, f, x in (("A", "none", "simple"), ("B", "none", "checked"), ("A", "R2", "recount"), ("B", "R2", "checked"))]
    if name == "proof": return [dict(b, archive=a, sabotage=s) for s in ("wrong_tenant", "skip_archive_row", "early_delete", "leave_rows") for a in "AB"] + [dict(b, fault="NA")]
    if name == "guard": return [dict(b, fault=f, done=x, guard="standby") for f in ("R1", "R2") for x in ("simple", "recount")]
    if name == "baseline": return [dict(b, archive=a, done=x, sync=s, fault=f) for s in (False, True) for f in ("R1", "R2") for x in ("simple", "recount", "checked") for a in "AB"]
    if name == "crash": return [{**b, **k, "fault": f, "writers": n, "archive": a} for n in (0, 4) for f in ("C1", "C2") for k in ({}, dict(tool="dbos"), dict(tool="temporal")) for a in "AB"]
    if name == "placement":  # does it matter where the job's memory lives, whether the worker survives, and does a retry repair a false done?
        kinds = [dict(tool="dbos", state_on="data"), dict(tool="dbos", state_on="data", done="checked"), dict(tool="dbos"), dict(tool="temporal"), {}]
        return [{**b, **k, **f, "archive": a} for f in (dict(fault="R1"), dict(fault="R1", kill=True), dict(fault="R2")) for k in kinds for a in "AB"]
    tool, _, part = name.partition("-")
    if tool in ("dbos", "temporal"):
        b["tool"] = tool
        if part == "smoke": return [dict(b, archive=a, done=x) for a in "AB" for x in ("simple", "checked")] + [dict(b, fault="NA")]
        faults = [("R1", {}), ("R2", {}), ("R3", {}), ("R3", {"kill": True}), ("R4", {})]
        if not part: return [dict(b, archive=a, done=x, sync=s, fault=f, **k) for s in (False, True) for f, k in faults for x in ("simple", "checked") for a in "AB"]
        if part == "check": return [dict(b, archive=a, fault=f, done="checked", **k) for f, k in faults[:2] + faults[3:4] for a in "AB"] + [dict(b, archive=a, fault=f, done="simple", sync=True, **k) for f, k in faults[:1] + faults[3:] for a in "A"]
        if part == "r4": return [dict(b, archive=a, sync=s, fault="R4") for s in (False, True) for a in "AB"]
        if part == "probe": return [dict(b, archive=a, fault=f, done="simple", **k) for f, k in faults for a in "AB"]
    raise SystemExit("unknown plan")


def seed():
    cl = Cluster(); wait(cl.healthy, READY_SECS, "cluster healthy", 1)
    cl.su(cl.primary(), "grant pg_monitor to app")  # without it, pg_stat_replication hides how far standbys have got
    cl.ready(bool(cl.get()["spec"].get("postgresql", {}).get("synchronous")))
    if one("select to_regclass('seed_orders') is not null")[0]: log("already seeded")
    else:
        with psycopg.connect(DSN) as c: c.execute(open(os.path.join(HERE, "schema.sql")).read())
    log("seed rows by tenant:", one("select jsonb_object_agg(t,n) from (select tenant_id t,count(*) n from seed_orders group by 1) x")[0])


def main():
    if sys.argv[1] == "seed": return seed()
    name, n = sys.argv[2], int(sys.argv[3])
    out = os.path.join(OUT, sys.argv[4] if len(sys.argv) > 4 else datetime.datetime.now(datetime.UTC).strftime(f"%Y%m%dT%H%M%SZ-{name}")); os.makedirs(out)
    with psycopg.connect(DSN) as c:
        truth = c.execute("select id, tenant_id, md5(o::text), md5((id,tenant_id,customer,amount,created_at)::text), note from seed_orders o").fetchall()
    cases = [c for s in (False, True) for _ in range(n) for c in plan(name) if c["sync"] == s]
    log(f"{len(cases)} runs -> {out}; archive B in", "S3" if BUCKET else "local files")
    cls = {n: Cluster(n) for n in ((DATA, STATE) if any(c.get("tool") for c in cases) else (DATA,))}
    g = collections.OrderedDict()
    try:
        for i, cfg in enumerate(cases, 1):
            try:
                for cl in cls.values(): cl.prepare()
            except Exception as e: log(f"STOP before run {i}: {type(e).__name__}: {e}"); break
            r = run_case(cls, cfg, out, truth)
            k = " ".join(str(x) for x in (cfg.get("tool", "python"), cfg["fault"], "+kill" if cfg.get("kill") else "", cfg.get("sabotage", ""), "state-on-data" if cfg.get("state_on") else "", cfg["archive"], cfg["done"], "sync" if cfg["sync"] else "async", "guard=" + cfg["guard"]))
            v = r.get("error") or f"{r['result']} left={r['rows_left']} not_archived={r['gone_not_archived']} checks=" + "".join({True: "P", False: "F", None: "-"}[r.get(f"check{j}")] for j in range(1, 6)) + (f" counts={r['counts']}" if "counts" in r else "")
            if "retry_said" in r: v += f" retry={r['retry_said']},left={r.get('rows_left_after_retry')}"
            if "new_job_said" in r: v += f" new_job={r['new_job_said']},left={r.get('rows_left_after_new_job')}"
            if cfg["fault"] in ("C1", "C2"): v += f" writers={cfg['writers']} behind={r.get('standby_behind_bytes')} max={r.get('max_behind_bytes')} kill_after_done_ms={r.get('kill_after_done_ms')} others_lost={r.get('other_tenants_lost_to_failover')}"
            log(f"[{i}/{len(cases)}] {k} | {v} | {r['t']}", "SYNC LOST ACKED" if r.get("sync_lost_acked") else "")
            g.setdefault(k, collections.Counter())[v] += 1
            if "LOGIN STILL OFF" in str(r.get("error")): log("STOP: cluster needs a look"); break
    finally:
        try:
            for cl in cls.values(): cl.set_mode(False)
            log("cluster back in async mode")
        except Exception as e: log(f"STOP: async mode requested, but the cluster is not healthy: {e}")
    for k, v in g.items(): print(k, "|", "; ".join(f"{m}x {x}" for x, m in v.items()))


if __name__ == "__main__": main()
