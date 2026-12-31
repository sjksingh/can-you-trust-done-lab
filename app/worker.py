"""Baseline purge worker for CNPG: plain Python and Postgres, no workflow tool. Grew out of mac/worker.py.
Config is one JSON argument. Hooks are test-only pause points; with none configured they do nothing."""
import hashlib, json, os, sys, time
import psycopg

C = json.loads(sys.argv[1])
D, PID, TENANT = C["dir"], C["purge_id"], C["tenant"]
FILES = os.path.join(D, "archive")
STATE = os.path.join(D, f"state-{PID}.json")


class Stop(Exception):
    """Stop on purpose, with a reason a person can act on."""


def event(kind, **kw):
    with open(os.path.join(D, "events.jsonl"), "a") as f:
        f.write(json.dumps({"t": time.time(), "kind": kind, **kw}) + "\n")


def hook(name):
    if name in C.get("hooks", []):
        open(os.path.join(D, f"{name}.reached"), "w").close()
        while not os.path.exists(os.path.join(D, f"{name}.go")):
            time.sleep(0.02)


def report(status, **kw):
    """What the job tells people. It lives outside the database, like an email or a ticket."""
    path = os.path.join(D, C["report"])
    with open(path + ".tmp", "w") as f:
        json.dump({"status": status, "t": time.time(), **kw}, f)
    os.replace(path + ".tmp", path)
    event("report", status=status, **kw)


# ---- the job's memory: in the data database ("db"), or outside it ("ext") ----
class DbMemory:
    def load(self, c):
        r = c.execute("select status, max_id, planned, approved_at from purge_job where purge_id=%s", (PID,)).fetchone()
        if not r: return None
        b = c.execute("select batch_no, lo, hi, planned, done from purge_batch where purge_id=%s order by 1", (PID,)).fetchall()
        return {"status": r[0], "max_id": r[1], "planned": r[2], "approved": r[3] is not None,
                "batches": [dict(zip(("no", "lo", "hi", "planned", "done"), x)) for x in b]}

    def create(self, c, max_id, planned, batches):
        with c.transaction():
            c.execute("insert into purge_job(purge_id,tenant_id,max_id,planned,status) values (%s,%s,%s,%s,'waiting')",
                      (PID, TENANT, max_id, planned))
            with c.cursor() as cur:
                cur.executemany("insert into purge_batch values (%s,%s,%s,%s,%s)", [(PID, *b) for b in batches])

    def batch_done_in_tx(self, c, no):
        c.execute("update purge_batch set done=true where purge_id=%s and batch_no=%s", (PID, no))

    def batch_done_after(self, no): pass

    def reopen(self, c, nos):
        c.execute("update purge_batch set done=false where purge_id=%s and batch_no=any(%s)", (PID, nos))

    def finish(self, c):
        c.execute("update purge_job set status='done' where purge_id=%s", (PID,))


class ExtMemory:
    """A stand-in for any tool that keeps its progress somewhere other than the data database."""
    def _read(self):
        try:
            with open(STATE) as f: return json.load(f)
        except FileNotFoundError: return None

    def _write(self, s):
        with open(STATE + ".tmp", "w") as f:
            json.dump(s, f); f.flush(); os.fsync(f.fileno())
        os.replace(STATE + ".tmp", STATE)

    def load(self, c):
        s = self._read()
        if s: s["approved"] = os.path.exists(os.path.join(D, f"approval-{PID}.json"))
        return s

    def create(self, c, max_id, planned, batches):
        self._write({"status": "waiting", "max_id": max_id, "planned": planned,
                     "batches": [dict(zip(("no", "lo", "hi", "planned"), b), done=False) for b in batches]})

    def _set(self, nos, v):
        s = self._read()
        for b in s["batches"]:
            if b["no"] in nos: b["done"] = v
        self._write(s)

    def batch_done_in_tx(self, c, no): pass
    def batch_done_after(self, no): self._set([no], True)
    def reopen(self, c, nos): self._set(nos, False)

    def finish(self, c):
        s = self._read(); s["status"] = "done"; self._write(s)


MEM = DbMemory() if C["memory"] == "db" else ExtMemory()

RANGE = "tenant_id=%s and id between %s and %s"


def remaining(c, b):
    return c.execute(f"select count(*) from orders where {RANGE}", (TENANT, b["lo"], b["hi"])).fetchone()[0]


# ---- archive A: copy and delete in one transaction ----
def batch_a(c, b):
    with c.transaction():
        have = c.execute("select count(*) from archive_orders where purge_id=%s and batch_no=%s", (PID, b["no"])).fetchone()[0]
        left = remaining(c, b)
        if have == b["planned"] and left == 0:
            event("batch_already_done", no=b["no"])
        elif have == 0 and left == b["planned"]:
            skip = " and o.id <> %d" % b["lo"] if C.get("sabotage") == "skip_archive_row" and b["no"] == 2 else ""
            c.execute(f"""with gone as (delete from orders o where {RANGE} returning o.*),
                          kept as (select * from gone o where true{skip})
                          insert into archive_orders select %s,%s,md5(k::text),to_jsonb(k),k.id
                          from (select o::orders as k0, o.* from kept o) x, lateral (select (x.k0).*) k""",
                      (TENANT, b["lo"], b["hi"], PID, b["no"]))
            sabotage_wrong_tenant(c, b)
        else:
            raise Stop(f"batch {b['no']}: planned {b['planned']} rows, found {left} in the table and {have} in the archive")
        MEM.batch_done_in_tx(c, b["no"])
    MEM.batch_done_after(b["no"])


# ---- archive B: one file per batch, never overwritten ----
def name_for(no): return f"tenant-{TENANT}_{PID}_batch-{no:05d}.jsonl"


class LocalStore:
    def __init__(self): os.makedirs(FILES, exist_ok=True)
    def exists(self, name): return os.path.exists(os.path.join(FILES, name))
    def read(self, name):
        with open(os.path.join(FILES, name)) as f: return f.read()

    def create(self, name, text):
        """Create only if the name is free. A half-written file never gets the final name."""
        path = os.path.join(FILES, name); tmp = f"{path}.{os.getpid()}.tmp"
        with open(tmp, "w") as f:
            f.write(text); f.flush(); os.fsync(f.fileno())
        try: os.link(tmp, path); return True
        except FileExistsError: return False
        finally: os.unlink(tmp)


class S3Store:
    def __init__(self):
        import boto3
        self.b, self.p, self.c = C["bucket"], C["prefix"], boto3.client("s3")

    def exists(self, name):
        r = self.c.list_objects_v2(Bucket=self.b, Prefix=f"{self.p}/{name}", MaxKeys=1)
        return any(o["Key"] == f"{self.p}/{name}" for o in r.get("Contents", []))

    def read(self, name): return self.c.get_object(Bucket=self.b, Key=f"{self.p}/{name}")["Body"].read().decode()

    def create(self, name, text):
        """If-None-Match: * makes S3 refuse the write when the name is taken."""
        from botocore.exceptions import ClientError
        for _ in range(5):
            try:
                self.c.put_object(Bucket=self.b, Key=f"{self.p}/{name}", Body=text.encode(), IfNoneMatch="*"); return True
            except ClientError as e:
                code = e.response["ResponseMetadata"]["HTTPStatusCode"]
                if code == 412: return False
                if code != 409: raise
                time.sleep(0.2)
        raise Stop(f"the archive store kept reporting a conflict for {name}")


STORE = None
def store():
    global STORE
    STORE = STORE or (S3Store() if C.get("bucket") else LocalStore())
    return STORE


def write_new(name, rows):
    body = "".join(json.dumps(r) + "\n" for r in rows)
    head = json.dumps({"rows": len(rows), "sha256": hashlib.sha256(body.encode()).hexdigest()}) + "\n"
    if not store().create(name, head + body): event("file_already_there", name=name)


def read_verified(name):
    head, _, body = store().read(name).partition("\n")
    head, rows = json.loads(head), [json.loads(x) for x in body.splitlines()]
    if head["sha256"] != hashlib.sha256(body.encode()).hexdigest() or head["rows"] != len(rows):
        raise Stop(f"archive file fails its checksum: {name}")
    return rows


def archive_b(c, b):
    name = name_for(b["no"])
    if not store().exists(name):
        rows = c.execute(f"select id, md5(o::text), to_jsonb(o) from orders o where {RANGE} order by id",
                         (TENANT, b["lo"], b["hi"])).fetchall()
        if len(rows) != b["planned"]:
            raise Stop(f"batch {b['no']}: planned {b['planned']} rows, found {len(rows)}, and there is no archive file")
        if C.get("sabotage") == "skip_archive_row" and b["no"] == 2: rows = rows[1:]
        write_new(name, rows)
    else:
        event("file_reused", no=b["no"])


def delete_b(c, b):
    rows = read_verified(name_for(b["no"]))
    if C.get("sabotage") == "skip_archive_row" and b["no"] == 2:
        c.execute("delete from orders where tenant_id=%s and id=%s", (TENANT, b["lo"]))
    elif len(rows) != b["planned"]:
        raise Stop(f"batch {b['no']}: planned {b['planned']} rows, archive file has {len(rows)}")
    with c.transaction():
        c.execute("""delete from orders o using unnest(%s::bigint[], %s::text[]) f(id,h)
                     where o.id=f.id and o.tenant_id=%s and md5(o::text)=f.h""",
                  ([r[0] for r in rows], [r[1] for r in rows], TENANT))
        left = remaining(c, b)
        if left: raise Stop(f"batch {b['no']}: {left} rows differ from the archive file, nothing deleted in this batch")
        sabotage_wrong_tenant(c, b)
        MEM.batch_done_in_tx(c, b["no"])
    MEM.batch_done_after(b["no"])


def sabotage_wrong_tenant(c, b):
    if C.get("sabotage") == "wrong_tenant" and b["no"] == 3:
        c.execute("delete from orders where id=(select min(id) from orders where tenant_id=1)")


def batch_b(c, b):
    archive_b(c, b)
    delete_b(c, b)


# ---- steps ----
def plan_batches(c):
    max_id, n = c.execute("select max(id), count(*) from orders where tenant_id=%s", (TENANT,)).fetchone()
    if not n: raise Stop("nothing to purge: the tenant has no rows")
    batches = c.execute("""select (rn-1)/%s+1, min(id), max(id), count(*) from
        (select id, row_number() over (order by id) rn from orders where tenant_id=%s and id<=%s) x group by 1 order by 1""",
        (C["batch_size"], TENANT, max_id)).fetchall()
    return max_id, n, batches


def precheck(c): MEM.create(c, *plan_batches(c))


def wait_for_approval(c):
    if C.get("sabotage") == "early_delete":
        c.execute("delete from orders where id=(select min(id) from orders where tenant_id=%s)", (TENANT,))
    end = time.time() + C["approval_timeout"]
    event("waiting_for_approval")
    while not MEM.load(c)["approved"]:
        if time.time() > end: raise Stop("no approval before the timeout")
        time.sleep(0.1)


def wait_for_replicas(c):
    """Pause when a standby is over 10 s behind; resume under 2 s.
    guard=lag looks at lag only, so "no standby connected" reads as "no lag". guard=standby also pauses when none is connected."""
    paused = False
    while True:
        n, lag = c.execute("""select count(*), coalesce(extract(epoch from max(replay_lag)),0)
                              from pg_stat_replication where state='streaming'""").fetchone()
        if (n or C["guard"] == "lag") and lag <= (2 if paused else 10): return
        if not paused: event("paused", standbys=n, lag=float(lag))
        paused = True
        time.sleep(0.2)


def confirm(c, job):
    """Returns the batches that still have rows. Checked done: look at the data itself, then wait until a standby holds everything we rely on."""
    left = [b["no"] for b in job["batches"] if remaining(c, b)]
    if left:
        event("recount_found_rows", batches=left)
        MEM.reopen(c, left)
        return left
    if C["archive"] == "A":
        n = c.execute("select count(*) from archive_orders where purge_id=%s", (PID,)).fetchone()[0]
    else:
        n = sum(len(read_verified(name_for(b["no"]))) for b in job["batches"])
    if n != job["planned"]: raise Stop(f"archive has {n} rows, planned {job['planned']}")
    if C["done"] == "recount": return []  # recount only: does not ask whether a standby has it
    lsn = c.execute("select pg_current_wal_lsn()").fetchone()[0]
    end = time.time() + C["confirm_timeout"]
    while not c.execute("select exists(select from pg_stat_replication where flush_lsn >= %s::pg_lsn)", (lsn,)).fetchone()[0]:
        if time.time() > end: raise Stop("rows are gone on the primary, but no standby confirmed it")
        time.sleep(0.05)
    return []


def run(c):
    job = MEM.load(c)
    if job is None:
        precheck(c); job = MEM.load(c)
    if job["status"] == "done":
        report("done", rows=job["planned"], note="already finished, nothing to do"); return
    if not job["approved"]: wait_for_approval(c)
    while True:
        job = MEM.load(c)
        todo = [b for b in job["batches"] if not b["done"]]
        if C.get("sabotage") == "leave_rows": todo = todo[:-1] if len(todo) > 1 else []
        if todo:
            b = todo[0]
            hook(f"batch{b['no']}")
            wait_for_replicas(c)
            (batch_a if C["archive"] == "A" else batch_b)(c, b)
            event("batch_done", no=b["no"])
        elif C["done"] == "simple" or not confirm(c, job):
            MEM.finish(c)
            report("done", rows=job["planned"]); return


def main():
    deadline = None
    while True:
        try:
            with psycopg.connect(C["dsn"], autocommit=True) as c:
                deadline = None
                run(c); return
        except Stop as e:
            report("stopped", reason=str(e)); return
        except psycopg.OperationalError as e:
            deadline = deadline or time.time() + 60
            event("connection_lost", error=str(e).splitlines()[0][:160])
            if time.time() > deadline: report("stopped", reason="database unreachable for 60 s"); return
            time.sleep(0.2)


if __name__ == "__main__": main()
