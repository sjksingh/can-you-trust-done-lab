"""Two small tests for the article.
  python extra.py latency <name> [seconds]   what synchronous replication costs each write: same load, async and sync, in the order async, sync, sync, async
  python extra.py sql <name>                 runs the exact SQL printed in the article, with replication working, cut, and working again"""
import json, os, random, statistics, sys, threading, time
import psycopg
import lab

OUT = os.path.join(lab.OUT, sys.argv[2])


def write_load(secs, writers=8):
    """Each writer commits one small insert at a time, like an application would. Returns every write time in ms."""
    times, errors, end = [], [], time.time() + secs
    def go(k):
        with psycopg.connect(lab.DSN, autocommit=True) as c:
            for i in range(20): c.execute("insert into latency_test(note) values ('warm-up')")
            while time.time() < end:
                t = time.perf_counter()
                try: c.execute("insert into latency_test(note) values (%s)", (f"{k}",)); times.append((time.perf_counter() - t) * 1000)
                except psycopg.Error as e: errors.append(str(e)[:80])
                time.sleep(0.01)
    ts = [threading.Thread(target=go, args=(k,)) for k in range(writers)]
    for t in ts: t.start()
    for t in ts: t.join()
    return times, errors


def latency(secs):
    cl = lab.Cluster(lab.DATA); cl.prepare(); res = []
    with psycopg.connect(lab.DSN) as c: c.execute("create table if not exists latency_test(id bigserial primary key, note text)"); c.execute("truncate latency_test")
    try:
        for sync in (False, True, True, False):
            cl.set_mode(sync); time.sleep(3)
            shown = lab.one("select string_agg(sync_state, ',' order by sync_state) from pg_stat_replication")[0]
            t, err = write_load(secs); t.sort()
            if not t: raise SystemExit(f"no write succeeded, sync={sync}, first error: {err[:1]}")
            q = lambda p: round(t[int(len(t) * p)], 2)
            res.append(dict(sync=sync, standbys=shown, writes=len(t), errors=len(err), p50=q(.5), p95=q(.95), p99=q(.99), max=round(t[-1], 2), mean=round(statistics.fmean(t), 2)))
            lab.log(json.dumps(res[-1]))
    finally: cl.set_mode(False)
    json.dump(res, open(os.path.join(OUT, "latency.json"), "w"), indent=1)


COUNT = "SELECT count(*) FROM orders WHERE tenant_id = 42;"
POSITION = "SELECT pg_current_wal_lsn();"
STANDBY = "SELECT EXISTS (SELECT FROM pg_stat_replication\n               WHERE flush_lsn >= '{}');"


def sql():
    cl = lab.Cluster(lab.DATA); cl.prepare(); lab.reset(); out = []
    def show(c, q):
        r = c.execute(q).fetchone()[0]; lab.log(" ".join(q.split()), "->", r); out.append([q, str(r)]); return r
    with psycopg.connect(lab.DSN, autocommit=True) as c:
        lab.log("before the purge"); assert show(c, COUNT) == 50000
        lab.log("replication cut, then the purge"); cl.cut()
        try:
            c.execute("delete from orders where tenant_id = 42")
            assert show(c, COUNT) == 0; lsn = show(c, POSITION); time.sleep(3); assert show(c, STANDBY.format(lsn)) is False
        finally: cl.login_on()
        lab.log("replication back"); end = time.time() + 60
        while not c.execute(STANDBY.format(lsn)).fetchone()[0]: assert time.time() < end; time.sleep(0.2)
        assert show(c, STANDBY.format(lsn)) is True
    lab.reset(); json.dump(out, open(os.path.join(OUT, "sql.json"), "w"), indent=1); lab.log("the article's SQL behaves as described")


if __name__ == "__main__":
    os.makedirs(OUT)
    latency(int(sys.argv[3]) if len(sys.argv) > 3 else 45) if sys.argv[1] == "latency" else sql()
