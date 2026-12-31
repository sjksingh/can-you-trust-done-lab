"""The same purge as a DBOS workflow. DBOS keeps the job's memory in the state cluster; the archive and delete code is the baseline's.
Same JSON argument as worker.py, plus state_url, data_url and workflow_id.  Extra argument "approve" sends the approval."""
import sys
import psycopg
from dbos import DBOS, DBOSClient, SetWorkflowID, SQLAlchemyDatasource
import worker as w

C = w.C
if len(sys.argv) > 2 and sys.argv[2] == "approve":
    DBOSClient(system_database_url=C["state_url"]).send(C["workflow_id"], "approved", topic="approval", idempotency_key="approval-" + C["workflow_id"])
    sys.exit()

# Open source only: no Conductor. A restarted worker keeps its executor ID and so finds its own unfinished work.
DBOS(config={"name": "wf-lab-purge", "system_database_url": C["state_url"], "executor_id": C["workflow_id"].split("-")[0],
             "application_version": C.get("app_version", "1"), "log_level": "INFO"})
data = SQLAlchemyDatasource.create(C["data_url"])


class NoMemory:
    """DBOS remembers finished steps, so the shared code has nothing to record."""
    def batch_done_in_tx(self, c, no): pass
    def batch_done_after(self, no): pass
    def reopen(self, c, nos): pass
w.MEM = NoMemory()


class InTx:
    """Lets the shared SQL run inside the DBOS datasource transaction, through SQLAlchemy, so DBOS sees and handles its errors."""
    def __init__(self): self.c = data.sql_session().connection()
    def execute(self, q, args=()): return self.c.exec_driver_sql(q, tuple(args)) if args else self.c.exec_driver_sql(q)
    def transaction(self): return self
    def __enter__(self): return self
    def __exit__(self, *a): return False


# Reads and file writes can be repeated safely. Same patience as the baseline: about 60 s of a missing database.
again = dict(retries_allowed=True, max_attempts=40, interval_seconds=0.2, backoff_rate=1.5, max_interval_seconds=2, should_retry=lambda e: not isinstance(e, w.Stop))
def connect(): return psycopg.connect(C["dsn"], autocommit=True)


@DBOS.step(**again)
def plan():
    with connect() as c: max_id, n, batches = w.plan_batches(c)
    return {"max_id": max_id, "planned": n, "batches": [dict(zip(("no", "lo", "hi", "planned"), b)) for b in batches]}

@DBOS.step(**again)
def wait_for_replicas():
    with connect() as c: w.wait_for_replicas(c)

@DBOS.step(**again)
def archive_file(b):
    with connect() as c: w.archive_b(c, b)

@data.transaction(isolation_level="READ COMMITTED")  # the baseline's level; DBOS defaults to SERIALIZABLE
def move_rows(b): (w.batch_a if C["archive"] == "A" else w.delete_b)(InTx(), b)

@DBOS.step(**again)
def confirm(job):
    with connect() as c: return w.confirm(c, job)


@DBOS.workflow()
def purge():
    try:
        job = plan()
        w.event("waiting_for_approval")
        if DBOS.recv("approval", timeout_seconds=C["approval_timeout"]) is None: raise w.Stop("no approval before the timeout")
        todo = [b["no"] for b in job["batches"]]
        while todo:
            for b in (b for b in job["batches"] if b["no"] in todo):
                w.hook(f"batch{b['no']}")
                wait_for_replicas()
                if C["archive"] == "B": archive_file(b)
                move_rows(b)
                w.event("batch_done", no=b["no"])
            todo = [] if C["done"] == "simple" else confirm(job)
        return {"status": "done", "rows": job["planned"]}
    except w.Stop as e:
        return {"status": "stopped", "reason": str(e)}


def main():
    DBOS.launch()  # also picks up this executor's unfinished workflows
    try:
        with SetWorkflowID(C["workflow_id"]): h = DBOS.start_workflow(purge)
        try: r = h.get_result()
        except Exception as e:
            if h.get_status().status != "ERROR": raise  # this process failed, not the job: let it be restarted
            r = {"status": "stopped", "reason": f"DBOS recorded the job as failed: {type(e).__name__}: {e}"[:300]}
        w.report(**r)  # the job says "done" only after DBOS has recorded the result
    finally: DBOS.destroy()


if __name__ == "__main__": main()
