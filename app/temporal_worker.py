"""The same purge as a Temporal workflow. Temporal keeps the job's memory in the state cluster; the archive and delete code is the baseline's.
Same JSON argument as worker.py, plus temporal (address) and workflow_id.  Extra argument "approve" sends the approval, "setup" prepares the server."""
import asyncio, concurrent.futures, contextvars, datetime, functools, sys, threading, time
from temporalio import activity, workflow
from temporalio.client import Client
from temporalio.common import RetryPolicy, WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import ActivityError, ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker
with workflow.unsafe.imports_passed_through():
    import psycopg
    import worker as w

C = w.C
NAMESPACE = "wf-lab"
sec = lambda n: datetime.timedelta(seconds=n)


class NoMemory:
    """Temporal remembers finished activities, so the shared code has nothing to record."""
    def batch_done_in_tx(self, c, no): pass
    def batch_done_after(self, no): pass
    def reopen(self, c, nos): pass
w.MEM = NoMemory()


def beating(f):
    """Heartbeats while the activity runs, so the server notices a dead worker within 10 s. A Stop is final; other errors are retried."""
    @functools.wraps(f)
    def run(*a):
        over = threading.Event()
        def beat():
            while not over.wait(2): activity.heartbeat()
        threading.Thread(target=contextvars.copy_context().run, args=(beat,), daemon=True).start()
        try: return f(*a)
        except w.Stop as e: raise ApplicationError(str(e), type="Stop", non_retryable=True)
        finally: over.set()
    return run

def connect(): return psycopg.connect(C["dsn"], autocommit=True)


@activity.defn
@beating
def plan() -> dict:
    with connect() as c: max_id, n, batches = w.plan_batches(c)
    return {"max_id": max_id, "planned": n, "batches": [dict(zip(("no", "lo", "hi", "planned"), b)) for b in batches]}

@activity.defn
@beating
def wait_for_replicas(no: int) -> None:
    w.hook(f"batch{no}")  # test-only pause point; workflow code itself may not touch files
    with connect() as c: w.wait_for_replicas(c)

@activity.defn
@beating
def archive_file(b: dict) -> None:
    with connect() as c: w.archive_b(c, b)

# Temporal may run this more than once, so it must be safe to repeat. The shared code looks at the archive before it deletes.
@activity.defn
@beating
def move_rows(b: dict) -> None:
    with connect() as c: (w.batch_a if C["archive"] == "A" else w.delete_b)(c, b)

@activity.defn
@beating
def confirm(job: dict) -> list[int]:
    with connect() as c: return w.confirm(c, job)


def note(kind, **kw):
    """Test log only: written once, not again when Temporal replays the workflow."""
    if not workflow.unsafe.is_replaying():
        with workflow.unsafe.sandbox_unrestricted(): w.event(kind, **kw)


@workflow.defn
class Purge:
    def __init__(self): self.approved = False

    @workflow.signal
    def approve(self): self.approved = True

    @workflow.run
    async def run(self, archive: str, done: str, approval_timeout: float) -> dict:
        do = functools.partial(workflow.execute_activity, start_to_close_timeout=sec(150), heartbeat_timeout=sec(10),
                               retry_policy=RetryPolicy(initial_interval=sec(0.2), backoff_coefficient=1.5, maximum_interval=sec(2)))
        try:
            job = await do(plan)
            note("waiting_for_approval")
            try: await workflow.wait_condition(lambda: self.approved, timeout=approval_timeout)
            except asyncio.TimeoutError: return {"status": "stopped", "reason": "no approval before the timeout"}
            todo = [b["no"] for b in job["batches"]]
            while todo:
                for b in [b for b in job["batches"] if b["no"] in todo]:
                    await do(wait_for_replicas, b["no"])
                    if archive == "B": await do(archive_file, b)
                    await do(move_rows, b)
                    note("batch_done", no=b["no"])
                todo = [] if done == "simple" else await do(confirm, job)
            return {"status": "done", "rows": job["planned"]}
        except ActivityError as e:
            if isinstance(e.cause, ApplicationError) and e.cause.type == "Stop": return {"status": "stopped", "reason": e.cause.message}
            raise


async def patiently(f, secs=90):
    """The server can be away while its database fails over. Keep trying, like a worker that Kubernetes restarts."""
    end = time.time() + secs
    while True:
        try: return await f()
        except (RPCError, RuntimeError) as e:
            if isinstance(e, RPCError) and e.status in (RPCStatusCode.NOT_FOUND, RPCStatusCode.INVALID_ARGUMENT, RPCStatusCode.ALREADY_EXISTS): raise
            if time.time() > end: raise
            w.event("temporal_unavailable", error=str(e)[:120]); await asyncio.sleep(0.5)


async def setup():
    from temporalio.api.workflowservice.v1 import DescribeNamespaceRequest, RegisterNamespaceRequest
    from google.protobuf.duration_pb2 import Duration
    async def go():
        c = await Client.connect(C["temporal"], namespace=NAMESPACE)
        try: await c.workflow_service.register_namespace(RegisterNamespaceRequest(namespace=NAMESPACE, workflow_execution_retention_period=Duration(seconds=3 * 86400)))
        except RPCError as e:
            if e.status != RPCStatusCode.ALREADY_EXISTS: raise
        await c.workflow_service.describe_namespace(DescribeNamespaceRequest(namespace=NAMESPACE))
    await patiently(go)


async def main():
    client = await patiently(lambda: Client.connect(C["temporal"], namespace=NAMESPACE))
    wid = C["workflow_id"]
    if sys.argv[2:] == ["approve"]:
        await patiently(lambda: client.get_workflow_handle(wid).signal(Purge.approve)); return
    queue = wid.split("-")[0]
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        async with Worker(client, task_queue=queue, workflows=[Purge], activities=[plan, wait_for_replicas, archive_file, move_rows, confirm], activity_executor=pool):
            async def start():
                # Same ID: attach to a running purge, and never start a finished one again.
                try: return await client.start_workflow(Purge.run, args=[C["archive"], C["done"], C["approval_timeout"]], id=wid, task_queue=queue,
                                                        id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE, id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING)
                except WorkflowAlreadyStartedError: return client.get_workflow_handle_for(Purge.run, wid)
            h = await patiently(start)
            from temporalio.client import WorkflowFailureError
            try: r = await patiently(h.result)
            except WorkflowFailureError as e: r = {"status": "stopped", "reason": f"Temporal recorded the job as failed: {e.cause}"[:300]}
            w.report(**r)  # the job says "done" only after Temporal has recorded the result


if __name__ == "__main__": asyncio.run(setup() if sys.argv[2:] == ["setup"] else main())
