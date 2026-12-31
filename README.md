# Can you trust a job that says "done"? The lab

A job purges one customer's rows from a live Postgres table: archive, verify, delete, in batches, after an approval. It runs as a plain Python script, with [DBOS](https://docs.dbos.dev) and with [Temporal](https://docs.temporal.io), while Postgres fails over. Each run then compares what the job said with what is in the database.

This repo has the code, the Kubernetes files and the raw result of every published run, behind the Medium post [Postgres Failed Over. The Deleted Rows Came Back. The Job Still Said "Done"](https://medium.com/@sjksingh/postgres-failed-over-the-deleted-rows-came-back-the-job-still-said-done-cf202fee09e7).

![The job's memory and the database after a failover](graphics/fig-timelines.png)

All data is made up. **Use a throwaway cluster only:** the lab cuts replication, kills database processes and deletes pods.

## Check the numbers, no cluster needed
```
python3 scripts/count.py
```

## Run it
Needs docker, kind and kubectl.
```
./scripts/up.sh
kubectl --context kind-wf-lab -n wf-lab exec deploy/runner -c runner -- python /app/lab.py run placement 1 my-first-run
```
Other plans: `crash` (kills Postgres with replication running normally). The same with the check before "done": `python /app/crash_checked.py run crash-checked 8 my-check`. Results go to `/results/<name>` in the runner pod.

The article's SQL check, and the write speed test:
```
kubectl --context kind-wf-lab -n wf-lab exec deploy/runner -c runner -- python /app/extra.py sql my-sql
kubectl --context kind-wf-lab -n wf-lab exec deploy/runner -c runner -- python /app/extra.py latency my-latency 60
```
Remove everything: `kind delete cluster --name wf-lab`

## What is where
| Folder | What |
|---|---|
| `app/` | `lab.py` runs the tests and checks the result. `worker.py`, `dbos_worker.py` and `temporal_worker.py` are the three versions of the job |
| `manifests/` | Two 3-instance CloudNativePG clusters (data, and workflow state), Temporal, and the pod that runs the tests |
| `local/` | Smaller sizes and a fake S3 for one kind node |
| `results/` | One line of JSON per run |

## How to read a result
| Field | Meaning |
|---|---|
| `fault` | R1 data rolled back mid-run, R2 data rolled back around "done", R3 and R4 the same for the tool's own database, C1 crash mid-run, C2 crash right after "done" |
| `done` | `simple`: all batches returned. `recount`: also counted the rows. `checked`: also waited until a standby had it |
| `counts` | The failover really happened as planned, so the run counts |
| `result`, `rows_left` | Was "done" true, and how many rows were still there |

## Limits
- R1 to R4 cut replication on purpose, so commits are lost every time in asynchronous mode. They say nothing about how often that happens.
- C1 and C2 kill every Postgres process on the primary. They don't cut the power.
- The published runs used three nodes in one zone and real S3. The local setup is for trying it out. I used the same files on kind with a prebuilt Python image; `scripts/up.sh` as a whole has only been checked in parts. If it fails for you, please open an issue.
- `manifests/` expects nodes labelled `role=postgres` and the EBS storage driver. Change both for your cluster.

PostgreSQL 18.7, CloudNativePG 1.30.2, DBOS 3.9.0, Temporal server 1.33.0, all open source. Views are my own.
