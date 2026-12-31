"""Recounts the numbers in the post from the raw results. No cluster needed: python3 scripts/count.py"""
import collections, glob, json, os
os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../results"))
runs = [dict(json.loads(l), set=f.split("/")[0]) for f in sorted(glob.glob("*/results.jsonl")) for l in open(f)]
print("runs", len(runs), "| valid", sum(bool(r.get("counts")) and not r.get("error") for r in runs), "| nothing wrongly deleted", sum(bool(r["check1"] and r["check2"] and r["check3"]) for r in runs))
c = collections.OrderedDict()
WHAT = {"R1": "data, mid-run", "R2": "data, around done", "R3": "tool's database, mid-run", "R4": "tool's database, around done", "C1": "crash, mid-run", "C2": "crash, right after done"}
for r in sorted(runs, key=lambda r: (r["sync"], r["fault"], r.get("writers") or 0, r.get("tool") or "", r.get("state_on") or "", r["done"], bool(r.get("kill")))):
    k = ("sync " if r["sync"] else "async", WHAT[r["fault"]] + (", busy database" if r.get("writers") else ""), r.get("tool") or "script", "state next to data" if r.get("state_on") else "", r["done"], "worker restarted" if r.get("kill") else "")
    c.setdefault(k, collections.Counter())[f"{r['result']}, {r['rows_left']} rows left"] += 1
for k, v in c.items(): print(" | ".join(x for x in k if x), "->", dict(v))
for name, col in (("same job again", "rows_left_after_retry"), ("new job", "rows_left_after_new_job")):
    g = collections.defaultdict(list)
    for r in runs:
        if r.get(col) is not None: g[(r["fault"], r.get("tool") or "script", r.get("state_on") or "own")].append(r[col] == 0)
    for k, v in sorted(g.items()): print(name, *k, "repaired", sum(v), "of", len(v))
