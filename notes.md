# Experiment Tracking

**Tiers:** (1) in-memory dict → (2) `datas.json` → then `tracker.wal` + compact → (3) SQLite. Rest is **break → proposal**.

## Tier 1 — In-memory store

**Proposal:** One dict: projects, experiments, metrics; all reads/writes in RAM.

```
memory = {}

create_project(user_id, project_name):
    memory[user_id][project_name] = {}

create_exp(user_id, project_name, exp_name, config):
    memory[user_id][project_name][exp_name] = {
        "status": "PENDING", "config": config, "metrics": {}
    }

start_run(user_id, project_name, exp_name):
    memory[user_id][project_name][exp_name]["status"] = "RUNNING"

push_metric(user_id, project_name, exp_name, metric_name, step, value):
    memory[user_id][project_name][exp_name]["metrics"][metric_name].append({"step": step, "val": value})

finish_run(user_id, project_name, exp_name):
    memory[user_id][project_name][exp_name]["status"] = "COMPLETED"

view_exp(user_id, project_name, exp_name):
    return memory[user_id][project_name][exp_name]

compare_exps(user_id, project_name, exp_names):
    return {name: view_exp(user_id, project_name, name) for name in exp_names}
```

**Break:** Crash → total data loss.

## Tier 2 — File-backed durability

**Break:** Tier 1 has no durability.

**Proposal:** **`datas.json`** = full tree as JSON. **`datas.tmp`** + fsync + **`rename`** → `datas.json`. **`load()`** on startup.

```
persist(tree):
    write("datas.tmp", json.dumps(tree))
    fsync("datas.tmp")
    rename("datas.tmp", "datas.json")

load():
    return parse_json_file("datas.json") or {}
```

**Break:** Rare `persist` → lose work between saves. Every-mutation `persist` → rewrite whole file; cost grows with tree size.

**Proposal:** **`tracker.wal`**: append one JSON line per mutation. **`datas.json`** = checkpoint. **Recovery** = `load()` + replay WAL.

```
append_to_wal(op):
    open("tracker.wal", "a").write(json.dumps(op) + "\n")

recover():
    tree = load()
    for line in open("tracker.wal"):
        apply_op(tree, json.loads(line))
    return tree
```

**Break:** WAL unbounded → slow restart.

**Proposal:** **Compact** when `wal_lines >= N`, `wal_bytes >= M`, or `time >= T_max` (+ **jitter** on time).

```
compact():
    tree = load()
    for line in open("tracker.wal"):
        apply_op(tree, json.loads(line))
    write("datas.tmp", json.dumps(tree))
    fsync("datas.tmp")
    rename("datas.tmp", "datas.json")
    truncate("tracker.wal")
```

**Break:** Crash mid-write or WAL truncated before rename → corruption / lost tail.

**Proposal:** **Truncate WAL only after** successful `rename` to `datas.json`.

## Data model

**Break:** One experiment name → one run; re-run needs ugly suffix names.

**Proposal:** **Project → Experiment → Run** (many runs per experiment). `create_exp` idempotent.

```
memory[user_id][project_name][exp_name] = {
    "description": "...",
    "runs": {
        run_id_1: {"config": {...}, "status": "COMPLETED", "metrics": {...}},
        run_id_2: {"config": {...}, "status": "RUNNING",   "metrics": {...}},
    }
}
```

**Break:** Need stable ID per run; names collide.

**Proposal:** Server issues **`run_id` (UUID)**. API uses `run_id` for push/finish/view.

```
start_run(user_id, project_name, exp_name, config):
    run_id = uuid4()
    memory[user_id][project_name][exp_name]["runs"][run_id] = {
        "config": config, "status": "RUNNING", "metrics": {}
    }
    return run_id

push_metric(user_id, run_id, metric_name, step, value):
    ...

finish_run(user_id, run_id):
    ...
```

## Multi-tenancy

**Break:** `user_id` from client → user A can act as user B.

**Proposal:** **JWT/session**; derive `user_id` from token only; scope all access.

```
def authenticate(request):
    token = request.headers["Authorization"]
    user_id = verify_jwt(token)
    return user_id

user_id = authenticate(request)
# scope: memory[user_id] / membership queries
```

## Concurrency

**Break:** Concurrent dict writes → corruption.

**Proposal:** **Single writer** queue for mutations; reads see a snapshot.

```
mutation_queue = Queue()

def writer_loop():
    while True:
        action = mutation_queue.get()
        apply_to_memory(action)
        append_to_wal(action)
```

**Break:** One writer → bottleneck at high metric rate.

**Proposal:** **Per-run buffers** for metrics; rare ops (create project/exp, status) stay on the queue.

```
run_buffers = {}  # run_id -> buffer

push_metric(user_id, run_id, metric_name, step, value):
    run_buffers[run_id].append(metric_name, step, value)

start_run(...):
    mutation_queue.put(...)
```

## Idempotency

**Break:** Retries / duplicate HTTP → double points or conflicting values for same logical step.

**Proposal:** **Upsert** on `(run_id, metric_name, step)` — last write wins. **`UNIQUE(run_id, name, step)`** in SQLite.

```
push_metric(user_id, run_id, metric_name, step, value):
    key = (run_id, metric_name, step)
    upsert_metric(key, value)
    append_to_wal({"op": "push", "run": run_id, "m": metric_name, "step": step, "val": value})
    return "OK"
```

**Break:** No stable `step` from client → natural key useless.

**Proposal:** Optional **`idempotency_key`** (UUID) per request, per `run_id`; dedup store; duplicate key → return first result (or 409 if body differs).

```
push_metric(..., idempotency_key=None):
    if idempotency_key and seen(run_id, idempotency_key):
        return get_original_response(run_id, idempotency_key)
    apply_upsert_or_append(...)
    if idempotency_key:
        remember(run_id, idempotency_key, response_snapshot)
```

**Policy:** Training loops → natural key. Flaky network → `idempotency_key`.

## Realtime

**Break:** Polling → wasted traffic at scale.

**Proposal:** **SSE** per `run_id`; push points on ingest.

```
subscribe(user_id, run_id):
    stream = SSE()
    on_new_metric(run_id, lambda point: stream.send(point))
    return stream
```

**Break:** Disconnect → missed events.

**Proposal:** **Monotonic `seq`** per run; reconnect with **`last_seen_seq`** → replay gap, then live.

```
push_metric(user_id, run_id, metric_name, step, value):
    seq = next_seq(run_id)
    point = {"seq": seq, "metric": metric_name, "step": step, "val": value}
    store(point)
    notify_subscribers(run_id, point)

reconnect(user_id, run_id, last_seen_seq):
    missed = get_points_after(run_id, last_seen_seq)
    send_batch(missed)
    switch_to_live(run_id)
```

## Tier 3 — SQLite

**Break:** Huge `datas.json` + full-file compact + whole-tree parse → slow, RAM spikes, bad multi-process story.

**Proposal:** **SQLite** tables + transactions; engine owns WAL/checkpoints. After tier 2 (`datas.json` + `tracker.wal`).

```
CREATE TABLE projects (
    id          TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL,
    name        TEXT NOT NULL,
    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, name)
);

CREATE TABLE experiments (
    id          TEXT PRIMARY KEY,
    project_id  TEXT NOT NULL REFERENCES projects(id),
    name        TEXT NOT NULL,
    description TEXT,
    created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(project_id, name)
);

CREATE TABLE runs (
    id          TEXT PRIMARY KEY,
    exp_id      TEXT NOT NULL REFERENCES experiments(id),
    config      TEXT,
    status      TEXT CHECK(status IN ('RUNNING','COMPLETED','FAILED')),
    started_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    finished_at TIMESTAMP
);

CREATE TABLE metrics (
    id        INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id    TEXT NOT NULL REFERENCES runs(id),
    name      TEXT NOT NULL,
    step      INTEGER NOT NULL,
    value     REAL NOT NULL,
    seq       INTEGER NOT NULL,
    pushed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(run_id, name, step)
);

CREATE INDEX idx_metrics_run_seq ON metrics(run_id, seq);
```

**Break:** Every read hits disk → hot runs feel slow.

**Proposal:** **Hot/cold:** `RUNNING` in RAM buffer; on complete, flush to SQLite and drop from hot.

```
hot = {}

push_metric(user_id, run_id, ...):
    hot[run_id].append(...)

finish_run(user_id, run_id):
    flush_to_sqlite(hot[run_id])
    del hot[run_id]

view_run(user_id, run_id):
    if run_id in hot:
        return hot[run_id]
    return query_sqlite(run_id)
```

## Comparison optimization

**Break:** Compare = load full histories → millions of points.

**Proposal:** **`run_summaries`** row per run at finish; compare reads summaries only.

```
CREATE TABLE run_summaries (
    run_id      TEXT PRIMARY KEY REFERENCES runs(id),
    config_hash TEXT,
    summary     TEXT
);

on_finish(run_id):
    summary = compute_summary(run_id)
    INSERT INTO run_summaries ...

compare_runs(user_id, run_ids):
    return SELECT * FROM run_summaries WHERE run_id IN (...)
```

**Break:** Edit/delete completed run → stale summary.

**Proposal:** **COMPLETED runs immutable** (no update/delete); new attempt = new run.

```
update_run(run_id, ...):
    if get_status(run_id) == "COMPLETED":
        return "Error: Completed runs are immutable"

delete_run(run_id):
    if get_status(run_id) == "COMPLETED":
        return "Error: Completed runs are immutable"
```

## Collaboration

**Break:** Solo projects only → teams duplicate work, can't share runs.

**Proposal:** **`project_members`**; owner invites; list projects by membership. (Schema: `projects` without sole `user_id` — ownership via `project_members` role `owner`.)

```
CREATE TABLE project_members (
    project_id TEXT NOT NULL REFERENCES projects(id),
    user_id    TEXT NOT NULL,
    role       TEXT CHECK(role IN ('owner','member')) DEFAULT 'member',
    joined_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (project_id, user_id)
);

invite_member(project_id, inviter_id, invitee_id):
    if get_role(project_id, inviter_id) != "owner":
        return "Error: Only owner can invite"
    INSERT INTO project_members ...

list_projects(user_id):
    return SELECT p.* FROM projects p
           JOIN project_members pm ON p.id = pm.project_id
           WHERE pm.user_id = user_id
```

**Break:** All members equal → anyone can destroy others' work.

**Proposal:** **RBAC:** owner = invite, delete project/exp, settings; member = create run, push, view.

```
def authorize(user_id, project_id, action):
    role = get_role(project_id, user_id)
    if role is None:
        return "Error: Not a member"
    if action in ("delete_experiment", "delete_project", "invite_member"):
        if role != "owner":
            return "Error: Owner only"
    return "OK"
```
