## Brief for the implementing agent

I want you to **implement this project**. The **project summary below** is the source of truth for goals, features, and final architecture—**read it carefully** before writing code. I will follow up shortly with additional guidance on baseline structure and conventions; treat this document as the contract for behavior and scope.

---

# Experiment Tracking — project summary

This summary describes the **target end-state architecture** from the break → proposal chain in `notes.md`. Evolution in brief: in-memory dict → JSON + file WAL + compact → **SQLite + application layers**; the production target is **Tier 3 and the features built on top of it**.

---

## Purpose

The system is designed to record **training runs** in a structured way for machine learning and similar experiments, collect **metrics** safely and repeatably, keep result **comparison** scalable, and let teams **collaborate on shared projects**. The goal is to answer “who measured what, in which project, experiment, and run?” with a single coherent data model and access model.

---

## Data model (final)

- **Hierarchy:** Project → Experiment → **Many runs** (re-runs under the same experiment name are first-class).
- **Run identity:** Server-issued **`run_id` (UUID)**; metric ingest, finish, and read paths key off this id.
- **Experiment creation:** **Idempotent** behavior for the same project + name (repeated create calls yield a consistent outcome).

---

## Durability and performance (final)

- **Primary store:** **SQLite** tables, transactions, and the engine’s own WAL/checkpoint machinery—avoiding huge JSON trees and full-file compact costs.
- **Hot/cold:** Metrics for **RUNNING** runs live in a **RAM buffer** first; on **completion** they are **bulk-flushed** to SQLite and dropped from the buffer. Finished runs are read from disk; active runs are observed with low latency.

---

## Security and multi-tenancy

- **`user_id` is not trusted from the client**; it is derived only from **JWT (or session)** verification; all access is scoped accordingly.

---

## Concurrency

- A **single-writer queue** for rare mutations (create project/experiment, status changes, etc.); **per-run buffers** for high-rate metric traffic to reduce bottlenecks.

---

## Idempotency

- **Upsert** on `(run_id, metric name, step)`; SQLite **`UNIQUE(run_id, name, step)`** — last write wins.
- If the client has no stable `step`: optional **`idempotency_key`** per run for request deduplication; duplicate key returns the first response (or a policy such as 409 if the body differs).
- **Policy:** Natural key for training loops; `idempotency_key` for flaky networks.

---

## Realtime monitoring

- **SSE** per `run_id` for live streams; each metric point is pushed to subscribers on ingest.
- Per-run **monotonic `seq`** for disconnects; on reconnect, **`last_seen_seq`** drives **replay** of the gap, then live delivery.

---

## Summaries and comparison

- On run finish, a **`run_summaries`** row: aggregated metrics / summary payload (e.g. `config_hash` + `summary`).
- **`compare_runs`:** read from the **summary table** instead of full metric histories—compare without loading millions of points.

---

## Immutability

- **COMPLETED** runs **cannot be updated or deleted**—keeps summaries consistent. A new attempt = **a new run**.

---

## Collaboration and RBAC

- **`project_members`** links users to projects with `owner` or `member` roles; projects are listed via **membership** (`list_projects`).
- **Invites:** only an **owner** may add members.
- **RBAC in short:**
  - **Owner:** destructive/admin actions such as invite, delete project/experiment, settings.
  - **Member:** create runs, push metrics, view data.

*(Schema evolution note: the collaboration section targets ownership via `project_members`; early drafts that include `projects.user_id` may need a migration for alignment.)*

---

## What users can do (feature matrix)

| Area | Capabilities (final) |
|------|----------------------|
| Organization | Create projects; list projects by membership |
| Experiment | Define experiments under a project (idempotent); delete experiments (permission-gated) |
| Run | Start a run (get `run_id`); push metrics; finish a run; view a run (hot buffer or SQLite) |
| Metrics | Step-scoped values; upsert for conflicts; optional idempotency key |
| Live | Live metrics over SSE; replay after disconnect via `seq` |
| Analysis | Run summaries; multi-run comparison via summaries only |
| Security | Token-based identity; role-based authorization per project |
| Consistency | Completed runs cannot be mutated |

---

## One-line summary

**Experiment Tracking** is an experiment-tracking system that persists experiments and runs under shared projects in **SQLite**, serves low-latency monitoring for active runs with a **RAM buffer** and **SSE + seq**, and stays safe and comparison-friendly with **JWT**, **membership + RBAC**, **idempotency**, and **run summaries**.

---

## Implementation task

1. **Create the package layout** exactly as shown below (directory + files).
2. **Implement every function** sketched in those files. Use the **inline comments and TODO-style notes** in each stub as the spec: honor the **parameters**, **return types / shapes**, and **described behavior** (SQLite DDL, RBAC, hot/cold, SSE replay, idempotency, immutability of completed runs, etc.).
3. **Wire behavior consistently** across modules (e.g. `workflows` orchestrates `repositories`, `hot`, `sse`, and auth checks). Prefer clear, minimal implementations that match this document and `notes.md`; avoid extra HTTP/framework layers unless I add them in a follow-up.

```
tracker/
├── db.py
├── repositories.py
├── auth.py
├── hot.py
├── sse.py
└── workflows.py
```

---

## `db.py`

```python
def init_db():
    # SQLite file + DDL from notes (projects, experiments, runs, metrics, run_summaries, project_members).
    pass
```

---

## `repositories.py`

Persistence aligned with the Tier 3 schema and collaboration tables in `notes.md`.

```python
def create_project(project_id, name) -> None:
    # Insert project row (id + name; membership rows define access).
    pass


def add_project_owner(project_id, user_id) -> None:
    pass


def add_project_member(project_id, user_id, role) -> None:
    pass


def get_role(project_id, user_id) -> str | None:
    return "owner"  # or "member", or None if not a member


def list_projects(user_id) -> list[dict]:
    # JOIN projects + project_members WHERE pm.user_id = user_id
    return []


def invite_member(project_id, inviter_id, invitee_id) -> None:
    # Caller must enforce owner-only (see authorize in workflows).
    pass


def create_experiment(project_id, name, description) -> str:
    # Idempotent on (project_id, name); returns experiment id.
    return "exp_..."


def delete_experiment(experiment_id) -> None:
    pass


def delete_project(project_id) -> None:
    pass


def start_run(exp_id, config) -> str:
    # Issue run_id (UUID); status RUNNING.
    return "run_..."


def get_run(run_id) -> dict | None:
    return None


def get_status(run_id) -> str | None:
    return None  # RUNNING | COMPLETED | FAILED


def set_run_status(run_id, status) -> None:
    pass


def update_run(run_id, **fields) -> None:
    # Proposal: reject if status == COMPLETED (immutable completed runs).
    pass


def delete_run(run_id) -> None:
    # Proposal: reject if status == COMPLETED.
    pass


def upsert_metric(run_id, name, step, value, seq) -> None:
    # UNIQUE(run_id, name, step) — last write wins.
    pass


def max_metric_seq(run_id) -> int:
    return 0


def metrics_after_seq(run_id, last_seen_seq) -> list[dict]:
    # Replay gap for SSE reconnect.
    return []


def bulk_save_metrics(run_id, rows) -> None:
    # Flush hot buffer into SQLite on finish_run.
    pass


def save_run_summary(run_id, config_hash, summary) -> None:
    # INSERT run_summaries on finish.
    pass


def load_summaries(run_ids) -> list[dict]:
    # compare_runs reads summaries only.
    return []


def idempotency_seen(run_id, idempotency_key) -> bool:
    return False


def idempotency_get_response(run_id, idempotency_key) -> dict | None:
    return None


def idempotency_remember(run_id, idempotency_key, response_snapshot) -> None:
    pass
```

---

## `auth.py`

```python
def verify_jwt(token) -> str:
    # Multi-tenancy proposal: derive user_id from token only; never trust client-supplied user id.
    return "usr_..."
```

---

## `hot.py`

Hot/cold split from `notes.md`: RUNNING metrics in RAM; on complete, flush and drop.

```python
def hot_append(run_id, point) -> None:
    # point: {seq, metric, step, val, ...}
    pass


def hot_snapshot(run_id) -> list[dict]:
    return []


def hot_drop(run_id) -> None:
    pass


def is_hot(run_id) -> bool:
    return False
```

---

## `sse.py`

Realtime proposal: SSE per run; monotonic `seq`; reconnect with `last_seen_seq`.

```python
def subscribe(user_id, run_id):
    # SSE stream; wire on_new_metric(run_id, lambda point: stream.send(point))
    raise NotImplementedError


def on_new_metric(run_id, callback) -> None:
    pass


def publish(run_id, point) -> None:
    pass


def subscriber_queues(run_id) -> list:
    return []
```

---

## `workflows.py`

Orchestrates auth, RBAC, single-writer / per-run-buffer pattern, ingest, finish, view, compare.

```python
def authorize(user_id, project_id, action) -> str:
    # RBAC: owner for delete_experiment, delete_project, invite_member; member can create run, push, view.
    return "OK"  # or error string


def assert_can_view_project(user_id, project_id) -> None:
    pass


def assert_member(user_id, project_id) -> None:
    pass


def assert_owner(user_id, project_id) -> None:
    pass


# Concurrency proposal: rare ops on a single writer queue; high-rate metrics use per-run buffers.
mutation_queue = None  # Queue


def writer_loop():
    while True:
        # action = mutation_queue.get(); apply_to_store(action)
        raise NotImplementedError


def start_run(user_id, project_id, exp_name, config) -> str:
    # Validates membership; creates run via repositories; registers hot buffer / writer as needed.
    return "run_..."


def push_metric(user_id, run_id, metric_name, step, value, idempotency_key=None) -> dict:
    # Upsert (run_id, metric, step); optional idempotency_key dedup; next_seq(run_id); store point; notify subscribers.
    return {"ok": True, "seq": 0}


def reconnect(user_id, run_id, last_seen_seq):
    # missed = metrics_after_seq; send_batch; then switch_to_live
    raise NotImplementedError


def finish_run(user_id, run_id) -> None:
    # flush_to_sqlite(hot); compute_summary + save_run_summary; COMPLETED; hot_drop.
    pass


def get_run_view(user_id, run_id) -> dict:
    # If run_id in hot: hot snapshot; else query SQLite.
    return {}


def compare_runs(user_id, run_ids) -> list[dict]:
    # Access check per run’s project; then load_summaries(run_ids) only.
    return []


def compute_summary(run_id) -> tuple[str, str]:
    # Returns (config_hash, summary) for run_summaries row.
    return ("", "")
```

---

## Flow (short)

- Callers invoke **workflows** (not a separate HTTP entrypoint in this mock).
- **workflows** → **repositories** / **hot** / **sse** / **auth** / **authorize**.
- **init_db** once at process start.
- Completed runs: read from SQLite via **repositories**; **hot** empty for that `run_id`.
