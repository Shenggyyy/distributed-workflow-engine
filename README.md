[English](README.md) | [简体中文](README.zh-CN.md)

# Distributed Workflow Engine

Execute static DAG workflows across independent Workers, with PostgreSQL-backed
task ownership and recovery when processes crash or requests are repeated.
This backend/distributed systems project makes the difficult parts explicit:
**who owns an Attempt, when that ownership expires, and which results may commit.**

## First-version status

The **M0–M5 core MVP is complete**: DAG validation, versioned workflows, idempotent
Run submission, parallel execution, multi-Worker/Scheduler coordination, heartbeat,
Lease fencing, durable retries with exponential backoff, fixed timeouts, crash
recovery, failed-dependency propagation and Run aggregation.

The **bilingual six-step demonstration layer is complete**. Its current scenarios
use a diamond DAG, `A → B/C → D`, to make dependency, parallelism and recovery
visible. **All three diamond scenarios passed real execution and bilingual browser
acceptance**: sampled B/C overlap, distinct ownership and sibling-preserving
recovery are recorded in the [diamond review](docs/diamond-review.md).
The **custom DAG editor** adds backend validation, structural preview and explicit
idempotent creation; its Runs use the same core engine and two scoped Workers.
A non-diamond six-node Run passed browser input-to-completion acceptance; see the
[custom review](docs/custom-dag-review.md) for its measured evidence.
Core completion has its own [review](docs/mvp-review.md).
This is a trusted-deployment first version;
no production SLA, multi-machine validation or throughput claim is implied.

## CSV orders

Submit synthetic CSV as immutable Run input. Four handlers clean records, aggregate
regional sales in integer cents, count quality issues and join the two branches
into a durable report. The sample produces four valid orders totaling USD 40.00.
Each output links to its Task, producing Attempt and content hash. The browser
view displays the input, task states and report in English or Chinese.
[Run the orders example and fault test](docs/task-data.md).

## Architecture

```mermaid
flowchart TD
    Client -->|publish / submit / query| API[API Server]
    UI[Local demo page] -->|validate / create custom Run / observe| API
    Workers[Independent Workers] -->|pull / heartbeat / renew / complete| API
    API --> Engine[Domain + transaction modules]
    Engine --> PG[(PostgreSQL: durable task state)]
    Scheduler -->|discover / reconcile / recover| PG
    Workers -->|bounded child processes| Handlers[Trusted Handlers]
```

| Component | Responsibility |
| --- | --- |
| API + domain/repositories | Validate DAGs and protocol requests; apply guarded transitions in short transactions; report success after commit. |
| Scheduler | Discover Runs, resolve dependencies, promote retries, recover expired Attempts and aggregate outcomes. |
| Worker | Pull with free capacity, maintain heartbeat/Lease and supervise concurrent Handler processes. |
| PostgreSQL | Store immutable workflow versions, Runs, Tasks, Attempts, ownership, receipts and retry schedules. |
| Optional demo | Validate/create constrained custom Runs; display coherent snapshots and genuine Handler observations. Workers still start through the local CLI. |

One Python package, three process roles: **FastAPI, SQLAlchemy Core/psycopg,
PostgreSQL and Alembic**. Vanilla HTML/CSS/JavaScript serves the demo without a
frontend build or extra service. [Architecture and trade-offs](docs/architecture.md).

## Distributed contracts

- **Worker pull and a durable queue:** READY is PostgreSQL Task state. Workers ask
  for work; the Scheduler never pushes to a separate broker.
- **Ownership and consistency:** ordered row locks and post-lock database time
  authorize one current persisted Attempt. Handler execution stays outside the transaction.
- **Lease and timeout:** renewal extends the Lease, never the fixed execution
  deadline. Heartbeat loss alone does not revoke a still-valid Lease.
- **Recovery:** a Scheduler reconstructs work from durable state after restart.
  Lost/timed-out Attempts can enter persisted backoff and produce a new Attempt;
  a crashed Handler is rerun, not resumed.
- **Retries and duplicates:** execution is at least once, bounded by the Attempt
  budget and system availability. Stable submission/claim/completion identities
  resolve repeated requests. Ownership fencing rejects stale results; external
  effects require [business idempotency](docs/business-idempotency.md).

## Quick start

Requires **Python 3.13, uv and Docker Desktop running Linux containers** (or a
local Linux Docker Engine with Compose). Node.js 22+ is only needed for UI tests.
From your clone's root:

```console
uv sync --locked
uv run python scripts/demo.py up
```

Open **[http://127.0.0.1:18080/demo/](http://127.0.0.1:18080/demo/)**. Keep
**Follow newest Run / 跟随最新 Run** enabled, then run:

```console
uv run python -m scripts.demo_acceptance
```

Switch **中文 / English** in the page navigation. Browser language is the initial
default; your manual preference is remembered without restarting or changing the Run.

The first command builds the image and starts a dedicated demo database/API/Scheduler;
the second creates three real Runs and injects one scoped Worker failure.
Initial downloads/builds take additional time. The development database is separate.
[Full startup, individual commands and three-minute guide](docs/demo.md).

Stop services while retaining demo history:

```console
uv run python scripts/demo.py down
```

## Three demonstrations: what to observe

Read **01 submission → 02 dependencies → 03 claimable Tasks → 04 Worker pull →
05 results/retry → 06 outcome/evidence**. Step 05 links back to the next scheduling pass.

| Scenario | Real work and evidence |
| --- | --- |
| Parallel | One Worker with two slots executes A (6s), then B (8s) and C (14s), then D (3s). B/C sampled intervals must overlap; D waits for both successes. |
| Distribution | Two independent one-slot Workers pull from the same diamond Run. Compare actual B/C owners; ownership is not preassigned. Both sessions pass a scoped startup readiness check. |
| Recovery | C runs for 20s. The local command resolves and stops C's actual Worker while B/C overlap. The surviving Worker finishes B, then pulls C Attempt #2 after Lease expiry and retry backoff. D still waits for both branches. No replacement Worker is started. |

Claim time, Handler samples and completion admission are distinct. RUNNING and
`created_at` do not prove execution; Lease expiry is not a Handler finish time.
Missing FINISH stays unknown. Timed demo Handlers do not pretend to process sales
reports or transfer outputs along DAG edges. [Evidence contracts](docs/demo-design.md).

Real English browser captures: one Worker's B/C execution overlaps, then a recovery
Run retains B's success and completes C #2 on the surviving Worker. Run IDs, measured
intervals and [all paired captures](docs/diamond-review.md#browser-captures) are dated
evidence, not performance guarantees. New Runs receive new identities.

![One Worker executes overlapping B and C Handler lifetimes in the diamond](docs/images/diamond-parallel-en.jpg)

![Recovery completes C Attempt 2 on the surviving Worker with no FINISH for old C](docs/images/diamond-recovery-en.jpg)

Earlier [fan-in/root-recovery screenshots](docs/release-review.md#browser-captures)
remain historical evidence. Existing Runs retain their saved DAGs.

## Try your own DAG

Open **Custom DAG — validate, preview and create** on the same page. Paste the
[copyable branching or serial JSON](docs/demo.md#custom-dag-editor), or load a
copy of an existing template. **Validate and preview** has no execution state or
side effects; **Confirm and create Run** publishes separately. The actual Run
initially has READY roots, waiting dependencies and no Workers or Attempts.

Start its two independent one-slot Workers explicitly, using the returned UUID:

```console
uv run python scripts/demo.py workers --run-id "CUSTOM_RUN_ID"
```

The engine decides task ownership. Watch dependencies unlock, compare actual
Worker IDs and inspect sampled overlap in the same six-step view. For a recorded
walkthrough, use the [custom evidence command](docs/demo.md#workers-for-an-existing-custom-run)
**instead of** starting Workers above.

The editor accepts 1–12 tasks, at most 16 KiB of JSON, ASCII names and eight trusted
2–20 second timed Handlers. These names do not implement business processing or
output transfer. Invalid DAGs show field-specific errors. Unknown creation results
lock the draft for **manual same-key/body resolution**; no publication is retried
automatically. Existing templates, Runs and core execution contracts are preserved.
[Custom API and limits](docs/demo-api.md#custom-definition-preview).

Real browser result for the six-node `CustomBranches` example: two actual Workers,
completed dependency joins and peak sampled overlap of two. The dated
[custom acceptance record](docs/custom-dag-review.md) retains the Run identity,
waiting evidence and paired previews/results.

![CustomBranches completes on two Workers with real sampled execution intervals](docs/images/custom-dag-result-en.jpg)

## Test and verify

```console
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked mypy
uv run --locked pytest
node --test tests/demo-evidence.test.mjs tests/demo-i18n.test.mjs tests/demo-page.test.mjs tests/demo-dag.test.mjs tests/demo-composer.test.mjs
uv run --locked python scripts/check_docs.py
uv build
```

Default pytest skips PostgreSQL integration tests unless a dedicated test database
is configured. CI runs Linux/Windows checks, PostgreSQL integration, real HTTP and
container/crash scenarios. Actual demo/browser acceptance is a separate check.
[Test database setup, CI and verification](docs/testing.md) ·
[GitHub Actions](https://github.com/Shenggyyy/distributed-workflow-engine/actions/workflows/ci.yml).

## Limits and further reading

Single PostgreSQL authority; control writes serialize within a Run. Polling adds
latency and does not guarantee FIFO/fairness. No authentication, tenant isolation,
untrusted-code sandbox, external artifact storage or autoscaling. History is
retained without a production archival policy. The demo validates **one machine
with multiple Linux containers**, not multi-machine clocks, HA or exactly-once effects.

- [Documentation guide](docs/README.md): navigation by reader need; deeper references are in English.
- [Local development](docs/local-development.md) and [configuration/logging](docs/configuration.md).
- [HTTP API](docs/api.md), [Run API](docs/run-api.md), [runnable examples](examples); live OpenAPI: [demo /docs](http://127.0.0.1:18080/docs).
- [Failure scenarios](docs/failure-scenarios.md), [Lease/timeout recovery](docs/timeouts.md), [known architecture limits](docs/architecture.md#explicit-mvp-limits).
