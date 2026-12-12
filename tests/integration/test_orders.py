"""Order processing over loopback HTTP, real child processes and PostgreSQL."""

import json
import multiprocessing
import socket
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from multiprocessing.connection import Connection
from pathlib import Path
from threading import Event, Thread, Timer
from urllib.error import HTTPError
from urllib.request import ProxyHandler, build_opener
from uuid import UUID, uuid4

import pytest
import uvicorn
from examples.orders import HERE, request
from sqlalchemy import Engine, select

from tests.integration.test_lease_http import http_engine as http_engine
from workflow_engine.api.app import create_app
from workflow_engine.config import Settings
from workflow_engine.domain.worker import WorkerSession
from workflow_engine.scheduler.service import SchedulerService
from workflow_engine.schema import task_attempts
from workflow_engine.worker.handlers import builtin_registry
from workflow_engine.worker.loop import WorkerLoop
from workflow_engine.worker.transport import HTTPSender, WorkerTransport

pytestmark = pytest.mark.integration


@pytest.fixture
def base(http_engine: Engine) -> Iterator[str]:
    app = create_app(
        Settings(environment="test", attempt_lease_seconds=4), engine=http_engine
    )
    server = uvicorn.Server(uvicorn.Config(app, log_config=None, access_log=False))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 10
            while (
                not server.started and thread.is_alive() and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            assert server.started
            yield f"http://127.0.0.1:{listener.getsockname()[1]}"
        finally:
            server.should_exit = True
            thread.join(timeout=5)
            assert not thread.is_alive()


def submit(base: str, source: str) -> UUID:
    definition = json.loads((HERE / "orders.json").read_text(encoding="utf8"))
    version = request(base, "/workflows", definition)["id"]
    body = {"workflow_version_id": version, "input": {"csv": source}}
    return UUID(request(base, "/runs", body, uuid4().hex)["run_id"])


def worker(base: str, run_id: UUID, slots: int = 2) -> WorkerLoop:
    transport = WorkerTransport(
        WorkerSession(id=uuid4(), worker_name="orders", max_concurrency=slots),
        HTTPSender(base),
    )
    return WorkerLoop(
        transport, builtin_registry(), run_id, poll_seconds=0.02, tick_seconds=0.01
    )


@contextmanager
def scheduling(engine: Engine, run_id: UUID) -> Iterator[Event]:
    stop = Event()
    timer = Timer(45, stop.set)
    timer.start()
    with ThreadPoolExecutor(max_workers=1) as pool:
        scheduled = pool.submit(
            SchedulerService(engine, poll_seconds=0.02).run, run_id, stop
        )
        try:
            yield stop
            assert not stop.is_set()
        finally:
            stop.set()
            timer.cancel()
            timer.join()
            scheduled.result(timeout=5)


@pytest.mark.parametrize("extra", [False, True])
def test_order_run(base: str, http_engine: Engine, extra: bool) -> None:
    source = (HERE / "synthetic-orders.csv").read_text(encoding="utf8")
    if extra:
        source += "S107,<west>,1.25\n"
    run_id = submit(base, source)
    with scheduling(http_engine, run_id) as stop:
        assert worker(base, run_id).run(stop) == 4
    snapshot = request(base, f"/runs/{run_id}/tasks")
    assert snapshot["run"]["status"] == "SUCCEEDED"
    final = next(t for t in snapshot["tasks"] if t["task_key"] == "build_report")
    report = request(base, f"/runs/{run_id}/results/{final['id']}")["output"]
    assert report["sales"]["total_cents"] == 4000 + 125 * extra
    assert report["quality"] == {
        "records": 8 + extra,
        "valid": 4 + extra,
        "rejected": 4,
        "by_reason": {"duplicate_order": 1, "invalid_amount": 2, "missing_field": 1},
    }
    for lang, title in [("zh", "订单分析报告"), ("en", "Order analysis")]:
        with build_opener(ProxyHandler({})).open(
            f"{base}/orders/{run_id}?lang={lang}", timeout=5
        ) as response:
            html = response.read().decode("utf8")
        assert title in html and ("USD 41.25" if extra else "USD 40.00") in html
        assert "<west>" not in html


def hold_completion(base: str, run_id: UUID, captured: Connection) -> None:
    """Fault injection only. Pause after the child exits, before sending completion."""
    sender = HTTPSender(base)

    def send(method: str, path: str, body: bytes) -> tuple[int, bytes]:
        if path.endswith("/complete"):
            captured.send((path, body))
            Event().wait(30)
            raise RuntimeError("Fault injection timed out.")
        return sender(method, path, body)

    session = WorkerSession(id=uuid4(), worker_name="interrupted", max_concurrency=1)
    WorkerLoop(WorkerTransport(session, send), builtin_registry(), run_id).run(
        Event(), max_tasks=1
    )


def test_order_worker_crash_retains_sibling_result(
    base: str, http_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    run_id = submit(base, (HERE / "synthetic-orders.csv").read_text(encoding="utf8"))
    root = f"/runs/{run_id}"
    spawn = multiprocessing.get_context("spawn")
    with scheduling(http_engine, run_id) as stop:
        assert worker(base, run_id, slots=1).run(stop, max_tasks=2) == 2
        tasks = {
            t["task_key"]: t["id"] for t in request(base, root + "/tasks")["tasks"]
        }
        sibling_url = f"{root}/results/{tasks['aggregate_sales']}"
        sibling = request(base, sibling_url)
        receiver, sender = spawn.Pipe(duplex=False)
        crashed = spawn.Process(target=hold_completion, args=(base, run_id, sender))
        try:
            crashed.start()
            sender.close()
            assert receiver.poll(15)
            path, body = receiver.recv()
            assert json.loads(body)["result"]["output"]["valid"] == 4
            crashed.terminate()
            crashed.join(5)
            assert not crashed.is_alive()
        finally:
            if crashed.is_alive():
                crashed.kill()
                crashed.join(5)
            crashed.close()
            receiver.close()
            sender.close()
        quality_url = f"{root}/results/{tasks['quality_report']}"
        with pytest.raises(HTTPError) as absent:
            request(base, quality_url)
        assert absent.value.code == 404
        assert worker(base, run_id).run(stop) == 2
    assert request(base, root)["status"] == "SUCCEEDED"
    accepted = request(base, quality_url)
    with http_engine.connect() as connection:
        attempts = connection.execute(
            select(task_attempts.c.id, task_attempts.c.status)
            .where(task_attempts.c.task_id == UUID(tasks["quality_report"]))
            .order_by(task_attempts.c.attempt_number)
        ).all()
    assert [a.status for a in attempts] == ["LOST", "SUCCEEDED"]
    assert str(attempts[0].id) in path and str(attempts[1].id) == accepted["attempt_id"]
    stale = json.loads(body)
    stale["result"]["output"] = {"forged": True}
    status, response = HTTPSender(base)("POST", path, json.dumps(stale).encode())
    assert (
        status == 409 and json.loads(response)["error"]["code"] == "completion_inactive"
    )
    assert request(base, sibling_url) == sibling
    assert request(base, quality_url) == accepted
    assert request(base, f"{root}/results/{tasks['build_report']}")["output"] == {
        "sales": sibling["output"],
        "quality": accepted["output"],
    }


def test_invalid_order_file_skips_all_descendants(
    base: str, http_engine: Engine
) -> None:
    run_id = submit(base, "unexpected,header\nA,B\n")
    with scheduling(http_engine, run_id) as stop:
        assert worker(base, run_id).run(stop) == 2
    root = f"/runs/{run_id}"
    snapshot = request(base, root + "/tasks")
    assert snapshot["run"]["status"] == "FAILED"
    for task in snapshot["tasks"]:
        assert task["status"] == (
            "FAILED" if task["task_key"] == "normalize_orders" else "SKIPPED"
        )
        with pytest.raises(HTTPError) as absent:
            request(base, f"{root}/results/{task['id']}")
        assert absent.value.code == 404
