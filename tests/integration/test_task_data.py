"""Committed output scope, declared dependencies and result identity over HTTP."""

from hashlib import sha256
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from tests.integration.test_lease_http import client as client
from tests.integration.test_lease_http import http_engine as http_engine
from workflow_engine.repositories.scheduling import SchedulingRepository

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("publish", [False, True])
def test_result_scope_and_live_claim_replay(
    client: TestClient, http_engine: Engine, publish: bool
) -> None:
    version = client.post(
        "/workflows",
        json={
            "name": "data",
            "schema_version": 2,
            "tasks": [
                {"task_id": "parent", "task_type": "demo.echo"},
                {
                    "task_id": "child",
                    "task_type": "data.echo",
                    "depends_on": ["parent"],
                    "result_from": ["parent"],
                },
            ],
        },
    )
    assert version.status_code == 201
    body = {"workflow_version_id": version.json()["id"], "input": {"batch": 3}}

    def create() -> str:
        response = client.post(
            "/runs", json=body, headers={"Idempotency-Key": uuid4().hex}
        )
        assert response.status_code == 201
        return str(response.json()["run_id"])

    first, second = create(), create()
    worker = f"/worker-sessions/{uuid4()}"
    assert (
        client.put(
            worker, json={"worker_name": "reader", "max_concurrency": 1}
        ).status_code
        == 200
    )
    poll = {"run_id": first, "request_id": str(uuid4())}
    parent = client.post(worker + "/claims", json=poll).json()["claim"]
    assert parent["run_input"] == {"batch": 3}
    task_id = parent["task"]["id"]
    url = f"/runs/{first}/results/{task_id}"
    assert client.get(url).status_code == 404
    complete = worker + "/attempts/" + parent["attempt"]["id"] + "/complete"
    result = {"outcome": "SUCCEEDED", **({"output": {"count": 4}} if publish else {})}
    report = {"lease_token": parent["lease"]["lease_token"], "result": result}
    assert client.post(complete, json=report).status_code == 200
    response = client.get(url)
    if publish:
        assert response.status_code == 200
        assert response.json() == {
            "run_id": first,
            "task_key": "parent",
            "task_id": task_id,
            "attempt_id": parent["attempt"]["id"],
            "sha256": sha256(b'{"count":4}').hexdigest(),
            "result_ref": url,
            "output": {"count": 4},
        }
    else:
        assert response.status_code == 404
    assert client.get(f"/runs/{second}/results/{task_id}").status_code == 404
    with http_engine.begin() as connection:
        SchedulingRepository(connection).reconcile(UUID(first))
    poll["request_id"] = str(uuid4())
    child = client.post(worker + "/claims", json=poll).json()["claim"]
    assert child["upstream"] == {"parent": {"count": 4} if publish else None}
    assert client.post(worker + "/claims", json=poll).json()["claim"] == child
