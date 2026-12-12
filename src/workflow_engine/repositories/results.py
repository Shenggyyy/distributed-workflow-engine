"""Read successful immutable outputs through their Run and Task identities."""

from hashlib import sha256
from typing import Any
from uuid import UUID

from pydantic import BaseModel
from sqlalchemy import Connection, Select, select

from workflow_engine.domain.payloads import Payload, payload_adapter
from workflow_engine.domain.workflow import TaskDefinition
from workflow_engine.schema import attempt_completions, task_attempts, task_runs


class PublishedResult(BaseModel):
    run_id: UUID
    task_key: str
    task_id: UUID
    attempt_id: UUID
    sha256: str
    result_ref: str
    output: Payload


def _outputs(run_id: UUID) -> Select[tuple[Any, ...]]:
    return (
        select(
            task_runs.c.id,
            task_runs.c.task_key,
            attempt_completions.c.attempt_id,
            attempt_completions.c.output_json,
        )
        .select_from(
            task_runs.join(task_attempts).join(
                attempt_completions,
                attempt_completions.c.attempt_id == task_attempts.c.id,
            )
        )
        .where(
            task_runs.c.run_id == run_id,
            task_runs.c.status == "SUCCEEDED",
            attempt_completions.c.outcome == "SUCCEEDED",
            attempt_completions.c.output_json.is_not(None),
        )
    )


def get_result(
    connection: Connection, run_id: UUID, task_id: UUID
) -> PublishedResult | None:
    row = connection.execute(
        _outputs(run_id).where(task_runs.c.id == task_id)
    ).one_or_none()
    if row is None:
        return None
    return PublishedResult(
        run_id=run_id,
        task_id=task_id,
        task_key=row.task_key,
        attempt_id=row.attempt_id,
        sha256=sha256(row.output_json.encode()).hexdigest(),
        result_ref=f"/runs/{run_id}/results/{task_id}",
        output=payload_adapter.validate_json(row.output_json),
    )


def upstream_results(
    connection: Connection, run_id: UUID, task: TaskDefinition
) -> dict[str, Payload | None]:
    """A declared parent with no payload has an explicit missing value."""
    outputs: dict[str, Payload | None] = dict.fromkeys(task.result_from)
    if outputs:
        for row in connection.execute(
            _outputs(run_id).where(task_runs.c.task_key.in_(task.result_from))
        ):
            outputs[row.task_key] = payload_adapter.validate_json(row.output_json)
    return outputs
