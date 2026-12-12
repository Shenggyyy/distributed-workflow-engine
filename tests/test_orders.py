"""Business counts and input-sensitive output from the registered handlers."""

from pathlib import Path

import pytest

from tests.test_handlers import context as context
from workflow_engine.domain.completion import CompletionOutcome
from workflow_engine.domain.payloads import Payload
from workflow_engine.worker.handlers import HandlerContext, builtin_registry

SAMPLE = Path(__file__).resolve().parents[1] / "examples" / "synthetic-orders.csv"


@pytest.mark.parametrize("extra", [False, True])
def test_synthetic_report(context: HandlerContext, extra: bool) -> None:
    source = SAMPLE.read_text(encoding="utf8") + ("S107,east,1.25\n" if extra else "")
    registry = builtin_registry()
    outputs: dict[str, Payload] = {}
    for key, parents in [
        ("normalize_orders", ()),
        ("aggregate_sales", ("normalize_orders",)),
        ("quality_report", ("normalize_orders",)),
        ("build_report", ("aggregate_sales", "quality_report")),
    ]:
        current = context.model_copy(
            update={
                "run_input": {"csv": source} if not parents else {},
                "upstream": {p: outputs[p] for p in parents},
            }
        )
        result = registry.execute("orders." + key, current)
        assert (
            result.outcome == CompletionOutcome.SUCCEEDED and result.output is not None
        )
        outputs[key] = result.output
    assert outputs["build_report"] == {
        "sales": {
            "currency": "USD",
            "order_count": 4 + extra,
            "total_cents": 4000 + 125 * extra,
            "regions": [
                {
                    "region": "EAST",
                    "order_count": 2 + extra,
                    "total_cents": 2000 + 125 * extra,
                },
                {"region": "WEST", "order_count": 2, "total_cents": 2000},
            ],
        },
        "quality": {
            "records": 8 + extra,
            "valid": 4 + extra,
            "rejected": 4,
            "by_reason": {
                "missing_field": 1,
                "invalid_amount": 2,
                "duplicate_order": 1,
            },
        },
    }


@pytest.mark.parametrize(
    ("csv", "code"),
    [
        ("", "invalid_csv_header"),
        ('order_id,region,amount\n"oops', "invalid_csv"),
        ("order_id,region,amount\n" + "A,B,1\n" * 201, "too_many_records"),
    ],
)
def test_invalid_file(context: HandlerContext, csv: str, code: str) -> None:
    current = context.model_copy(update={"run_input": {"csv": csv}})
    assert (
        builtin_registry().execute("orders.normalize_orders", current).error_code
        == code
    )
