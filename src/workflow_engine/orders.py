"""Trusted CSV order processing handlers. All amounts are USD cents."""

import csv
import re
from collections import Counter
from io import StringIO
from typing import TYPE_CHECKING

from pydantic import BaseModel

from workflow_engine.domain.completion import CompletionOutcome, CompletionResult
from workflow_engine.domain.payloads import Payload

if TYPE_CHECKING:
    from workflow_engine.worker.handlers import HandlerContext

COLUMNS = ["order_id", "region", "amount"]
AMOUNT = re.compile(r"[0-9]{1,9}(?:\.[0-9]{1,2})?")


class Order(BaseModel):
    order_id: str
    region: str
    cents: int


class Issue(BaseModel):
    record: int
    reason: str


class Normalized(BaseModel):
    orders: list[Order]
    errors: list[Issue]


def _failure(code: str) -> CompletionResult:
    return CompletionResult(outcome=CompletionOutcome.FAILED, error_code=code)


def normalize_orders(context: "HandlerContext") -> CompletionResult:
    source = context.run_input.get("csv")
    if not isinstance(source, str):
        return _failure("missing_csv")
    reader = csv.reader(StringIO(source, newline=""), strict=True)
    accepted: set[str] = set()
    data = Normalized(orders=[], errors=[])
    try:
        if next(reader, None) != COLUMNS:
            return _failure("invalid_csv_header")
        for number, fields in enumerate(reader, start=1):
            if number > 200:
                return _failure("too_many_records")
            reason = ""
            if len(fields) != len(COLUMNS):
                reason = "wrong_column_count"
            else:
                order_id, region, amount = (field.strip() for field in fields)
                if not all((order_id, region, amount)):
                    reason = "missing_field"
                elif max(len(order_id), len(region)) > 64:
                    reason = "field_too_long"
                elif not AMOUNT.fullmatch(amount):
                    reason = "invalid_amount"
                elif order_id in accepted:
                    reason = "duplicate_order"
                else:
                    whole, _, fraction = amount.partition(".")
                    cents = int(whole) * 100 + int(fraction.ljust(2, "0"))
                    accepted.add(order_id)
                    data.orders.append(
                        Order(order_id=order_id, region=region.upper(), cents=cents)
                    )
            if reason:
                data.errors.append(Issue(record=number, reason=reason))
    except csv.Error:
        return _failure("invalid_csv")
    try:
        return CompletionResult(
            outcome=CompletionOutcome.SUCCEEDED, output=data.model_dump()
        )
    except ValueError:
        return _failure("normalized_output_too_large")


def aggregate_sales(context: "HandlerContext") -> CompletionResult:
    data = Normalized.model_validate(context.upstream["normalize_orders"])
    counts: Counter[str] = Counter()
    amounts: Counter[str] = Counter()
    for order in data.orders:
        counts[order.region] += 1
        amounts[order.region] += order.cents
    return CompletionResult(
        outcome=CompletionOutcome.SUCCEEDED,
        output={
            "currency": "USD",
            "order_count": counts.total(),
            "total_cents": amounts.total(),
            "regions": [
                {
                    "region": region,
                    "order_count": counts[region],
                    "total_cents": amounts[region],
                }
                for region in sorted(counts)
            ],
        },
    )


def quality_report(context: "HandlerContext") -> CompletionResult:
    data = Normalized.model_validate(context.upstream["normalize_orders"])
    return CompletionResult(
        outcome=CompletionOutcome.SUCCEEDED,
        output={
            "records": len(data.orders) + len(data.errors),
            "valid": len(data.orders),
            "rejected": len(data.errors),
            "by_reason": dict(Counter(issue.reason for issue in data.errors)),
        },
    )


def build_report(context: "HandlerContext") -> CompletionResult:
    sales = context.upstream["aggregate_sales"]
    quality = context.upstream["quality_report"]
    output: Payload = {"sales": sales, "quality": quality}
    return CompletionResult(outcome=CompletionOutcome.SUCCEEDED, output=output)
