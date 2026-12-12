"""Bounded JSON objects and their canonical identity."""

import json
from typing import Annotated

from pydantic import AfterValidator, JsonValue, TypeAdapter

MAX_PAYLOAD_BYTES = 65_536


def canonical_json(value: object) -> str:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _bounded(value: dict[str, JsonValue]) -> dict[str, JsonValue]:
    if len(canonical_json(value).encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ValueError("JSON object exceeds 65536 UTF-8 bytes.")
    pending: list[tuple[JsonValue, int]] = [(value, 1)]
    while pending:
        node, depth = pending.pop()
        if isinstance(node, (list, dict)):
            if depth > 32:
                raise ValueError("JSON exceeds 32 container levels.")
            children = node.values() if isinstance(node, dict) else node
            pending.extend((child, depth + 1) for child in children)
    return value


Payload = Annotated[dict[str, JsonValue], AfterValidator(_bounded)]
payload_adapter = TypeAdapter(Payload)
