"""Submit synthetic CSV orders to a running API and display the committed report."""

import argparse
import json
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import UUID, uuid4

HERE = Path(__file__).resolve().parent


def request(
    base: str, path: str, data: object = None, key: str | None = None
) -> dict[str, Any]:
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Idempotency-Key"] = key
    req = Request(
        base + path,
        data=None if data is None else json.dumps(data).encode(),
        headers=headers,
    )
    with build_opener(ProxyHandler({})).open(req, timeout=10) as response:
        value = json.load(response)
    if not isinstance(value, dict):
        raise ValueError("Expected a JSON object.")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--csv", type=Path, default=HERE / "synthetic-orders.csv")
    parser.add_argument(
        "--version", type=UUID, help="Previously published workflow version"
    )
    parser.add_argument("--key", help="Submission identity for this version and CSV")
    parser.add_argument("--run", type=UUID, help="Read an existing Run")
    args = parser.parse_args()
    base = args.base_url.rstrip("/")
    run_id = args.run
    if run_id is None:
        version = args.version
        if version is None:
            definition = json.loads((HERE / "orders.json").read_text(encoding="utf-8"))
            version = UUID(request(base, "/workflows", definition)["id"])
        key = args.key or uuid4().hex
        print(f"Version {version}   Idempotency-Key {key}", flush=True)
        body = {
            "workflow_version_id": str(version),
            "input": {"csv": args.csv.read_text(encoding="utf-8-sig")},
        }
        run_id = UUID(request(base, "/runs", body, key)["run_id"])
    print(f"Run {run_id}\n{base}/orders/{run_id}", flush=True)
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        snapshot = request(base, f"/runs/{run_id}/tasks")
        status = snapshot["run"]["status"]
        if status == "SUCCEEDED":
            final = next(
                task for task in snapshot["tasks"] if task["task_key"] == "build_report"
            )
            result = request(base, f"/runs/{run_id}/results/{final['id']}")
            print(
                f"{base}{result['result_ref']}\n"
                + json.dumps(result["output"], indent=2, ensure_ascii=False)
            )
            return
        if status == "FAILED":
            raise SystemExit(f"Run failed: {snapshot['tasks']}")
        time.sleep(0.25)
    raise SystemExit(
        "Run is still active. Start a Worker and Scheduler, then use --run."
    )


if __name__ == "__main__":
    try:
        main()
    except HTTPError as error:
        raise SystemExit(f"HTTP {error.code}: {error.read().decode()}") from None
