"""Small bilingual, read-only view of an order Run and its committed report."""

import json
from html import escape
from typing import Literal
from uuid import UUID

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

from workflow_engine.api.errors import APIError
from workflow_engine.api.runs import Database
from workflow_engine.repositories.results import get_result
from workflow_engine.repositories.runs import RunRepository

router = APIRouter(tags=["orders"])


@router.get("/orders/{run_id}", response_class=HTMLResponse)
def order_report(
    run_id: UUID, engine: Database, lang: Literal["en", "zh"] = "zh"
) -> HTMLResponse:
    with engine.begin() as connection:
        repo = RunRepository(connection)
        snapshot = repo.get_run_with_tasks(run_id)
        if snapshot is None:
            raise APIError(404, "run_not_found", "Run was not found.")
        source = repo.get_input(run_id).get("csv")
        tasks = {t.task_key: t for t in snapshot.tasks}
        if not isinstance(source, str) or "build_report" not in tasks:
            raise APIError(404, "order_report_not_found", "Order report was not found.")
        final = tasks["build_report"]
        result = (
            get_result(connection, run_id, final.id)
            if final.status.value == "SUCCEEDED"
            else None
        )
    zh = lang == "zh"
    title = "订单分析报告" if zh else "Order analysis"
    rows = []
    for task in snapshot.tasks:
        label = escape(task.task_key)
        if task.status.value == "SUCCEEDED":
            label = f'<a href="/runs/{run_id}/results/{task.id}">{label}</a>'
        rows.append(f"<tr><td>{label}</td><td>{task.status.value}</td></tr>")
    report = ""
    if result is not None:
        sales, quality = result.output.get("sales"), result.output.get("quality")
        if isinstance(sales, dict) and isinstance(quality, dict):
            cents = sales.get("total_cents")
            if type(cents) is int:
                dollars, fraction = divmod(cents, 100)
                accepted = escape(str(quality.get("valid", "")))
                rejected = escape(str(quality.get("rejected", "")))
                report = (
                    f"<h2>USD {dollars:,}.{fraction:02d}</h2>"
                    f"<p>{'有效订单' if zh else 'Valid orders'} · {accepted}"
                    f" / {'拒绝记录' if zh else 'Rejected records'} · {rejected}</p>"
                )
        details = escape(json.dumps(result.output, indent=2, ensure_ascii=False))
        report += f"<details><summary>JSON</summary><pre>{details}</pre></details>"
    html = f"""<!doctype html><html lang="{lang}"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>body{{font:1rem/1.55 system-ui,sans-serif;
max-width:55rem;margin:2rem auto;padding:0 1rem}}
table{{border-collapse:collapse}}
td,th{{text-align:left;border-bottom:1px solid #ccc;padding:.4rem 1rem .4rem 0}}
pre{{overflow:auto;padding:1rem;background:#f3f5f7}}code{{overflow-wrap:anywhere}}</style>
<nav><a href="?lang=zh" lang="zh">中文</a> ·
<a href="?lang=en" lang="en">English</a></nav>
<h1>{title}</h1><p>Run <code>{run_id}</code> · {snapshot.run.status.value}</p>
<details><summary>{"输入 CSV" if zh else "Input CSV"}</summary>
<pre>{escape(source)}</pre></details>
<h2>{"任务执行" if zh else "Task execution"}</h2><table>
<tr><th>{"任务" if zh else "Task"}</th><th>{"状态" if zh else "Status"}</th></tr>
{"".join(rows)}</table>{report}
<p><a href="?lang={lang}">{"刷新" if zh else "Refresh"}</a></p></html>"""
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})
