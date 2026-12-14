"""Persisted rules-only reviews of existing selection signals.

This site currently has a single administrator. Bind reviews to that principal
and the underlying run, never to a user-provided report, URL or model prompt.
"""
from __future__ import annotations

import json
import os
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.jobs.durable_tasks import RESEARCH_REVIEW_JOB, DurableTaskRepository, build_task_spec
from app.research.review_clock import review_view
from app.research.artifact import PROTOCOL_VERSION, build_research_artifact, input_hash
from app.shared.db import mysql_read_conn
from app.shared.market_clock import SHANGHAI_TZ
from app.stock_selection.repository import SelectionRepository


class ReviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    run_id: str = Field(min_length=1, max_length=64)
    code: str = Field(pattern=r"^(sh|sz|bj)\.[0-9]{6}$")
    snapshot_id: str | None = Field(default=None, min_length=1, max_length=96)


class ReviewTask(ReviewRequest):
    principal: str = Field(pattern=r"^[a-f0-9]{64}$")
    strategy_id: str = Field(min_length=1, max_length=64)
    strategy_version: str = Field(min_length=1, max_length=32)
    decision_as_of: str | None
    input_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    protocol_version: str


def enabled() -> bool:
    return os.getenv("RESEARCH_ARTIFACT_MODE", "off").strip().lower() == "rules"


def _object(value) -> dict:
    if isinstance(value, (str, bytes)):
        value = json.loads(value)
    if not isinstance(value, dict):
        raise ValueError("原始选股记录不可用")
    return value


def _signal(request: ReviewRequest, owner: str, repository: SelectionRepository) -> tuple[ReviewTask, dict]:
    row = repository.get_run(request.run_id)
    if (not row or row.get("run_id") != request.run_id or row.get("status") != "success"
            or row.get("instrument_type") != "stock"):
        raise ValueError("请指定成功的股票选股任务")
    source = _object(row.get("request_json"))
    result = _object(row.get("result_json"))
    snapshot_id = result.get("input_snapshot_id")
    version = source.get("strategy_version")
    strategy_id = row.get("strategy_id")
    if (source.get("input_snapshot_id") != snapshot_id
            or (request.snapshot_id is not None and request.snapshot_id != snapshot_id)
            or result.get("run_id") != request.run_id or result.get("strategy_id") != strategy_id
            or source.get("strategy_id") != strategy_id or not version
            or (result.get("strategy") or {}).get("version") != version):
        raise ValueError("运行、版本或快照不一致")
    matches = [item for item in result.get("results") or []
               if isinstance(item, dict) and item.get("code") == request.code]
    if len(matches) != 1:
        raise ValueError("原始选股结果中没有唯一匹配的股票")
    signal = matches[0]
    decision, signal = review_view(source, result, signal)
    task = ReviewTask(
        run_id=request.run_id, code=request.code, principal=owner, snapshot_id=snapshot_id,
        strategy_id=strategy_id, strategy_version=version,
        decision_as_of=decision,
        input_hash=input_hash(signal), protocol_version=PROTOCOL_VERSION,
    )
    return task, signal


def submit_review(request: ReviewRequest, username: str) -> dict:
    if not enabled():
        raise ValueError("未开启本地研究复核")
    task, _ = _signal(request, input_hash({"user": username}), SelectionRepository())
    payload = task.model_dump()
    spec = build_task_spec(RESEARCH_REVIEW_JOB, payload, related_entity_id=task.run_id,
                           idempotency_value=input_hash(payload))
    job = DurableTaskRepository().enqueue_spec(spec)
    return {"review_job_id": job["task_id"], "status": job["status"],
            "deduplicated": job["deduplicated"], "input_hash": task.input_hash,
            "snapshot_id": task.snapshot_id, "protocol_version": PROTOCOL_VERSION}


def execute_review(payload: dict) -> dict:
    if not enabled():
        raise ValueError("research worker disabled")
    task = ReviewTask.model_validate(payload)
    current, signal = _signal(task, task.principal, SelectionRepository())
    if current != task:
        raise ValueError("queued signal, protocol or input fingerprint has changed")
    context = task.model_dump(exclude={"principal"})
    context["generated_at"] = datetime.now(SHANGHAI_TZ).isoformat()
    artifact = build_research_artifact(signal, context)
    if "clock_proof" in signal:
        artifact["clock_proof"] = signal["clock_proof"]
    return artifact


def read_review(task_id: str, username: str) -> dict | None:
    with mysql_read_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT status, result_json, error_code, created_at, finished_at
                FROM durable_task
                WHERE task_id=%s AND job_type=%s
                  AND JSON_UNQUOTE(JSON_EXTRACT(payload_json, '$.principal'))=%s
                """,
                (task_id, RESEARCH_REVIEW_JOB, input_hash({"user": username})),
            )
            row = cursor.fetchone()
    if not row:
        return None
    result = _object(row["result_json"]) if row["status"] == "success" else None
    return {"review_job_id": task_id, "status": row["status"], "artifact": result,
            "error_code": row["error_code"], "created_at": row["created_at"],
            "finished_at": row["finished_at"]}
