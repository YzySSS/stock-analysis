"""Authenticated research command and read-only result endpoints."""
from fastapi import APIRouter, HTTPException, Request

from app.research.reviews import ReviewRequest, enabled, read_review, submit_review


router = APIRouter(prefix="/research", tags=["research"])


@router.post("/reviews", status_code=202)
def create_review(payload: ReviewRequest, request: Request) -> dict:
    if not enabled():
        raise HTTPException(status_code=409, detail={"code": "RESEARCH_DISABLED"})
    try:
        return submit_review(payload, request.state.auth_session.username)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="原始信号未就绪或身份不一致") from exc


@router.get("/reviews/{review_job_id}")
def get_review(review_job_id: str, request: Request) -> dict:
    result = read_review(review_job_id, request.state.auth_session.username)
    if result is None:
        raise HTTPException(status_code=404, detail="未找到研究任务")
    return result
