import logging
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session

from cgd.api.services import chat_service
from cgd.core.settings import settings
from cgd.db.deps import get_db
from cgd.schemas.chat_schema import ChatFeedback, ChatRequest, ChatResponse, ChatStatus

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/chat", tags=["chat"])
# Ratings per reader: enough to rate every answer of a long session, not enough to flood the log
FEEDBACK_PER_MINUTE = 20
FEEDBACK_PER_DAY = 300


@router.get("/status", response_model=ChatStatus)
def chat_status():
    """Whether the chat assistant is configured on this server, and which model it uses."""
    enabled = chat_service.is_enabled()
    if not enabled:
        return ChatStatus(enabled=False)
    host = urlparse(settings.llm_base_url).hostname or ""
    provider = "local" if host in ("localhost", "127.0.0.1", "::1") else host
    return ChatStatus(enabled=True, model=settings.llm_model, provider=provider)


@router.post("", response_model=ChatResponse)
def chat(body: ChatRequest, request: Request, db: Session = Depends(get_db)):
    """
    Ask the CGD assistant a question. Send the conversation so far; the last
    message must be the user's. The assistant answers from CGD lookups only.
    """
    if body.messages[-1].role != "user":
        raise HTTPException(status_code=422, detail="The last message must be from the user")
    client = request.headers.get("x-real-ip") or (request.client.host if request.client else "unknown")
    try:
        chat_service.rate_limiter.check(client, settings.chat_requests_per_minute, settings.chat_requests_per_day)
        return chat_service.chat(db, body.messages)
    except chat_service.ModelBusy as exc:
        # retry_after lets the page retry on its own once the model provider takes requests again
        return JSONResponse(status_code=429, content={"detail": str(exc), "retry_after": exc.retry_after},
                            headers={"Retry-After": str(exc.retry_after)})
    except chat_service.RateLimited as exc:
        raise HTTPException(status_code=429, detail=str(exc))
    except chat_service.ChatUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@router.post("/feedback")
def chat_feedback(body: ChatFeedback, request: Request):
    """Rate an answer (thumbs up or down, with an optional comment); kept so CGD can improve the assistant."""
    if body.messages[-1].role != "assistant":
        raise HTTPException(status_code=422, detail="The last message must be the rated answer")
    client = request.headers.get("x-real-ip") or (request.client.host if request.client else "unknown")
    try:
        chat_service.feedback_limiter.check(client, FEEDBACK_PER_MINUTE, FEEDBACK_PER_DAY)
        chat_service.record_feedback(body)
    except chat_service.RateLimited as exc:
        raise HTTPException(status_code=429, detail=str(exc))
    except chat_service.ChatUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    return {"saved": True}
