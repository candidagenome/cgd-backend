import logging

from fastapi import APIRouter, Depends, HTTPException, Request
from sqlalchemy.orm import Session

from cgd.api.services import chat_service
from cgd.core.settings import settings
from cgd.db.deps import get_db
from cgd.schemas.chat_schema import ChatRequest, ChatResponse, ChatStatus

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/chat", tags=["chat"])


@router.get("/status", response_model=ChatStatus)
def chat_status():
    """Whether the chat assistant is configured on this server, and which model it uses."""
    enabled = chat_service.is_enabled()
    return ChatStatus(enabled=enabled, model=settings.llm_model if enabled else None)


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
    except (chat_service.RateLimited, chat_service.ModelBusy) as exc:
        raise HTTPException(status_code=429, detail=str(exc))
    except chat_service.ChatUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc))
