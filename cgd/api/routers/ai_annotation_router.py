"""AI-derived gene summaries: the loaded prediction sets and their genes, for the /ai-annotations page."""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from cgd.api.services import ai_annotation_service
from cgd.api.services.ai_annotation_service import AiAnnotationSetNotFound
from cgd.db.deps import get_db
from cgd.schemas.ai_annotation_schema import AiAnnotationGene, AiAnnotationSet

router = APIRouter(prefix="/api/ai-annotations", tags=["ai-annotations"])


@router.get("/sets", response_model=list[AiAnnotationSet])
def list_sets(db: Session = Depends(get_db)):
    """Every loaded set of AI-derived summaries, with counts and download files."""
    return ai_annotation_service.list_sets(db)


@router.get("/sets/{set_id}/genes", response_model=list[AiAnnotationGene])
def list_genes(set_id: str, db: Session = Depends(get_db)):
    """All genes of a set: CGD gene name and curated description beside the AI-derived summary."""
    try:
        return ai_annotation_service.list_genes(db, set_id)
    except AiAnnotationSetNotFound as e:
        raise HTTPException(status_code=404, detail=str(e))
