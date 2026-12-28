"""
Gene Suggestion Curation Router - review gene-paper links found in full text.

Curators mark text-mined suggestions Y / N / ? and export them as a
spreadsheet. No curated tables are written.
"""

from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from cgd.auth.deps import CurrentUser
from cgd.db.deps import get_db
from cgd.api.services.curation.gene_suggestion_service import (
    GeneSuggestionError,
    GeneSuggestionService,
)

router = APIRouter(
    prefix="/api/curation/gene-suggestions",
    tags=["Gene Suggestion Curation"],
)

XLSX_MEDIA_TYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


class DecisionRequest(BaseModel):
    """Mark one paper-gene pair."""

    pmid: int
    feature_no: int
    decision: Optional[str] = Field(None, description="Y, N, ? or empty to clear")


class BatchDecisionRequest(BaseModel):
    """Mark several paper-gene pairs."""

    decisions: list[DecisionRequest]


class PaperNoteRequest(BaseModel):
    """Free-text note on a paper (e.g. 'title species is wrong')."""

    pmid: int
    note: str = ""


def _bad_request(exc: GeneSuggestionError) -> HTTPException:
    status = 404 if "not found" in str(exc) else 400
    return HTTPException(status_code=status, detail=str(exc))


@router.get("/sets")
def list_sets(current_user: CurrentUser, db: Session = Depends(get_db)):
    """Review sets available on this server."""
    return {"sets": GeneSuggestionService(db).list_sets()}


@router.get("/sets/{set_name}/papers")
def get_papers(
    set_name: str,
    current_user: CurrentUser,
    view: str = Query("review", description="review | suggested | all"),
    min_score: Optional[float] = Query(None, ge=0),
    decision: str = Query("any", description="any | undecided | Y | N | ?"),
    species: Optional[str] = None,
    search: Optional[str] = None,
    offset: int = Query(0, ge=0),
    limit: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """Papers and the genes that pass the filters, newest first."""
    try:
        return GeneSuggestionService(db).get_papers(
            set_name, view=view, min_score=min_score, decision=decision, species=species,
            search=search, offset=offset, limit=limit,
        )
    except GeneSuggestionError as exc:
        raise _bad_request(exc)


@router.put("/sets/{set_name}/decision")
def set_decision(
    set_name: str,
    request: DecisionRequest,
    current_user: CurrentUser,
    db: Session = Depends(get_db),
):
    """Mark one paper-gene pair Y, N or ?, or clear the mark."""
    try:
        return GeneSuggestionService(db).set_decision(
            set_name, request.pmid, request.feature_no, request.decision, current_user.userid,
        )
    except GeneSuggestionError as exc:
        raise _bad_request(exc)


@router.put("/sets/{set_name}/decisions")
def set_decisions(
    set_name: str,
    request: BatchDecisionRequest,
    current_user: CurrentUser,
    db: Session = Depends(get_db),
):
    """Mark several paper-gene pairs at once."""
    try:
        saved = GeneSuggestionService(db).set_decisions(
            set_name, [d.model_dump() for d in request.decisions], current_user.userid,
        )
        return {"saved": saved}
    except GeneSuggestionError as exc:
        raise _bad_request(exc)


@router.put("/sets/{set_name}/paper-note")
def set_paper_note(
    set_name: str,
    request: PaperNoteRequest,
    current_user: CurrentUser,
    db: Session = Depends(get_db),
):
    """Save or clear a note on a paper."""
    try:
        return GeneSuggestionService(db).set_paper_note(
            set_name, request.pmid, request.note, current_user.userid,
        )
    except GeneSuggestionError as exc:
        raise _bad_request(exc)


@router.get("/sets/{set_name}/export")
def export_set(set_name: str, current_user: CurrentUser, db: Session = Depends(get_db)):
    """The whole review set with curator marks, as a spreadsheet."""
    try:
        content = GeneSuggestionService(db).export_workbook(set_name)
    except GeneSuggestionError as exc:
        raise _bad_request(exc)
    return Response(
        content=content,
        media_type=XLSX_MEDIA_TYPE,
        headers={"Content-Disposition": f'attachment; filename="gene_suggestions_{set_name}.xlsx"'},
    )
