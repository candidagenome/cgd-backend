"""Router proxying SGD data for S. cerevisiae S288C locus pages and search."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import Response

from cgd.api.services import sgd_proxy_service
from cgd.api.services.sgd_proxy_service import SgdProxyError

router = APIRouter(prefix="/api/sgd", tags=["sgd"])

# Browsers may cache proxied SGD data briefly; the server-side cache holds it longer.
_CACHE_HEADERS = {"Cache-Control": "public, max-age=3600"}


def _json_response(body: bytes) -> Response:
    return Response(content=body, media_type="application/json", headers=_CACHE_HEADERS)


def _raise_http(exc: SgdProxyError):
    raise HTTPException(status_code=exc.status_code, detail=str(exc))


@router.get("/locus/{identifier}")
def get_sgd_locus(identifier: str):
    """SGD locus object (summary data) for a gene name, ORF name or SGDID."""
    try:
        return _json_response(sgd_proxy_service.get_locus_data(identifier))
    except SgdProxyError as exc:
        _raise_http(exc)


@router.get("/locus/{identifier}/expression")
def get_sgd_expression(identifier: str, kind: str = Query("expression", pattern="^(expression|coexpression)$")):
    """SGD expression (or co-expression) data, read from SGD's S3 JSON."""
    try:
        return _json_response(sgd_proxy_service.get_expression_data(identifier, kind))
    except SgdProxyError as exc:
        _raise_http(exc)


@router.get("/locus/{identifier}/{endpoint}")
def get_sgd_locus_endpoint(identifier: str, endpoint: str):
    """One of SGD's read-only ``/locus/{id}/{endpoint}`` tab endpoints."""
    try:
        return _json_response(sgd_proxy_service.get_locus_data(identifier, endpoint))
    except SgdProxyError as exc:
        _raise_http(exc)


@router.get("/search")
def search_sgd_genes(
    q: str = Query(..., min_length=1, max_length=200),
    limit: int = Query(10, ge=1, le=100),
    offset: int = Query(0, ge=0),
):
    """Search S. cerevisiae genes at SGD."""
    try:
        return sgd_proxy_service.search_loci(q, limit=limit, offset=offset)
    except SgdProxyError as exc:
        _raise_http(exc)


@router.get("/autocomplete")
def autocomplete_sgd_genes(
    q: str = Query(..., min_length=1, max_length=100),
    limit: int = Query(10, ge=1, le=50),
):
    """Gene-name autocomplete suggestions from SGD."""
    try:
        return {"results": sgd_proxy_service.autocomplete_loci(q, limit=limit)}
    except SgdProxyError as exc:
        _raise_http(exc)
