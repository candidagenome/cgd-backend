"""Read-only proxy to the SGD backend for S. cerevisiae locus pages and search.

CGD shows S. cerevisiae S288C genes (CGD's ortholog reference species) with
SGD's own tab pages. CGD stores no S. cerevisiae annotation, so every tab's
data is fetched live from the SGD backend (and SGD's S3 expression JSON, which
has no backend route and no CORS headers) and passed through unchanged.

Only an allowlist of read-only SGD endpoints is reachable. Successful
responses are kept in a process-lifetime LRU cache, bounded by total bytes and
by age, because several SGD endpoints are slow and large (e.g. ACT1
interaction_details is ~4 MB / ~7 s) and SGD prod is sensitive to load.
"""
from __future__ import annotations

import json
import logging
import re
import threading
import time
from collections import OrderedDict
from typing import Optional

import httpx

from cgd.core.settings import settings

logger = logging.getLogger(__name__)

SGD_ORGANISM_NAME = 'Saccharomyces cerevisiae S288C'

# Locus sub-endpoints the SGD tab pages use (SGDFrontend static/js/*_details.js).
# '' is the locus object itself (summary data).
SGD_LOCUS_ENDPOINTS = frozenset({
    '',
    'tabs',
    'go_details', 'go_graph', 'go_cams',
    'phenotype_details', 'phenotype_graph',
    'disease_details', 'disease_graph',
    'interaction_details', 'interaction_graph',
    'regulation_details', 'regulation_graph', 'regulation_target_enrichment',
    'binding_site_details',
    'literature_details', 'literature_graph',
    'sequence_details', 'neighbor_sequence_details',
    'protein_domain_details', 'protein_domain_graph',
    'posttranslational_details', 'ecnumber_details',
    'protein_experiment_details', 'protein_abundance_details',
    'homolog_details', 'fungal_homolog_details', 'complement_details',
})

# SGD's expression tab reads pre-built per-gene JSON from S3, keyed by SGDID.
SGD_EXPRESSION_S3_URL = 'https://s3-us-west-2.amazonaws.com/sgd-prod-expression-details'
SGD_EXPRESSION_KINDS = {
    'expression': '',
    'coexpression': 'coexpression/',
}

# SGD gene names, ORF names and SGDIDs (e.g. ACT1, YFL039C, S000001855,
# Q0045, 15S_RRNA, YNCQ0001W, SNR17A).
_IDENTIFIER_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_.\-()\']{0,63}$')
_SGDID_RE = re.compile(r'^S\d{9}$')

# The slowest SGD endpoints take ~10 s for heavily studied genes (ACT1
# literature_details); a longer wait would only tie up API worker threads
# while SGD is down.
SGD_TIMEOUT = httpx.Timeout(25.0, connect=5.0)
SGD_SEARCH_TIMEOUT = httpx.Timeout(6.0, connect=3.0)
# SGD's WAF blocks some default library user agents (e.g. Python-urllib).
SGD_HEADERS = {'User-Agent': 'CGD-Backend/1.0 (+https://www.candidagenome.org)'}

CACHE_TTL_SECONDS = 12 * 3600
CACHE_MAX_BYTES = 256 * 1024 * 1024


class SgdProxyError(Exception):
    """SGD could not be reached or answered with an unexpected status."""

    def __init__(self, message: str, status_code: int = 502,
                 upstream_status: Optional[int] = None):
        super().__init__(message)
        self.status_code = status_code
        self.upstream_status = upstream_status


class _ByteLRUCache:
    """Thread-safe LRU of raw response bodies, bounded by total size and age.

    Expired entries stay (until evicted by size) so they can still be served,
    with ``allow_stale``, when SGD cannot be reached.
    """

    def __init__(self, max_bytes: int, ttl: float):
        self.max_bytes = max_bytes
        self.ttl = ttl
        self._data: OrderedDict[str, tuple[float, bytes]] = OrderedDict()
        self._size = 0
        self._lock = threading.Lock()

    def get(self, key: str, allow_stale: bool = False) -> Optional[bytes]:
        with self._lock:
            item = self._data.get(key)
            if item is None:
                return None
            stored_at, body = item
            if not allow_stale and time.monotonic() - stored_at > self.ttl:
                return None
            self._data.move_to_end(key)
            return body

    def put(self, key: str, body: bytes) -> None:
        if len(body) > self.max_bytes // 4:
            return
        with self._lock:
            if key in self._data:
                self._remove(key)
            self._data[key] = (time.monotonic(), body)
            self._size += len(body)
            while self._size > self.max_bytes and self._data:
                self._remove(next(iter(self._data)))

    def clear(self) -> None:
        with self._lock:
            self._data.clear()
            self._size = 0

    def _remove(self, key: str) -> None:
        _, body = self._data.pop(key)
        self._size -= len(body)


_cache = _ByteLRUCache(CACHE_MAX_BYTES, CACHE_TTL_SECONDS)


def is_valid_identifier(identifier: str) -> bool:
    return bool(identifier) and bool(_IDENTIFIER_RE.match(identifier))


def _fetch(url: str, params: Optional[dict] = None, timeout=SGD_TIMEOUT,
           use_cache: bool = True) -> bytes:
    """GET ``url`` and return the raw JSON body, served from cache when fresh.

    When SGD is unreachable or fails (5xx etc.), an expired cached copy is
    returned rather than an error.
    """
    key = url if not params else f"{url}?{httpx.QueryParams(params)}"
    if use_cache:
        cached = _cache.get(key)
        if cached is not None:
            return cached

    try:
        resp = httpx.get(url, params=params, headers=SGD_HEADERS, timeout=timeout,
                         follow_redirects=True)
    except httpx.RequestError as exc:
        logger.warning("SGD request %s failed: %s", key, exc)
        stale = _cache.get(key, allow_stale=True) if use_cache else None
        if stale is not None:
            return stale
        raise SgdProxyError("SGD is not reachable right now") from exc

    if resp.status_code == 404:
        raise SgdProxyError("Not found at SGD", status_code=404, upstream_status=404)
    if resp.status_code != 200:
        logger.warning("SGD request %s returned status %s", key, resp.status_code)
        stale = _cache.get(key, allow_stale=True) if use_cache else None
        if stale is not None:
            return stale
        raise SgdProxyError(f"SGD returned status {resp.status_code}",
                            upstream_status=resp.status_code)

    body = resp.content
    # SGD's backend answers some unknown identifiers with 200 and an empty
    # body/null instead of 404.
    if not body.strip() or body.strip() == b'null':
        raise SgdProxyError("Not found at SGD", status_code=404)
    if use_cache:
        _cache.put(key, body)
    return body


def get_locus_data(identifier: str, endpoint: str = '') -> bytes:
    """Raw JSON for SGD ``/locus/{identifier}[/{endpoint}]``."""
    if endpoint not in SGD_LOCUS_ENDPOINTS:
        raise SgdProxyError(f"Unsupported SGD locus endpoint: {endpoint}", status_code=404)
    if not is_valid_identifier(identifier):
        raise SgdProxyError("Invalid gene identifier", status_code=400)

    base = settings.sgd_backend_url.rstrip('/')
    url = f"{base}/locus/{identifier}"
    if endpoint:
        url = f"{url}/{endpoint}"
    return _fetch(url)


def resolve_sgdid(identifier: str) -> str:
    """Return the SGDID for a gene name, ORF name or SGDID."""
    if _SGDID_RE.match(identifier.upper()):
        return identifier.upper()
    locus = json.loads(get_locus_data(identifier))
    sgdid = (locus or {}).get('sgdid')
    if not sgdid:
        raise SgdProxyError("Not found at SGD", status_code=404)
    return sgdid


def get_expression_data(identifier: str, kind: str = 'expression') -> bytes:
    """Raw JSON for SGD's S3 expression (or co-expression) file of a gene."""
    if kind not in SGD_EXPRESSION_KINDS:
        raise SgdProxyError(f"Unsupported expression kind: {kind}", status_code=404)
    if not is_valid_identifier(identifier):
        raise SgdProxyError("Invalid gene identifier", status_code=400)
    sgdid = resolve_sgdid(identifier)
    url = f"{SGD_EXPRESSION_S3_URL}/{SGD_EXPRESSION_KINDS[kind]}{sgdid}.json"
    try:
        return _fetch(url)
    except SgdProxyError as exc:
        # S3 answers a missing key with 403 (no list permission); SGD treats
        # that as "no expression data" for the gene.
        if exc.upstream_status in (403, 404):
            raise SgdProxyError("No expression data at SGD", status_code=404) from exc
        raise


def search_loci(query: str, limit: int = 10, offset: int = 0) -> dict:
    """Search SGD genes (category=locus). Best-effort: raises SgdProxyError."""
    base = settings.sgd_backend_url.rstrip('/')
    params = {'q': query, 'category': 'locus', 'limit': limit, 'offset': offset}
    body = _fetch(f"{base}/get_search_results", params=params, timeout=SGD_SEARCH_TIMEOUT)
    data = json.loads(body)
    results = []
    for r in data.get('results') or []:
        href = r.get('href') or ''
        sgdid = href.rsplit('/', 1)[-1] if href.startswith('/locus/') else None
        if not sgdid:
            continue
        name = r.get('name') or sgdid
        gene_name, _, systematic_name = name.partition(' / ')
        results.append({
            'sgdid': sgdid,
            'name': name,
            'gene_name': gene_name if systematic_name else None,
            'systematic_name': systematic_name or gene_name,
            'description': r.get('description'),
            'organism': SGD_ORGANISM_NAME,
            'link': f"/sc/locus/{sgdid}",
            'sgd_url': f"https://www.yeastgenome.org/locus/{sgdid}",
        })
    total = data.get('total') or 0
    if isinstance(total, dict):  # Elasticsearch 7 style {"value": n, "relation": "eq"}
        total = total.get('value') or 0
    return {'total': total, 'results': results}


def autocomplete_loci(query: str, limit: int = 10) -> list[dict]:
    """SGD autocomplete restricted to genes. Best-effort: raises SgdProxyError."""
    base = settings.sgd_backend_url.rstrip('/')
    body = _fetch(f"{base}/autocomplete_results", params={'q': query},
                  timeout=SGD_SEARCH_TIMEOUT)
    # SGD's autocomplete matches loosely ("act1" also returns ACK1, ACS1, ...);
    # keep genes whose standard or systematic name starts with the query.
    prefix = query.strip().upper()
    out = []
    for r in json.loads(body).get('results') or []:
        href = r.get('href') or ''
        if r.get('category') != 'locus' or not href.startswith('/locus/'):
            continue
        names = [n.strip().upper() for n in (r.get('name') or '').split(' / ')]
        if prefix and not any(n.startswith(prefix) for n in names):
            continue
        sgdid = href.rsplit('/', 1)[-1]
        out.append({
            'sgdid': sgdid,
            'name': r.get('name') or sgdid,
            'organism': SGD_ORGANISM_NAME,
            'link': f"/sc/locus/{sgdid}",
        })
        if len(out) >= limit:
            break
    return out
