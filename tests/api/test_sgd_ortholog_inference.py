"""Tests for locus_service._sgd_ortholog_for (S. cerevisiae ortholog for CGD's SGD pages)."""
from types import SimpleNamespace
from unittest.mock import MagicMock

from cgd.api.services.locus_service import _sgd_ortholog_for


def _ext(source, dbxref_id, description=None):
    return SimpleNamespace(source=source, dbxref_id=dbxref_id, description=description)


def _orth(feature_name, organism_name):
    return SimpleNamespace(feature_name=feature_name, organism_name=organism_name)


def _db_returning(rows):
    db = MagicMock()
    query = db.query.return_value
    query.join.return_value = query
    query.filter.return_value = query
    query.all.return_value = rows
    return db


def test_direct_sgd_dbxref_wins_without_query():
    db = _db_returning([])
    out = _sgd_ortholog_for(db, [_ext('POMBASE', 'SPBC32H8.12c'), _ext('SGD', 'S000001855', 'ACT1')], [], {1})
    assert out.sgdid == 'S000001855'
    assert out.gene_name == 'ACT1'
    assert out.inferred_from is None
    db.query.assert_not_called()


def test_inferred_from_candida_ortholog_prefers_albicans():
    rows = [
        SimpleNamespace(feature_name='CAGL0K12694g', dbxref_id='S000001855', description='ACT1'),
        SimpleNamespace(feature_name='C1_13700W_A', dbxref_id='S000001855', description='ACT1'),
    ]
    orthologs = [_orth('CAGL0K12694g', 'Candida glabrata CBS138'), _orth('C1_13700W_A', 'Candida albicans SC5314')]
    out = _sgd_ortholog_for(_db_returning(rows), [], orthologs, {10, 11})
    assert out.sgdid == 'S000001855'
    assert out.inferred_from == 'C1_13700W_A'


def test_inferred_falls_back_to_ortholog_order():
    rows = [
        SimpleNamespace(feature_name='CPAR2_201570', dbxref_id='S000003607', description='ARG2'),
        SimpleNamespace(feature_name='B9J08_000486', dbxref_id='S000003607', description='ARG2'),
    ]
    orthologs = [_orth('B9J08_000486', 'Candida auris B8441'), _orth('CPAR2_201570', 'Candida parapsilosis CDC317')]
    out = _sgd_ortholog_for(_db_returning(rows), [], orthologs, {1, 2})
    assert out.inferred_from == 'B9J08_000486'


def test_none_without_orthologs_or_sgd_links():
    assert _sgd_ortholog_for(_db_returning([]), [], [], set()) is None
    assert _sgd_ortholog_for(_db_returning([]), [], [_orth('X', 'Candida auris B8441')], {1}) is None
