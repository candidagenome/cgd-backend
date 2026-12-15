"""Tests for the SGD proxy service (cgd/api/services/sgd_proxy_service.py)."""
import json
from unittest.mock import MagicMock, patch

import httpx
import pytest

from cgd.api.services import sgd_proxy_service as svc
from cgd.api.services.sgd_proxy_service import SgdProxyError


def _response(status=200, body=b'{}'):
    resp = MagicMock()
    resp.status_code = status
    resp.content = body
    return resp


@pytest.fixture(autouse=True)
def clear_cache():
    svc._cache.clear()
    yield
    svc._cache.clear()


class TestGetLocusData:
    def test_fetches_allowed_endpoint_and_caches(self):
        with patch.object(svc.httpx, 'get', return_value=_response(body=b'[{"id": 1}]')) as get:
            assert svc.get_locus_data('ACT1', 'go_details') == b'[{"id": 1}]'
            assert svc.get_locus_data('ACT1', 'go_details') == b'[{"id": 1}]'
        get.assert_called_once()
        url = get.call_args.args[0]
        assert url.endswith('/locus/ACT1/go_details')
        assert get.call_args.kwargs['headers']['User-Agent'].startswith('CGD-Backend')

    def test_locus_object_has_no_suffix(self):
        with patch.object(svc.httpx, 'get', return_value=_response(body=b'{"sgdid": "S000001855"}')) as get:
            svc.get_locus_data('S000001855')
        assert get.call_args.args[0].endswith('/locus/S000001855')

    def test_rejects_unlisted_endpoint(self):
        with patch.object(svc.httpx, 'get') as get:
            with pytest.raises(SgdProxyError) as exc:
                svc.get_locus_data('ACT1', 'curate')
        assert exc.value.status_code == 404
        get.assert_not_called()

    @pytest.mark.parametrize('identifier', ['', '../admin', 'ACT1/go', 'a b', 'x' * 80])
    def test_rejects_invalid_identifier(self, identifier):
        with patch.object(svc.httpx, 'get') as get:
            with pytest.raises(SgdProxyError) as exc:
                svc.get_locus_data(identifier, 'go_details')
        assert exc.value.status_code == 400
        get.assert_not_called()

    @pytest.mark.parametrize('identifier', ['ACT1', 'YFL039C', 'S000001855', 'YAR062W-A', 'Q0045', '15S_RRNA'])
    def test_accepts_sgd_identifiers(self, identifier):
        assert svc.is_valid_identifier(identifier)

    def test_404_is_not_found(self):
        with patch.object(svc.httpx, 'get', return_value=_response(status=404)):
            with pytest.raises(SgdProxyError) as exc:
                svc.get_locus_data('NOPE1', 'go_details')
        assert exc.value.status_code == 404

    @pytest.mark.parametrize('body', [b'', b'null', b'  '])
    def test_empty_body_is_not_found(self, body):
        with patch.object(svc.httpx, 'get', return_value=_response(body=body)):
            with pytest.raises(SgdProxyError) as exc:
                svc.get_locus_data('NOPE1')
        assert exc.value.status_code == 404

    def test_upstream_error_is_bad_gateway_and_not_cached(self):
        with patch.object(svc.httpx, 'get', return_value=_response(status=500)) as get:
            for _ in range(2):
                with pytest.raises(SgdProxyError) as exc:
                    svc.get_locus_data('ACT1', 'go_details')
                assert exc.value.status_code == 502
                assert exc.value.upstream_status == 500
        assert get.call_count == 2

    def test_network_error_is_bad_gateway(self):
        with patch.object(svc.httpx, 'get', side_effect=httpx.ConnectError('down')):
            with pytest.raises(SgdProxyError) as exc:
                svc.get_locus_data('ACT1', 'go_details')
        assert exc.value.status_code == 502

    @pytest.mark.parametrize('failure', [
        {'side_effect': httpx.ConnectError('down')},
        {'return_value': _response(status=503)},
    ])
    def test_serves_expired_copy_when_sgd_fails(self, failure):
        with patch.object(svc.time, 'monotonic', return_value=1000.0), \
                patch.object(svc.httpx, 'get', return_value=_response(body=b'[{"id": 1}]')):
            svc.get_locus_data('ACT1', 'go_details')
        later = 1000.0 + svc.CACHE_TTL_SECONDS + 1
        with patch.object(svc.time, 'monotonic', return_value=later), \
                patch.object(svc.httpx, 'get', **failure) as get:
            assert svc.get_locus_data('ACT1', 'go_details') == b'[{"id": 1}]'
        get.assert_called_once()

    def test_refreshes_expired_copy_when_sgd_answers(self):
        with patch.object(svc.time, 'monotonic', return_value=1000.0), \
                patch.object(svc.httpx, 'get', return_value=_response(body=b'"old"')):
            svc.get_locus_data('ACT1', 'go_details')
        later = 1000.0 + svc.CACHE_TTL_SECONDS + 1
        with patch.object(svc.time, 'monotonic', return_value=later), \
                patch.object(svc.httpx, 'get', return_value=_response(body=b'"new"')):
            assert svc.get_locus_data('ACT1', 'go_details') == b'"new"'
            assert svc.get_locus_data('ACT1', 'go_details') == b'"new"'


class TestExpression:
    def test_resolves_name_to_sgdid_then_reads_s3(self):
        calls = []

        def fake_get(url, **kwargs):
            calls.append(url)
            if url.endswith('/locus/ACT1'):
                return _response(body=json.dumps({'sgdid': 'S000001855'}).encode())
            return _response(body=b'{"datasets": []}')

        with patch.object(svc.httpx, 'get', side_effect=fake_get):
            assert svc.get_expression_data('ACT1', 'coexpression') == b'{"datasets": []}'
        assert calls[-1] == f"{svc.SGD_EXPRESSION_S3_URL}/coexpression/S000001855.json"

    def test_sgdid_skips_locus_lookup(self):
        with patch.object(svc.httpx, 'get', return_value=_response(body=b'{}')) as get:
            svc.get_expression_data('S000001855')
        get.assert_called_once()
        assert get.call_args.args[0] == f"{svc.SGD_EXPRESSION_S3_URL}/S000001855.json"

    def test_missing_s3_key_is_not_found(self):
        # S3 answers a missing key with 403 when listing is not allowed.
        with patch.object(svc.httpx, 'get', return_value=_response(status=403)):
            with pytest.raises(SgdProxyError) as exc:
                svc.get_expression_data('S000001855')
        assert exc.value.status_code == 404

    def test_rejects_unknown_kind(self):
        with pytest.raises(SgdProxyError) as exc:
            svc.get_expression_data('ACT1', 'raw')
        assert exc.value.status_code == 404


class TestSearch:
    def test_search_maps_locus_hits(self):
        body = {
            'total': {'value': 2, 'relation': 'eq'},
            'results': [
                {'name': 'ACT1 / YFL039C', 'href': '/locus/S000001855', 'description': 'Actin'},
                {'name': 'YAL066W', 'href': '/locus/S000000062', 'description': 'Dubious'},
                {'name': 'Some paper', 'href': '/reference/S000073427'},
            ],
        }
        with patch.object(svc.httpx, 'get', return_value=_response(body=json.dumps(body).encode())) as get:
            out = svc.search_loci('actin', limit=5)
        assert get.call_args.kwargs['params'] == {'q': 'actin', 'category': 'locus', 'limit': 5, 'offset': 0}
        assert out['total'] == 2
        assert [r['sgdid'] for r in out['results']] == ['S000001855', 'S000000062']
        act1 = out['results'][0]
        assert act1['gene_name'] == 'ACT1'
        assert act1['systematic_name'] == 'YFL039C'
        assert act1['link'] == '/sc/locus/S000001855'
        assert act1['organism'] == svc.SGD_ORGANISM_NAME
        dubious = out['results'][1]
        assert dubious['gene_name'] is None
        assert dubious['systematic_name'] == 'YAL066W'

    def test_autocomplete_keeps_only_genes(self):
        body = {'results': [
            {'name': 'ACT1 / YFL039C', 'href': '/locus/S000001855', 'category': 'locus'},
            {'name': 'actin filament', 'href': '/go/GO:0005884', 'category': 'go'},
            {'name': 'ACK1 / YDL203C', 'href': '/locus/S000002362', 'category': 'locus'},
        ]}
        with patch.object(svc.httpx, 'get', return_value=_response(body=json.dumps(body).encode())):
            out = svc.autocomplete_loci('act', limit=1)
        assert out == [{
            'sgdid': 'S000001855', 'name': 'ACT1 / YFL039C',
            'organism': svc.SGD_ORGANISM_NAME, 'link': '/sc/locus/S000001855',
        }]

    def test_autocomplete_drops_loose_matches(self):
        body = {'results': [
            {'name': 'ACT1 / YFL039C', 'href': '/locus/S000001855', 'category': 'locus'},
            {'name': 'ACK1 / YDL203C', 'href': '/locus/S000002362', 'category': 'locus'},
            {'name': 'YFL032W', 'href': '/locus/S000001862', 'category': 'locus'},
        ]}
        with patch.object(svc.httpx, 'get', return_value=_response(body=json.dumps(body).encode())):
            assert [r['sgdid'] for r in svc.autocomplete_loci('act1')] == ['S000001855']
        svc._cache.clear()
        with patch.object(svc.httpx, 'get', return_value=_response(body=json.dumps(body).encode())):
            # systematic-name prefixes match too
            assert [r['sgdid'] for r in svc.autocomplete_loci('yfl03')] == ['S000001855', 'S000001862']


class TestByteLRUCache:
    def test_evicts_oldest_when_over_budget(self):
        cache = svc._ByteLRUCache(max_bytes=40, ttl=60)
        cache.put('a', b'x' * 10)
        cache.put('b', b'x' * 10)
        cache.get('a')  # a becomes most recent
        cache.put('c', b'x' * 10)
        cache.put('d', b'x' * 10)
        cache.put('e', b'x' * 10)
        assert cache.get('b') is None
        assert cache.get('a') is not None

    def test_skips_oversized_items(self):
        cache = svc._ByteLRUCache(max_bytes=40, ttl=60)
        cache.put('big', b'x' * 20)
        assert cache.get('big') is None

    def test_expires_by_age(self):
        cache = svc._ByteLRUCache(max_bytes=100, ttl=10)
        with patch.object(svc.time, 'monotonic', return_value=1000.0):
            cache.put('k', b'v')
        with patch.object(svc.time, 'monotonic', return_value=1011.0):
            assert cache.get('k') is None
            assert cache.get('k', allow_stale=True) == b'v'
