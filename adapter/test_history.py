"""History contract against Nacos 3.3.1-shaped HTTP responses."""

import hashlib
import os
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs

import httpx2
from werkzeug.wrappers import Request

from adapter import instance
from adapter.history import Detail, Diff, handle_history
from adapter.history_native import Listing


class HistoryTest(unittest.TestCase):
    query = 'tenant=demo&category=machine.virtual&configId=vm'
    old = '{"configId":"vm", "category":"machine.virtual","name":{"value":"east"}}'
    new = old.replace('east', 'west')
    digest = hashlib.md5(new.encode(), usedforsecurity=False).hexdigest()
    source = hashlib.md5(old.encode(), usedforsecurity=False).hexdigest()

    def __init__(self, methodName: str = 'runTest') -> None:
        super().__init__(methodName)
        self.calls: list[httpx2.Request] = []
        self.record = {'id': '42', 'namespaceId': 'demo', 'groupName': 'machine', 'dataId': 'vm',
                       'publishType': 'formal', 'modifyTime': 1700012345678, 'opType': 'U   ',
                       'srcUser': 'publisher', 'content': self.old, 'md5': self.source}
        self.published = False
        self.write_response = httpx2.Response(200, json={'code': 0, 'data': True})
        self.readback = {'content': self.old, 'md5': self.source}

    def setUp(self) -> None:
        env = patch.dict(os.environ, CSC_MANAGED_TENANTS='demo', CSC_PG_DSN='test',
                         NACOS_BASE_URL='https://example.test/nacos')
        env.start()
        self.addCleanup(env.stop)
        db = patch('psycopg.connect')
        conn = db.start().return_value.__enter__.return_value
        conn.execute.return_value.fetchone.return_value = (123,)
        self.addCleanup(db.stop)
        transport = patch('httpx2.HTTPTransport', return_value=httpx2.MockTransport(self.upstream))
        transport.start()
        self.addCleanup(transport.stop)

    def upstream(self, request: httpx2.Request) -> httpx2.Response:
        self.calls.append(request)
        self.assertEqual(request.headers['Authorization'], 'Bearer caller')
        if request.method == 'POST':
            self.published = True
            return self.write_response
        if request.url.path.endswith('/history/list'):
            summary = {k: v for k, v in self.record.items() if k != 'content'}
            data = {'pageNumber': 1, 'pagesAvailable': 2, 'pageItems': [dict(summary, md5=None)]}
        elif request.url.path.endswith('/history'):
            self.assertEqual(request.url.params.get('nid'), '42')
            data = self.record
        else:
            data = self.readback if self.published else {'content': self.new, 'md5': self.digest}
        return httpx2.Response(200, json={'code': 0, 'data': data})

    def call(self, route: str, extra: str = '&historyId=42', digest: str = digest
             ) -> Listing | Detail | Diff | instance.Config:
        req = Request.from_values(path='/instance/' + route, query_string=self.query + extra,
                                  method='POST' if route == 'rollback' else 'GET', headers={'casMd5': digest})
        return handle_history(req, 'caller', 'operator')

    def test_list_returns_metadata_for_exact_category_only(self) -> None:
        page = self.call('history', '&pageSize=1')
        assert 'items' in page
        self.assertTrue(page['hasMore'])
        item, = page['items']
        self.assertEqual((item['historyId'], item['digest']), ('42', self.source))
        self.assertNotIn('content', item)
        self.record['content'] = self.old.replace('.virtual', '')
        filtered = self.call('history', '')
        assert 'items' in filtered
        self.assertEqual(filtered['items'], [])

    def test_detail_preserves_exact_json(self) -> None:
        version = self.call('history')
        assert 'content' in version
        self.assertEqual(version['content'], self.old)

    def test_diff_exposes_current_cas_and_target(self) -> None:
        result = self.call('diff')
        assert 'diff' in result
        self.assertEqual((result['currentDigest'], result['targetDigest']), (self.digest, self.source))
        self.assertIn('-' + self.new, result['diff'])
        self.assertIn('+' + self.old, result['diff'])

    def test_rejects_bad_parameters_locally(self) -> None:
        for route, extra, digest in [('history', '&page=0', ''), ('history', '&category=machine', ''),
                                     ('diff', '', ''), ('history', '&historyId=0', ''),
                                     ('rollback', '&historyId=42', 'NOT_EXISTS'), ('rollback', '', self.digest)]:
            with self.assertRaises(instance.InstanceError) as raised:
                self.call(route, extra, digest)
            self.assertEqual(raised.exception.status, 400)
        self.assertFalse(self.calls)

    def test_wrong_resource_is_never_returned_or_published(self) -> None:
        for key, value in [('namespaceId', 'other'), ('groupName', 'other'), ('dataId', 'other'),
                           ('id', '43'), ('content', self.old.replace('.virtual', '')), ('publishType', 'gray')]:
            with patch.dict(self.record, {key: value}), self.assertRaises(instance.InstanceError) as raised:
                self.call('rollback')
            self.assertEqual(raised.exception.status, 404)
        self.assertFalse(self.published)

    def test_rollback_uses_current_cas_and_exact_source_then_reads_back(self) -> None:
        restored = self.call('rollback')
        assert 'content' in restored
        self.assertEqual((restored['digest'], restored['content']), (self.source, self.old))
        publish, = [r for r in self.calls if r.method == 'POST']
        self.assertEqual(publish.headers['casMd5'], self.digest)
        self.assertEqual(parse_qs(publish.content.decode()), {'namespaceId': ['demo'], 'groupName': ['machine'],
                         'dataId': ['vm'], 'type': ['json'], 'content': [self.old]})
        self.assertEqual(self.calls[-1].method, 'GET')

    def test_stale_cas_is_never_refreshed(self) -> None:
        with self.assertRaises(instance.InstanceError) as raised:
            self.call('rollback', digest=self.source)
        self.assertEqual(raised.exception.code, 'REJECTED')
        self.assertFalse(self.published)

    def test_unknown_or_rejected_write_is_never_retried(self) -> None:
        for status, expected in [(503, 'UNKNOWN'), (403, 'FORBIDDEN'), (200, 'REJECTED')]:
            self.calls.clear()
            self.published = False
            self.write_response = httpx2.Response(status, json={'code': 0, 'data': False})
            with self.assertRaises(instance.InstanceError) as raised:
                self.call('rollback')
            self.assertEqual(raised.exception.code, expected)
            self.assertEqual(sum(r.method == 'POST' for r in self.calls), 1)

    def test_mismatched_readback_is_unknown(self) -> None:
        self.readback = {'content': self.new, 'md5': self.digest}
        with self.assertRaises(instance.InstanceError) as raised:
            self.call('rollback')
        self.assertEqual(raised.exception.code, 'UNKNOWN')

    def test_audit_unavailable_blocks_write(self) -> None:
        with patch.dict(os.environ, CSC_PG_DSN=''), self.assertRaises(instance.InstanceError) as raised:
            self.call('rollback')
        self.assertEqual(raised.exception.status, 503)
        self.assertFalse(self.published)
