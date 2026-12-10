"""续期功能的本地集成测试（仅标准库）。

直接启动与生产相同的 http_service + desk_api 栈（端口随机），
用持久化的临时 SQLite 库和只读日志摘要桩替代两侧镜像服务，
随后完整运行 drill.renewal.renewal_workflow 的 12 请求场景与竞争证明。

运行：
    python -m unittest tests.test_renewal -v
"""
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

_RUNTIME = Path(tempfile.mkdtemp(prefix='bracket-renew-test-'))
os.environ['DB_FILE'] = str(_RUNTIME / 'desk.sqlite')

from current import bell, pool_client, schema  # noqa: E402
from current.codec import START_HASH  # noqa: E402
from current.database import connect  # noqa: E402
from current import desk_api  # noqa: E402
from current.http_service import build_server  # noqa: E402
from drill.renewal import renewal_workflow  # noqa: E402

bell.ring = lambda *_args, **_kwargs: None


def fake_witness(pool, fence=None):
    """与 pool_api.witness 同形的最小实现：摘要取自入口自己的顺序日志。"""
    db = connect()
    try:
        head = db.execute('SELECT seq,digest FROM journal ORDER BY seq DESC LIMIT 1').fetchone()
        head_seq, head_digest = (head['seq'], head['digest']) if head else (0, START_HASH)
        if fence is None:
            return {'status': 'ready', 'pool': pool, 'volume': f'vol-{pool}',
                    'head': head_seq, 'digest': head_digest}
        row = db.execute('SELECT digest FROM journal WHERE seq=?', (fence,)).fetchone()
        digest = START_HASH if fence == 0 else row['digest'] if row else None
        return {'status': 'ready' if row is not None or fence == 0 else 'behind',
                'pool': pool, 'volume': f'vol-{pool}', 'head': head_seq,
                'fence': fence, 'digest': digest}
    finally:
        db.close()


pool_client.witness = fake_witness


def http_call(origin, path, body=None, method=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(origin + '/api/' + path, data=data,
                                     headers={'Content-Type': 'application/json'}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=8) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


class RenewalWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        schema.initialize()
        cls.server = build_server(desk_api.handle, True, 0)
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.origin = f'http://127.0.0.1:{cls.port}'

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2)

    def test_full_twelve_and_race_workflow(self):
        run = 'ut' + uuid.uuid4().hex[:12]
        result = renewal_workflow(run, origin=self.origin)

        self.assertLessEqual(result['renew_latency_ms']['p95'], 200,
                             result['renew_latency_ms'])
        twelve = result['twelve_request_crossing']
        self.assertTrue(twelve['deadlines_all_distinct'])
        self.assertEqual(len(twelve['twelve_deadlines']), 12)
        self.assertEqual(twelve['switch']['origin'], 'reed')
        self.assertEqual(twelve['switch']['target'], 'mist')
        self.assertEqual(twelve['switch']['new_epoch'], 2)
        self.assertEqual(twelve['post_switch_before_original_cutoff_count'], 6)
        self.assertTrue(twelve['same_op_sequential_retries']['all_replay_same_deadline'])
        self.assertEqual(twelve['retry_content_conflict']['code'], 'renewal_conflict')
        fan = twelve['same_op_concurrent_fanout']
        self.assertEqual((fan['calls'], fan['first_commits'], fan['replays']), (12, 1, 11))
        self.assertEqual(result['cap_three_times']['over_cap_result']['code'],
                         'renewal_cap_exceeded')
        ordered = result['race_ordered_exact']
        self.assertTrue(ordered['renew_before_reclaim']['holds'])
        self.assertTrue(ordered['reclaim_before_late_renew']['holds'])
        concurrent = result['race_concurrent']
        counts = concurrent['exact_counts']
        self.assertEqual(sum(counts.values()), concurrent['rounds'])
        # 两种合法次序都必须在并发扫描中被观察到（偏移扫描覆盖边界两侧）。
        self.assertGreaterEqual(counts['renewal_effective'], 1)
        self.assertGreaterEqual(counts['reclaim_effective'], 1)
        for row in concurrent['rounds_detail']:
            self.assertIn(row['class'], ('renewal_effective', 'reclaim_effective'))

    def test_alias_fields_and_auto_idempotency(self):
        run = 'alias' + uuid.uuid4().hex[:10]
        _status, intake = http_call(self.origin, 'intake',
                                    {'sender': run, 'key': 'k', 'band': 'shelf', 'item': 'ix'})
        _status, claim = http_call(self.origin, 'claim', {'band': 'shelf', 'lease_ms': 2000})
        token = claim['lease']['token']
        # 使用别名键名 op_id 与别名时长 extension_ms。
        status, first = http_call(self.origin, 'renew',
                                  {'token': token, 'op_id': 'alias-op', 'extension_ms': 500})
        self.assertEqual(status, 200, first)
        self.assertFalse(first['replay'])
        status, retry = http_call(self.origin, 'renew',
                                  {'token': token, 'op_id': 'alias-op', 'extension_ms': 500})
        self.assertEqual(status, 200)
        self.assertTrue(retry['replay'])
        self.assertEqual(retry['deadline'], first['deadline'])
        # 不带操作键：相同内容重投收敛为同一自动操作。
        body = {'token': token, 'extend_ms': 250}
        _s, auto1 = http_call(self.origin, 'renew', body)
        _s, auto2 = http_call(self.origin, 'renew', body)
        self.assertFalse(auto1['replay'])
        self.assertTrue(auto2['replay'])
        self.assertEqual(auto1['deadline'], auto2['deadline'])
        # 未知凭据与缺少延长量给出明确错误。
        status, unknown = http_call(self.origin, 'renew',
                                    {'token': 'nope-' + 'a' * 30, 'renew_key': 'x',
                                     'extend_ms': 10})
        self.assertEqual(status, 404)
        self.assertEqual(unknown['code'], 'unknown_lease')
        status, bad = http_call(self.origin, 'renew', {'token': token, 'renew_key': 'y'})
        self.assertEqual(status, 400)
        self.assertEqual(bad['code'], 'invalid_number')
        # 清理。
        status, settled = http_call(self.origin, 'settle', {'token': token, 'outcome': 'done'})
        self.assertEqual(status, 200, settled)

    def test_path_route_and_lease_ms_alias(self):
        run = 'path' + uuid.uuid4().hex[:10]
        _s, intake = http_call(self.origin, 'intake',
                               {'sender': run, 'key': 'k', 'band': 'shoal', 'item': 'ix'})
        _s, claim = http_call(self.origin, 'claim', {'band': 'shoal', 'lease_ms': 3000})
        token = claim['lease']['token']
        # 路径式入口 /api/leases/<token>/renew，时长字段复用 claim 的 lease_ms 命名。
        status, result = http_call(self.origin, f'leases/{token}/renew',
                                   {'renew_key': 'path-op', 'lease_ms': 600})
        self.assertEqual(status, 200, result)
        self.assertFalse(result['replay'])
        self.assertEqual(result['extend_ms'], 600)
        self.assertEqual(result['previous_deadline'], claim['lease']['deadline'])
        self.assertEqual(result['deadline'], claim['lease']['deadline'] + 600)
        status, settled = http_call(self.origin, 'settle', {'token': token, 'outcome': 'done'})
        self.assertEqual(status, 200, settled)


if __name__ == '__main__':
    unittest.main(verbosity=2)
