"""IT-15 against the isolated model-upgrade cluster, including the SDK listener."""

import json
import os
from collections.abc import Mapping
from typing import Final

import httpx2
import psycopg

from adapter.job_runner import run_one
from adapter.model_update import NacosConfigs

_VM: Final = '?tenant=public&category=machine&configId=vm'
_LEGACY: Final = '?tenant=public&category=machine.history&configId=legacy'


def _verify_obsolete(client: httpx2.Client, store: NacosConfigs) -> str:
    """Migrate a separate model so the real publish plugin must reject its old body."""
    model = {'category': 'machine.history'}
    spec = {'type': 'string', 'value': 'required'}
    legacy = dict(model, configId='legacy')
    added = client.post('/v3/admin/model/add', files={'file': ('model.json', json.dumps(model), 'application/json')})
    assert added.status_code == 201
    assert client.post('/instance' + _LEGACY, json=legacy).status_code == 201
    item, = client.get('/instance/history' + _LEGACY).json()['data']['items']
    source = item['historyId']
    updated = client.post('/v3/admin/model/update', files={
        'file': ('model.json', json.dumps(dict(model, name=spec)), 'application/json')})
    assert updated.json()['data']['migration']['status'] == 'PENDING'
    with psycopg.connect(os.environ['CSC_PG_DSN'], autocommit=True) as db:
        assert run_one(db, store, writes_paused=True) == ('machine.history', 2)
    current, digest = store.read('public', 'machine', 'legacy')
    assert current == dict(legacy, name=spec)
    path = _LEGACY + '&historyId=' + source
    assert json.loads(client.get('/instance/history' + path).json()['data']['content']) == legacy
    rejected = client.post('/instance/rollback' + path, headers={'casMd5': digest})
    assert rejected.status_code == 409 and rejected.json()['code'] == 'REJECTED'
    assert store.read('public', 'machine', 'legacy') == (current, digest)
    return source


def check_history(api: str, store: NacosConfigs, limited: Mapping[str, str]) -> None:
    """Check read/write scopes and audit outcomes, leaving vm at east for UpgradeListener."""
    with httpx2.Client(base_url=api, timeout=15, trust_env=False, follow_redirects=False) as client:
        assert client.get('/instance/history' + _VM).status_code == 401
        client.headers['Authorization'] = 'Bearer ' + store.token
        assert client.get('/instance/history' + _VM.replace('public', 'second'), headers=limited).status_code == 403
        instance = '/instance' + _VM
        original = client.get(instance, headers=limited).json()['data']
        ready = dict(json.loads(original['content']), name={'type': 'string', 'value': 'ready'})
        assert client.put(instance, json=ready, headers={'casMd5': original['digest']}).json()['data'] is True
        current = client.get(instance).json()['data']
        listing = '/instance/history' + _VM
        page = client.get(listing + '&pageSize=1', headers=limited).json()['data']
        assert len(page['items']) == 1 and page['hasMore']
        items = client.get(listing, headers=limited).json()['data']['items']
        # In Nacos 3.3.1 an update archives the previous body. I and U can
        # therefore have the same MD5 but must remain distinct versions.
        item, = [row for row in items if row['operation'] == 'U']
        initial, = [row for row in items if row['operation'] == 'I']
        assert item['historyId'] != initial['historyId']
        assert item['digest'] == initial['digest'] == original['digest']
        assert 'content' not in item
        source = item['historyId']
        path = _VM + '&historyId=' + source
        detail = client.get('/instance/history' + path, headers=limited).json()['data']
        assert detail['content'] == original['content']
        assert client.get('/instance/history' + path.replace('machine', 'machine.virtual')).status_code == 404
        assert client.get(listing + '&historyId=99999999').status_code == 404
        diff = client.get('/instance/diff' + path, headers=limited).json()['data']
        assert '-' + current['content'] in diff['diff'] and '+' + original['content'] in diff['diff']
        assert diff['currentDigest'] == current['digest'] and diff['targetDigest'] == original['digest']
        rollback = '/instance/rollback' + path
        cas = {'casMd5': diff['currentDigest']}
        assert client.post(rollback, headers={**limited, **cas}).status_code == 403
        assert client.post(rollback, headers={'casMd5': original['digest']}).status_code == 409
        assert client.get(instance).json()['data'] == current
        assert client.post(rollback, headers=cas).json()['data'] == original
        assert store.read('public', 'machine', 'vm') == (json.loads(original['content']), original['digest'])
        obsolete = _verify_obsolete(client, store)
    with psycopg.connect(os.environ['CSC_PG_DSN']) as db:
        rows = db.execute('SELECT actor,category,config_id,history_id,result FROM csc_rollback_audit '
                          "WHERE tenant='public' AND attempted_at IS NOT NULL ORDER BY id").fetchall()
        assert rows == [('reader', 'machine', 'vm', int(source), 'FORBIDDEN'),
                        ('nacos', 'machine', 'vm', int(source), 'REJECTED'),
                        ('nacos', 'machine', 'vm', int(source), 'SUCCEEDED'),
                        ('nacos', 'machine.history', 'legacy', int(obsolete), 'REJECTED')]
    print('PASS: history list/detail/diff, caller scope, CAS rollback, obsolete model rejection and audit')


def rollback_ready(api: str, store: NacosConfigs) -> None:
    """After CSC_LISTENING, trigger the existing CSC_READY callback via a real rollback."""
    with httpx2.Client(base_url=api, timeout=15, trust_env=False, follow_redirects=False) as client:
        client.headers['Authorization'] = 'Bearer ' + store.token
        current = client.get('/instance' + _VM).json()['data']
        items = client.get('/instance/history' + _VM).json()['data']['items']
        ready, = [item for item in items if item['digest'] != current['digest']]
        restored = client.post('/instance/rollback' + _VM + '&historyId=' + ready['historyId'],
                               headers={'casMd5': current['digest']}).json()['data']
        assert json.loads(restored['content'])['name']['value'] == 'ready'
