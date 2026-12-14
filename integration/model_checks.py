"""D6 and interrupted migrations on the disposable model-upgrade cluster."""

import json
from secrets import token_hex
from typing import Final
from unittest.mock import patch

import httpx2
import psycopg
from psycopg import sql

from adapter.instance import Detail
from adapter.job_runner import run_one
from adapter.model_update import NacosConfigs


_TENANTS: Final = ('public', 'second')
# The pinned Nacos 3.3.1 image limits the URL-encoded POST form before maxContent.
_FORM_LIMIT: Final = 2 * 1024 * 1024


def _check_publications(client: httpx2.Client, store: NacosConfigs, target: tuple[str, str]) -> None:
    category, tenant = target
    native = tenant == 'public'
    key = f'{category}-publish-{tenant}'
    path = f'/instance?tenant={tenant}&category={category}&configId={key}'
    params = dict(namespaceId=tenant, groupName=category, dataId=key)
    identity = dict(category=category, configId=key)
    name = dict(type='string', value='explicit')
    note = dict(type=category, value='default')
    baseline = dict(identity, name=name, note=dict(note, value='original'))
    defaults = dict(identity, name=dict(name, value='new'), note=note)

    def publish(content: str, digest: str) -> httpx2.Response:
        headers = {'casMd5': digest}
        if native:
            return client.post(store.endpoint, data=dict(params, type='json', content=content), headers=headers)
        headers['Content-Type'] = 'application/json'
        if digest == 'NOT_EXISTS':
            return client.post(path, content=content, headers=headers)
        return client.put(path, content=content, headers=headers)

    def read() -> Detail:
        return Detail.model_validate(store.request(params))

    def save(content: str, digest: str) -> Detail:
        result = publish(content, digest)
        assert result.is_success and result.json()['data'] is True, (tenant, result.status_code)
        stored = read()
        assert stored.content == content, tenant
        return stored

    # IT-30: the same validation applies to creates and conditional updates.
    def reject_invalid(original: Detail | None) -> None:
        missing = dict(identity, name=name)
        for body in (missing, dict(defaults, note=None), dict(defaults, note=dict(note, value=None)),
                     dict(defaults, name=dict(name, value=''))):
            result = publish(json.dumps(body), original.md5 if original else 'NOT_EXISTS')
            if native:
                assert result.status_code == 200 and result.json()['data'] is False, body
            else:
                assert (result.status_code, result.json()['code']) == (409, 'REJECTED'), body
            if original:
                assert read() == original, body

    reject_invalid(None)
    original = save(json.dumps(baseline), 'NOT_EXISTS')
    reject_invalid(original)
    empty = save(json.dumps(dict(defaults, note=dict(note, value=''))), original.md5)
    explicit = save(json.dumps(defaults), empty.md5)

    # IT-32: include all form metadata and escaping. Each ASCII filler adds one byte.
    def document(value: str) -> str:
        return json.dumps(dict(defaults, note=dict(note, value=value)))

    form = dict(params, type='json', content=document(''))
    overhead = len(client.build_request('POST', store.endpoint, data=form).content)
    capacity = _FORM_LIMIT - overhead
    full = save(document('x' * capacity), explicit.md5)
    rejected = publish(document('y' * (capacity + 1)), full.md5)
    assert read() == full, tenant
    if native:
        assert rejected.status_code == 413, rejected.status_code
    else:
        outcome = rejected.status_code, rejected.json()['code']
        assert outcome == (409, 'REJECTED'), outcome


def check_models(api: str, store: NacosConfigs, db: psycopg.Connection) -> None:
    """Run after the listener exits, with both namespaces under plugin control."""
    category = 'd6' + token_hex(5)
    headers = {'Authorization': 'Bearer ' + store.token}
    with httpx2.Client(base_url=api, headers=headers, timeout=30, trust_env=False, follow_redirects=False) as client:
        def upload(route: str, text: str) -> httpx2.Response:
            return client.post('/v3/admin/' + route, files={'file': ('rules.json', text, 'application/json')})

        def detail() -> httpx2.Response:
            return client.get('/v3/admin/model/get', params={'category': category}).raise_for_status()

        assert upload('schema/add', json.dumps({category: {'pattern': '.*'}})).status_code == 201
        name = dict(type='string', value='old')
        model = dict(category=category, name=name, note=dict(type=category, value='default'))
        assert upload('model/add', json.dumps(model)).status_code == 201
        bodies = {'public': dict(model, configId=f'{category}-public'),
                  'second': dict(model, configId=f'{category}-second', name=dict(name, value='custom'))}

        def snapshot(tenant: str) -> Detail:
            item = store.request(dict(namespaceId=tenant, groupName=category, dataId=bodies[tenant]['configId']))
            return Detail.model_validate(item)

        for tenant, body in bodies.items():
            store.publish(tenant, category, body['configId'], body, 'NOT_EXISTS')
        original = snapshot('second')
        zone = dict(type='string', value='east')
        added = dict(model, zone=zone)
        pending = upload('model/update', json.dumps(added)).raise_for_status().json()['data']
        assert pending['migration'] == {'targetVersion': 2, 'status': 'PENDING', 'lastError': None}

        # NOT VALID leaves the existing row readable but blocks its next write.
        db.execute(sql.SQL('ALTER TABLE config_info ADD CONSTRAINT d6_interrupt '
                           'CHECK (group_id <> {} OR tenant_id <> {}) NOT VALID').format(
                               sql.Literal(category), sql.Literal('second')))
        try:
            run_one(db, store, writes_paused=True)
        except RuntimeError as failure:
            assert 'second' in str(failure), failure
        else:
            raise AssertionError('Second tenant failure was not surfaced')
        finally:
            db.execute('ALTER TABLE config_info DROP CONSTRAINT d6_interrupt')

        failed = detail().json()['data']['migration']
        assert failed['targetVersion'] == 2 and failed['status'] == 'FAILED' and 'second' in failed['lastError']
        completed = snapshot('public')
        assert json.loads(completed.content) == dict(bodies['public'], zone=zone)
        assert snapshot('second') == original
        assert upload('model/update', json.dumps(model)).status_code == 409
        assert run_one(db, store, writes_paused=True) is None

        with patch.object(store, 'publish', wraps=store.publish) as writes:
            assert run_one(db, store, writes_paused=True, retry_failed=True) == (category, 2)
            assert [call.args[:3] for call in writes.call_args_list] == [('second', category, bodies['second']['configId'])]
        assert snapshot('public') == completed
        assert json.loads(snapshot('second').content) == dict(bodies['second'], zone=zone)
        assert detail().json()['data']['migration'] == {'targetVersion': 2, 'status': 'SUCCEEDED', 'lastError': None}

        removed = upload('model/update', json.dumps(model)).raise_for_status().json()['data']
        assert removed['migration']['status'] == 'PENDING'
        assert run_one(db, store, writes_paused=True) == (category, 3)
        assert detail().json()['data']['migration']['status'] == 'SUCCEEDED'
        after_delete = {tenant: snapshot(tenant) for tenant in _TENANTS}
        for tenant, body in bodies.items():
            assert json.loads(after_delete[tenant].content) == body

        changed = dict(model, name=dict(name, value='new'))
        result = upload('model/update', json.dumps(changed)).raise_for_status().json()['data']
        assert result == {'category': category, 'version': 4, 'migration': None}
        assert detail().json()['data']['model'] == changed
        assert run_one(db, store, writes_paused=True) is None
        assert {tenant: snapshot(tenant) for tenant in _TENANTS} == after_delete
        print('PASS: two-tenant add, partial failure, selective retry, delete and default-only update')
        for tenant in _TENANTS:
            _check_publications(client, store, (category, tenant))
        print('PASS: IT-30/32 native and adapter field validation, explicit defaults and HTTP size boundary')
