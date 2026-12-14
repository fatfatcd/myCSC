"""Exercise the instance API against the isolated model-upgrade cluster."""

import json
from collections.abc import Mapping

import httpx2

from adapter.model_update import NacosConfigs


def check_instances(api: str, store: NacosConfigs, reader: Mapping[str, str]) -> None:
    """Use a separate instance, leaving the upgrade and listener fixtures intact."""
    path = '/instance?tenant=public&category=machine.virtual&configId=vm003'
    wrong = path.replace('machine.virtual', 'machine')
    original = {'category': 'machine.virtual', 'configId': 'vm003', 'name': {'type': 'string', 'value': 'east'}}
    changed = {**original, 'name': {'type': 'string', 'value': 'west'}}
    invalid = {**original, 'name': {'type': 'string', 'value': ''}}
    with httpx2.Client(base_url=api, timeout=10, trust_env=False, follow_redirects=False) as client:
        assert client.get(path).status_code == 401
        client.headers['Authorization'] = 'Bearer ' + store.token
        assert client.get(path.replace('public', 'other')).status_code == 403
        assert client.post(path, json=original, headers=reader).status_code == 403
        assert client.post(path, json=invalid).json()['code'] == 'REJECTED'
        assert client.get(path).status_code == 404

        created = client.post(path, json=original)
        assert created.status_code == 201 and created.json()['data'] is True
        assert client.post(path, json=changed).json()['code'] == 'REJECTED'
        detail = client.get(path, headers=reader).json()['data']
        native, digest = store.read('public', 'machine', 'vm003')
        assert json.loads(detail['content']) == native == original
        assert detail['digest'] == digest
        assert client.get(wrong).status_code == 404
        cas = {'casMd5': digest}
        assert client.put(path, json=changed).status_code == 400
        assert client.put(path, json=changed, headers={**reader, **cas}).status_code == 403
        assert client.put(path, json=invalid, headers=cas).json()['code'] == 'REJECTED'
        assert store.read('public', 'machine', 'vm003') == (original, digest)
        assert client.put(path, json=changed, headers=cas).json()['data'] is True
        assert client.put(path, json=original, headers=cas).json()['code'] == 'REJECTED'

        assert client.delete(wrong).status_code == 404
        assert client.delete(path, headers=reader).status_code == 403
        assert store.read('public', 'machine', 'vm003')[0] == changed
        assert client.delete(path).json()['data'] is True
        assert client.get(path).status_code == 404
        assert client.delete(path).json()['data'] is True
    print('PASS: adapter instance CRUD, RBAC, plugin rejection, CAS, identity and idempotent delete')
