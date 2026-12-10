"""Apply a validated model change to existing Nacos 3.3.1 configs."""

import argparse
import json
import os
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class NacosConfigs:
    def __init__(self, base_url, token):
        self.endpoint = base_url.rstrip('/') + '/v3/admin/cs/config'
        self.token = token

    def request(self, params, suffix='', digest=None):
        headers = {'Authorization': 'Bearer ' + self.token, 'accessToken': self.token}
        encoded = urlencode(params)
        if digest is None:
            request = Request(self.endpoint + suffix + '?' + encoded, headers=headers)
        else:
            headers['casMd5'] = digest
            request = Request(self.endpoint, data=encoded.encode(), headers=headers)
        with urlopen(request, timeout=10) as response:
            result = json.load(response)
        if result['code'] != 0:
            raise RuntimeError(f'Nacos rejected request: {result["code"]}')
        return result['data']

    def ids(self, namespace, group):
        page = 1
        while True:
            batch = self.request(dict(namespaceId=namespace, groupName=group, dataId='',
                                      search='accurate', pageNo=page, pageSize=100), '/list')
            for row in batch['pageItems']:
                yield row['dataId']
            if page >= batch['pagesAvailable']:
                return
            page += 1

    def read(self, namespace, group, key):
        item = self.request(dict(namespaceId=namespace, groupName=group, dataId=key))
        return json.loads(item['content']), item['md5']

    def publish(self, namespace, group, key, content, digest):
        ok = self.request(dict(namespaceId=namespace, groupName=group, dataId=key,
                               type='json', content=json.dumps(content, ensure_ascii=False)), digest=digest)
        if ok is not True:
            raise RuntimeError(f'Conditional publish failed for {key}; re-read before retrying')


def update_instances(store, namespace, old, new, *, apply=False, writes_paused=False):
    """Return number of changed instances. Caller must enforce the write pause externally."""
    category = old['category']
    if not namespace or not isinstance(category, str) or not category or category != new['category']:
        raise ValueError('Expected one namespace and unchanged category')
    if 'configId' in old or 'configId' in new:
        raise ValueError('Reserved model field: configId')
    for model in (old, new):
        for field, definition in model.items():
            if field != 'category' and not (isinstance(definition, dict)
                    and isinstance(definition.get('type'), str) and isinstance(definition.get('value'), str)):
                raise ValueError(f'Invalid model field: {field}')
    for field in old.keys() & new.keys() - {'category'}:
        if old[field]['type'] != new[field]['type']:
            raise ValueError(f'Changing field type is not supported: {field}')
    added = new.keys() - old.keys()
    removed = old.keys() - new.keys()
    if not added and not removed:
        return 0
    if apply and not writes_paused:
        raise ValueError('Pause and drain other writes before applying structural changes')
    group = category.split('.')[0]
    changed = 0
    for key in store.ids(namespace, group):
        body, digest = store.read(namespace, group, key)
        if body['category'] != category:
            continue
        if body.get('configId') != key:
            raise ValueError(f'Instance identity mismatch: {key}')
        updated = body.copy()
        for field in removed:
            updated.pop(field, None)
        for field in added:
            updated.setdefault(field, new[field])
        if updated == body:
            continue
        if apply:
            if not digest:
                raise ValueError(f'Missing CAS digest: {key}')
            store.publish(namespace, group, key, updated, digest)
        changed += 1
    return changed


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--base-url', required=True, help='Example: https://server/nacos')
    parser.add_argument('--namespace', required=True)
    parser.add_argument('--old', type=Path, required=True)
    parser.add_argument('--new', type=Path, required=True)
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--writes-paused', action='store_true')
    args = parser.parse_args()
    count = update_instances(NacosConfigs(args.base_url, os.environ['NACOS_ACCESS_TOKEN']),
                             args.namespace, json.loads(args.old.read_text(encoding='utf-8')),
                             json.loads(args.new.read_text(encoding='utf-8')),
                             apply=args.apply, writes_paused=args.writes_paused)
    print(f'{"Published" if args.apply else "Would publish"}: {count}')
