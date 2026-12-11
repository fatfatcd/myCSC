"""Discover managed members using the caller's Nacos read permissions."""

import http.client
import json
import os
from urllib.parse import urlencode, urlsplit


def discover(conn, token, args):
    if set(args) - {'tenant', 'selector', 'page', 'pageSize'} or any(len(v) != 1 for _, v in args.lists()):
        raise ValueError('Unexpected query parameters')
    tenant, selector = args.get('tenant', ''), args.get('selector', '')
    prefix = selector.endswith('*')
    match = selector[:-1] if prefix else selector
    if not tenant.strip() or not match.strip() or '*' in match:
        raise ValueError('Expected tenant and exact or prefix selector')
    page, size = int(args.get('page', '1')), int(args.get('pageSize', '50'))
    if page < 1 or not 1 <= size <= 200:
        raise ValueError('Invalid page')
    if tenant not in {x.strip() for x in os.getenv('CSC_MANAGED_TENANTS', '').split(',')}:
        raise PermissionError()
    categories = {r[0] for r in conn.execute('SELECT category FROM csc_model')
                  if (r[0].startswith(match) if prefix else r[0] == match)}
    url = urlsplit(os.environ.get('NACOS_BASE_URL', ''))
    if url.scheme == 'https':
        transport = http.client.HTTPSConnection
    elif url.scheme == 'http' and url.hostname in ('127.0.0.1', '::1'):
        transport = http.client.HTTPConnection
    else:
        raise RuntimeError('Invalid discovery upstream')

    def get(suffix, **params):
        client = transport(url.hostname, url.port, timeout=5)
        try:
            client.request('GET', url.path.rstrip('/') + '/v3/admin/cs/config' + suffix + '?' +
                           urlencode(dict(params, namespaceId=tenant)), headers={'Authorization':'Bearer ' + token})
            res = client.getresponse()
            if res.status == 403:
                return None
            if res.status != 200:
                raise RuntimeError('Discovery upstream unavailable')
            result = json.load(res)
            if result['code'] == 403:
                return None
            if result['code'] != 0:
                raise RuntimeError('Discovery incomplete')
            return result['data']
        except (OSError, http.client.HTTPException, KeyError, ValueError) as exc:
            raise RuntimeError('Discovery incomplete') from exc
        finally:
            client.close()

    members = set()
    for group in sorted({c.split('.')[0] for c in categories}):
        current = 1
        while True:
            batch = get('/list', groupName=group, dataId='', search='accurate', pageNo=current, pageSize=100)
            if batch is None:
                break
            for row in batch['pageItems']:
                key = row['dataId']
                detail = get('', groupName=group, dataId=key)
                if detail is None:
                    continue
                try:
                    body = json.loads(detail['content'])
                except ValueError:
                    continue
                if isinstance(body, dict) and body.get('configId') == key and body.get('category') in categories:
                    members.add((group, key, body['category']))
            if current >= batch['pagesAvailable']:
                break
            current += 1
    offset = (page-1)*size
    return {'items':[{'group':g,'dataId':k,'category':c} for g,k,c in sorted(members)[offset:offset+size]],
            'page':page,'pageSize':size,'hasMore':len(members)>offset+size}
