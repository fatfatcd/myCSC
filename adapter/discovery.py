"""Discover managed members using the caller's Nacos read permissions."""

import json
import os
from typing import TypeVar

import httpx2
from pydantic import BaseModel, Field, ValidationError

from .instance import InstanceError, _client


class Candidate(BaseModel, frozen=True, strict=True):
    key: str = Field(alias='dataId', min_length=1)


class Page(BaseModel, frozen=True, strict=True):
    rows: list[Candidate] = Field(alias='pageItems')
    pages: int = Field(alias='pagesAvailable', ge=0)


class Content(BaseModel, frozen=True, strict=True):
    content: str


class Envelope(BaseModel, frozen=True, strict=True):
    code: int


Payload = TypeVar('Payload', Page, Content)


def _read(response: httpx2.Response, model: type[Payload]) -> Payload | None:
    """A denied resource is filtered; a failed scan is never an empty result."""
    code = response.status_code
    if code == 200:
        code = Envelope.model_validate_json(response.content).code
    if code == 401:
        raise InstanceError(401, 'UNAUTHENTICATED', 'Authentication required')
    if code == 403:
        return None
    if code != 0:
        raise InstanceError(503, 'UNAVAILABLE', 'Discovery incomplete')
    return model.model_validate(response.json().get('data'))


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
    members = set()
    endpoint = 'v3/admin/cs/config'
    try:
        with _client(token) as client:
            for group in sorted({c.split('.')[0] for c in categories}):
                common = {'namespaceId': tenant, 'groupName': group}
                current = 1
                while True:
                    query = dict(common, dataId='', search='accurate', pageNo=current, pageSize=100)
                    batch = _read(client.get(endpoint + '/list', params=query), Page)
                    if batch is None:
                        break
                    if not batch.rows and (current > 1 or batch.pages > 1):
                        raise InstanceError(503, 'UNAVAILABLE', 'Incomplete discovery page')
                    for row in batch.rows:
                        detail = _read(client.get(endpoint, params=dict(common, dataId=row.key)), Content)
                        if detail is None:
                            continue
                        try:
                            body = json.loads(detail.content)
                        except json.JSONDecodeError:
                            continue  # Unmanaged text in the same Nacos group.
                        if (isinstance(body, dict) and body.get('configId') == row.key
                                and isinstance(body.get('category'), str) and body['category'] in categories
                                and body['category'].partition('.')[0] == group):
                            members.add((group, row.key, body['category']))
                    if current >= batch.pages:
                        break
                    current += 1
    except (httpx2.HTTPError, httpx2.InvalidURL, ValidationError, json.JSONDecodeError, RecursionError) as exc:
        raise InstanceError(503, 'UNAVAILABLE', 'Discovery incomplete') from exc
    offset = (page-1)*size
    return {'items':[{'group':g,'dataId':k,'category':c} for g,k,c in sorted(members)[offset:offset+size]],
            'page':page,'pageSize':size,'hasMore':len(members)>offset+size}
