"""Single-instance HTTP facade. Only Nacos authorizes and persists changes."""

import os
import re
import socket
from dataclasses import dataclass
from typing import Final, TypedDict
from urllib.parse import urlsplit

import httpx2
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from werkzeug.wrappers import Request

from .rules import parse_upload

_DIGEST: Final = r'^[0-9a-fA-F]{32}$'
_ENDPOINT: Final = 'v3/admin/cs/config'


@dataclass(slots=True)
class InstanceError(Exception):
    status: int
    code: str
    message: str

    def __str__(self) -> str:
        return self.message


class Target(BaseModel):
    model_config = ConfigDict(frozen=True, strict=True, extra='forbid')
    tenant: str = Field(pattern=r'^[^\s*]+$')
    category: str = Field(pattern=r'^[^.\s*]+(\.[^.\s*]+)*$')
    config_id: str = Field(alias='configId', pattern=r'^[^\s*]+$')

    def matches(self, content: str) -> bool:
        """Compare only identity; a legacy instance may no longer match its model."""
        body = parse_upload(content)
        return body.get('category') == self.category and body.get('configId') == self.config_id


class Detail(BaseModel, frozen=True, strict=True):
    content: str
    md5: str = Field(pattern=_DIGEST)


class Result(BaseModel, frozen=True, strict=True):
    code: int
    # Nacos 3.3.1 returns a string in data on errors, including code 20004.
    data: Detail | bool | str | None = None


class Config(TypedDict):
    content: str
    digest: str


def _client(token: str) -> httpx2.Client:
    """Send credentials only to the configured endpoint, never to a redirect."""
    base = os.getenv('NACOS_BASE_URL', '').rstrip('/')
    url = urlsplit(base)
    local = url.scheme == 'http' and url.hostname in ('127.0.0.1', '::1')
    if (not url.hostname or url.username is not None or url.query or url.fragment
            or (url.scheme != 'https' and not local)):
        raise InstanceError(503, 'UNAVAILABLE', 'Invalid Nacos endpoint')
    transport = httpx2.HTTPTransport(
        http2=True, trust_env=False, retries=0,
        limits=httpx2.Limits(max_connections=2, max_keepalive_connections=1, keepalive_expiry=5),
        socket_options=[(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)],
    )
    return httpx2.Client(base_url=base + '/', transport=transport, trust_env=False, follow_redirects=False,
                         headers={'Authorization': 'Bearer ' + token},
                         timeout=httpx2.Timeout(connect=5, read=10, write=10, pool=5))


def _result(response: httpx2.Response) -> Detail | bool | None:
    """Only Nacos code 20004 on a read confirms absence, never HTTP 404 alone."""
    reading = response.request.method == 'GET'
    failure = (InstanceError(503, 'UNAVAILABLE', 'Cannot read configuration') if reading else
               InstanceError(503, 'UNKNOWN', 'Write outcome unknown; read back before retrying'))
    status = response.status_code
    if status in (401, 403):
        raise InstanceError(status, 'UNAUTHENTICATED' if status == 401 else 'FORBIDDEN', 'Access denied')
    if status == 413 and response.request.method == 'POST':
        raise InstanceError(409, 'REJECTED', 'Configuration exceeds the server request limit')
    if status != 200 and not (reading and status == 404):
        raise failure
    try:
        result = Result.model_validate_json(response.content)
    except ValidationError as exc:
        raise failure from exc
    if result.code in (401, 403):
        raise InstanceError(result.code, 'UNAUTHENTICATED' if result.code == 401 else 'FORBIDDEN', 'Access denied')
    if reading and result.code == 20004:
        return None
    if not reading and result.data is False:
        raise InstanceError(409, 'REJECTED', 'Nacos rejected the operation')
    if status != 200 or result.code != 0:
        raise failure
    if reading and isinstance(result.data, Detail):
        return result.data
    if not reading and result.data is True:
        return True
    raise failure


def handle_instance(req: Request, token: str) -> Config | bool:
    """Forward one validated operation, preserving the exact JSON text and caller."""
    if any(len(values) != 1 for _, values in req.args.lists()):
        raise InstanceError(400, 'INVALID_ARGUMENT', 'Duplicate query parameter')
    target = Target.model_validate(req.args.to_dict())
    if target.tenant not in {v.strip() for v in os.getenv('CSC_MANAGED_TENANTS', '').split(',')}:
        raise PermissionError
    params = {'namespaceId': target.tenant, 'groupName': target.category.partition('.')[0], 'dataId': target.config_id}
    publishing = req.method in ('POST', 'PUT')
    digest = 'NOT_EXISTS'
    if req.method == 'PUT':
        digest = req.headers.get('casMd5', '')
        if not re.fullmatch(_DIGEST, digest):
            raise InstanceError(400, 'INVALID_ARGUMENT', 'Expected previous MD5')
    if publishing:
        content = req.get_data().decode('utf-8')
        if req.mimetype != 'application/json' or not target.matches(content):
            raise InstanceError(400, 'INVALID_ARGUMENT', 'Expected JSON for the requested instance')
        params.update(type='json', content=content)

    writing = publishing
    try:
        with _client(token) as client:
            if publishing:
                return _result(client.post(_ENDPOINT, data=params, headers={'casMd5': digest})) is True
            detail = _result(client.get(_ENDPOINT, params=params))
            if detail is None and req.method == 'DELETE':
                return True
            if not isinstance(detail, Detail) or not target.matches(detail.content):
                raise InstanceError(404, 'NOT_FOUND', 'Instance not found')
            if req.method == 'GET':
                return Config(content=detail.content, digest=detail.md5)
            writing = True
            return _result(client.delete(_ENDPOINT, params=params)) is True
    except (httpx2.HTTPError, httpx2.InvalidURL, ValueError, RecursionError) as exc:
        if writing:
            raise InstanceError(503, 'UNKNOWN', 'Write outcome unknown; read back before retrying') from exc
        raise InstanceError(503, 'UNAVAILABLE', 'Cannot read configuration') from exc
