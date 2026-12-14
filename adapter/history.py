"""Instance history and conditional rollback."""

import os
import re
from collections.abc import Iterator
from contextlib import contextmanager
from difflib import unified_diff
from typing import TypedDict

import httpx2
import psycopg
from pydantic import Field, ValidationError
from werkzeug.wrappers import Request

from .history_native import History, Listing, Summary
from .instance import _DIGEST, Config, InstanceError, Target, _client


class Selection(Target):
    history_id: str = Field(alias='historyId', pattern=r'^[1-9][0-9]{0,18}$')


class PageRequest(Target):
    page: str = Field(default='1', pattern=r'^[1-9][0-9]{0,8}$')
    size: str = Field(default='20', alias='pageSize', pattern=r'^[1-9][0-9]{0,2}$')


class Detail(Summary):
    content: str


class Diff(TypedDict):
    historyId: str
    currentDigest: str
    targetDigest: str
    diff: str


@contextmanager
def _audit(target: Selection, actor: str) -> Iterator[None]:
    """Persist intent before contacting Nacos; never store request bodies or errors."""
    dsn = os.getenv('CSC_PG_DSN')
    if not dsn:
        raise InstanceError(503, 'UNAVAILABLE', 'Audit unavailable')
    started = False
    try:
        with psycopg.connect(dsn, connect_timeout=5, autocommit=True) as conn:
            row = conn.execute('INSERT INTO csc_rollback_audit(actor,tenant,category,config_id,history_id) '
                               'VALUES (%s,%s,%s,%s,%s) RETURNING id',
                               (actor, target.tenant, target.category, target.config_id, int(target.history_id))).fetchone()
            if not row:
                raise InstanceError(503, 'UNAVAILABLE', 'Audit unavailable')
            started = True
            result = 'UNKNOWN'
            try:
                yield
                result = 'SUCCEEDED'
            except InstanceError as exc:
                result = exc.code
                raise
            finally:
                conn.execute('UPDATE csc_rollback_audit SET result=%s WHERE id=%s', (result, row[0]))
    except psycopg.Error as exc:
        if started:
            raise InstanceError(503, 'UNKNOWN', 'Audit incomplete; read back before retrying') from exc
        raise InstanceError(503, 'UNAVAILABLE', 'Audit unavailable') from exc


def handle_history(req: Request, token: str, actor: str) -> Listing | Detail | Diff | Config:
    """Read a native page or version, compare with current, or republish via CAS."""
    invalid = InstanceError(400, 'INVALID_ARGUMENT', 'Invalid history request')
    if any(len(values) != 1 for _, values in req.args.lists()):
        raise invalid
    args = req.args.to_dict()
    listing = req.path == '/instance/history' and 'historyId' not in args
    try:
        target = PageRequest.model_validate(args) if listing else Selection.model_validate(args)
    except ValidationError as exc:
        raise invalid from exc
    if target.tenant not in {v.strip() for v in os.getenv('CSC_MANAGED_TENANTS', '').split(',')}:
        raise InstanceError(403, 'FORBIDDEN', 'Tenant not managed')
    try:
        with _client(token) as client:
            history = History(target, client)
            if isinstance(target, PageRequest):
                page, size = int(target.page), int(target.size)
                if size > 100 or page * size >= 2**31:
                    raise invalid
                return history.listing(page, size)
            if int(target.history_id) >= 2**63:
                raise invalid
            if req.path == '/instance/rollback':
                digest = req.headers.get('casMd5', '')
                if req.method != 'POST' or not re.fullmatch(_DIGEST, digest) or req.get_data():
                    raise invalid
                with _audit(target, actor):
                    return history.rollback(target.history_id, digest.lower())
            version = history.version(target.history_id)
            if req.path == '/instance/history':
                return Detail(**version.summary(), content=version.content)
            current = history.current()
            lines = unified_diff(current['content'].splitlines(keepends=True), version.content.splitlines(keepends=True),
                                 fromfile='current', tofile=version.id)
            return Diff(historyId=version.id, currentDigest=current['digest'], targetDigest=version.md5,
                        diff=''.join(line if line.endswith('\n') else line + '\n\\ No newline at end of file\n'
                                     for line in lines))
    except (httpx2.HTTPError, httpx2.InvalidURL, ValueError, RecursionError) as exc:
        raise InstanceError(503, 'UNAVAILABLE', 'Cannot read history') from exc
