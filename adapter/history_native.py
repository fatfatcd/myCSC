"""Caller-scoped Nacos 3.3.1 history and config API."""

from dataclasses import dataclass
from typing import Final, TypedDict

import httpx2
from pydantic import BaseModel, Field

from .instance import _DIGEST, _ENDPOINT, Config, Detail, InstanceError, Target, _result

_HISTORY: Final = 'v3/admin/cs/history'


class Record(BaseModel, frozen=True, strict=True):
    id: str = Field(pattern=r'^[1-9][0-9]{0,18}$')
    namespaceId: str
    groupName: str
    dataId: str
    publishType: str
    opType: str


class Version(Record, frozen=True):
    content: str
    md5: str = Field(pattern=_DIGEST)
    modifyTime: int
    srcUser: str | None = None

    def summary(self) -> 'Summary':
        return Summary(historyId=self.id, digest=self.md5, modifiedAt=self.modifyTime,
                       actor=self.srcUser, operation=self.opType.strip())


class Page(BaseModel, frozen=True, strict=True):
    pageItems: list[Record]
    pagesAvailable: int
    pageNumber: int


class Result(BaseModel, frozen=True, strict=True):
    code: int
    data: Page | Version | str | None = None


class Summary(TypedDict):
    historyId: str
    digest: str
    modifiedAt: int
    actor: str | None
    operation: str


class Listing(TypedDict):
    page: int
    pageSize: int
    hasMore: bool
    items: list[Summary]


@dataclass(frozen=True, slots=True)
class History:
    target: Target
    client: httpx2.Client

    @property
    def params(self) -> dict[str, str]:
        return {'namespaceId': self.target.tenant, 'groupName': self.target.category.partition('.')[0],
                'dataId': self.target.config_id}

    def _get(self, suffix: str, **params: str) -> Page | Version:
        failure = InstanceError(503, 'UNAVAILABLE', 'Cannot read history')
        try:
            response = self.client.get(_HISTORY + suffix, params={**self.params, **params})
            status = response.status_code
            if status in (401, 403):
                raise InstanceError(status, 'FORBIDDEN' if status == 403 else 'UNAUTHENTICATED', 'Access denied')
            result = Result.model_validate_json(response.content)
        except (httpx2.HTTPError, ValueError) as exc:
            raise failure from exc
        if result.code in (401, 403):
            raise InstanceError(result.code, 'FORBIDDEN' if result.code == 403 else 'UNAUTHENTICATED', 'Access denied')
        # 3.3.1 returns 400/20002 when the requested nid has no row.
        if not suffix and ((status == 400 and result.code == 20002) or result.code == 20004):
            raise InstanceError(404, 'NOT_FOUND', 'History version not found')
        if status != 200 or result.code != 0 or not isinstance(result.data, (Page, Version)):
            raise failure
        return result.data

    def _in_scope(self, record: Record) -> bool:
        return (record.namespaceId == self.target.tenant and record.groupName == self.params['groupName']
                and record.dataId == self.target.config_id and record.publishType == 'formal')

    def version(self, history_id: str) -> Version:
        row = self._get('', nid=history_id)
        if not isinstance(row, Version):
            raise InstanceError(503, 'UNAVAILABLE', 'Invalid history response')
        if row.id != history_id or not self._in_scope(row) or not self.target.matches(row.content):
            raise InstanceError(404, 'NOT_FOUND', 'History version not found')
        return row

    def listing(self, page: int, size: int) -> Listing:
        """Retain native pagination; an ID reused across categories can yield sparse pages."""
        batch = self._get('/list', pageNo=str(page), pageSize=str(size))
        if not isinstance(batch, Page) or len(batch.pageItems) > size:
            raise InstanceError(503, 'UNAVAILABLE', 'Invalid history page')
        items: list[Summary] = []
        for entry in batch.pageItems:
            if self._in_scope(entry):
                try:
                    items.append(self.version(entry.id).summary())
                except InstanceError as exc:
                    if exc.status != 404:
                        raise
        return Listing(items=items, page=page, pageSize=size, hasMore=page < batch.pagesAvailable)

    def current(self) -> Config:
        detail = _result(self.client.get(_ENDPOINT, params=self.params))
        if not isinstance(detail, Detail) or not self.target.matches(detail.content):
            raise InstanceError(404, 'NOT_FOUND', 'Instance not found')
        return Config(content=detail.content, digest=detail.md5)

    def rollback(self, history_id: str, digest: str) -> Config:
        """Never refresh the caller's precondition or retry an ambiguous publish."""
        version = self.version(history_id)
        if self.current()['digest'] != digest:
            raise InstanceError(409, 'REJECTED', 'Current digest has changed')
        if version.opType.strip() not in ('I', 'U'):
            raise InstanceError(409, 'REJECTED', 'Expected a published version')
        unknown = InstanceError(503, 'UNKNOWN', 'Read back before retrying rollback')
        try:
            # The same native publish path as /instance runs the current model plugin.
            _result(self.client.post(_ENDPOINT, data=dict(self.params, type='json', content=version.content),
                                     headers={'casMd5': digest}))
        except (httpx2.HTTPError, ValueError) as exc:
            raise unknown from exc
        try:
            restored = self.current()
        except (InstanceError, httpx2.HTTPError, ValueError, RecursionError) as exc:
            raise unknown from exc
        if restored['content'] != version.content or restored['digest'] != version.md5:
            raise unknown
        return restored
