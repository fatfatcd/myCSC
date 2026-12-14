"""Additional scenarios for the disposable SDK cluster only."""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Thread
from typing import TYPE_CHECKING

import httpx2
import psycopg
from werkzeug.serving import make_server
from werkzeug.wrappers import Request, Response

from adapter.job_runner import run_one
from adapter.model_update import NacosConfigs
from integration.model_upgrade import Quiet, application

if TYPE_CHECKING:
    from wsgiref.types import StartResponse, WSGIEnvironment


@contextmanager
def discovery_gate(directory: Path) -> Iterator[str]:
    """Keep the same adapter address across failure and recovery."""
    def gated(env: WSGIEnvironment, start: StartResponse) -> Iterable[bytes]:
        if (directory / 'outage').exists():
            return Response('{}', status=503, mimetype='application/json')(env, start)
        return application(env, start)

    with make_server('127.0.0.1', 0, gated, request_handler=Quiet) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            worker.join()


@contextmanager
def lose_publish_response(base: str) -> Iterator[str]:
    """Forward to the isolated Nacos, then discard the successful publish response."""
    writes: list[bool] = []
    with httpx2.Client(base_url=base, timeout=10, trust_env=False) as upstream:
        @Request.application
        def forward(req: Request) -> Response:
            path = req.path.removeprefix('/nacos/')
            if path not in ('v3/auth/user/login', 'v3/admin/cs/config'):
                return Response(status=404)
            headers = {key: value for key, value in req.headers if key.lower() in
                       ('authorization', 'accesstoken', 'casmd5', 'content-type')}
            result = upstream.request(req.method, path, params=req.args, headers=headers, content=req.get_data())
            if req.method == 'POST' and path == 'v3/admin/cs/config':
                writes.append(result.status_code == 200 and result.json()['data'] is True)
                return Response(status=502)
            return Response(result.content, status=result.status_code, mimetype='application/json')

        with make_server('127.0.0.1', 0, forward, request_handler=Quiet) as server:
            worker = Thread(target=server.serve_forever)
            worker.start()
            try:
                yield f'http://127.0.0.1:{server.server_port}/nacos'
            finally:
                server.shutdown()
                worker.join()
    assert writes == [True, True], 'Expected one successful write per SDK, without replay'


def prepare(base: str, api: str, password: str) -> NacosConfigs:
    """Leave the last ten items on the old schema while both subscribers start."""
    field = {'type': 'port', 'value': '443'}
    model = {'category': 'machine', 'port': field, 'zone': field}
    with httpx2.Client(base_url=api, timeout=10, trust_env=False) as adapter:
        login = adapter.post('/v3/auth/login', data={'username': 'nacos', 'password': password})
        token = login.raise_for_status().json()['data']['accessToken']
        adapter.headers['Authorization'] = 'Bearer ' + token
        for route, schema in [('schema/add', {'text': {'pattern': '.*'}}),
                              ('model/add', {'category': 'large', 'note': {'type': 'text', 'value': ''}})]:
            assert adapter.post('/v3/admin/' + route, files={'file': ('rules.json', json.dumps(schema))}).status_code == 201
        store = NacosConfigs(base, token)
        for i in range(15):
            key = f'vm{i:02}'
            body = {'category': 'machine', 'configId': key, 'port': field}
            store.publish('public', 'machine', key, body, 'NOT_EXISTS')
        response = adapter.post('/v3/admin/model/update', files={'file': ('model.json', json.dumps(model))})
        assert response.raise_for_status().json()['data']['migration']['status'] == 'PENDING'
        for i in range(5):
            key = f'vm{i:02}'
            current, digest = store.read('public', 'machine', key)
            store.publish('public', 'machine', key, dict(current, zone=field), digest)
    return store


def resume(store: NacosConfigs) -> None:
    with psycopg.connect(os.environ['CSC_PG_DSN'], autocommit=True) as conn:
        assert run_one(conn, store, writes_paused=True) == ('machine', 2)
        assert conn.execute("SELECT status FROM csc_model_job WHERE category='machine' AND version=2").fetchone() == ('SUCCEEDED',)
    for i in range(15):
        current, _ = store.read('public', 'machine', f'vm{i:02}')
        assert current['zone'] == {'type': 'port', 'value': '443'}
