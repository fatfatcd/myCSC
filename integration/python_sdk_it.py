"""From repo root: python -m integration.python_sdk_it (Docker, adapter deps, python-sdk)."""
import asyncio
import base64
import json
import os
import random
import secrets
import socket
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.error import URLError
from urllib.parse import urlencode

import psycopg
from werkzeug.serving import make_server

from integration.model_upgrade import Quiet, application, docker, request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'python-sdk'))
import csc_sdk
from csc_sdk import CacheOptions, Manager, Reader, Refused


def check(condition, label):
    if not condition:
        raise AssertionError(label)
    print('PASS', label, flush=True)


async def probe(base, adapter, password, stop, restart, cache):
    def client(cls, user='reader', tenant='public', pw=password):
        return cls(base, adapter, tenant, user, pw, cache=cache)

    def fields(v):
        return {'port': {'type': 'port', 'value': v}}

    async def denied(action, label, predicate):
        try:
            await action
        except Refused as exc:
            check(predicate(exc), f'{label} ({exc})')
        else:
            raise AssertionError(label)

    def auth(e):
        return e.status in (401, 403) or e.code in (401, 403, 10001, 10002, 10003)

    cat = 'machine.virtual'
    async with client(Reader, pw='wrong') as invalid:
        await denied(invalid.list(cat), 'invalid login on first use', auth)
    async with (client(Manager, 'nacos') as a, client(Reader) as r,
                client(Manager) as restricted, client(Reader, tenant='second') as other,
                client(Manager, 'nacos') as b):
        await a.create('machine', 'parent', fields('443'))
        await a.create(cat, 'vm', fields('443'))
        await denied(b.create(cat, 'vm', fields('444')), 'duplicate create', lambda e: e.code == 'FALSE' or e.code in (400, 20005))
        check([m['dataId'] for m in (await r.list(cat))['items']] == ['vm'], 'exact category')
        p, q = await r.list('machine*', 1, 1), await r.list('machine*', 2, 1)
        check(p['hasMore'] and not q['hasMore'] and {m['dataId'] for m in p['items'] + q['items']} == {'vm','parent'}, 'prefix pagination')
        check(not (await other.list('machine*'))['items'], 'tenant-scoped list')
        await denied(other.get(cat, 'vm'), 'cross-tenant read', auth)
        original = await r.get(cat, 'vm')
        await denied(restricted.publish(cat, 'vm', fields('444'), original.digest), 'read-only publish', auth)
        await denied(restricted.remove(cat, 'vm'), 'read-only delete', auth)
        try:
            await a.remove('machine', 'vm')
        except ValueError:
            check(True, 'wrong category refused')
        else:
            raise AssertionError('wrong category delete')
        await denied(a.publish(cat, 'vm', fields('70000'), original.digest), 'model refusal', lambda e: e.code == 'FALSE')
        check(await r.get(cat, 'vm') == original, 'rejection preserved content and digest')
        events = asyncio.Queue()

        async def event(kind, id_, v=None):
            e = await asyncio.wait_for(events.get(), 20)
            check((e.kind, e.category, e.config_id) == (kind, cat, id_) and
                  (json.loads(e.value.content)['port']['value'] if e.value else None) == v, f'{kind} {id_} {v}')

        statuses = asyncio.Queue()
        native = await r.subscribe(cat, events.put, refresh=300, on_status=statuses.put_nowait)
        first = await native.get_initial_configs(10)
        check(statuses.get_nowait().state == 'READY', 'initial READY')
        check(first.source == 'SERVER' and first.state == 'READY' and len(first.configs) == 1
              and first.configs[0].content == original.content and events.empty(), 'complete initial set')
        results = await asyncio.gather(a.publish(cat, 'vm', fields('444'), original.digest),
                                       b.publish(cat, 'vm', fields('445'), original.digest), return_exceptions=True)
        check(results.count('SUCCESS') == 1 and sum(isinstance(e, Refused) for e in results) == 1,
              'two managers, one successful conditional write')
        winner = ('444', '445')[results.index('SUCCESS')]
        await event('UPSERT', 'vm', winner)
        updated = await r.get(cat, 'vm')
        check(json.loads(updated.content)['port']['value'] == winner, 'winning CAS retained')
        await denied(a.publish(cat, 'vm', fields('443'), original.digest), 'stale CAS', lambda e: e.code == 'FALSE' or e.code == 400 or e.code == 20005)
        await asyncio.to_thread(stop)
        check((await asyncio.wait_for(statuses.get(), 10)).state == 'DEGRADED', 'disconnect reported')
        async with client(Reader) as offline:
            cold = await offline.subscribe(cat, events.put)
            recovered = await cold.get_initial_configs(5)
            check(recovered.source == 'CACHE' and recovered.state == 'DEGRADED' and
                  recovered.configs[0].content == updated.content, 'new client offline startup')
        await asyncio.to_thread(restart)
        check((await asyncio.wait_for(statuses.get(), 30)).state == 'READY', 'reconciled after restart')
        await a.publish(cat, 'vm', fields('443'), updated.digest)
        await event('UPSERT', 'vm', '443')  # before next discovery tick, same handle
        await a.remove(cat, 'vm')
        await event('DELETE', 'vm')
        await native.close()
        await a.remove(cat, 'vm')
        check(await r.get(cat, 'vm') is None, 'idempotent delete')
        h = await r.subscribe(cat, events.put, refresh=.5)
        check((await h.get_initial_configs()).configs == (), 'confirmed empty initial set')
        await a.create(cat, 'new', fields('443'))
        await event('UPSERT', 'new', '443')
        await r.unsubscribe(h)
        await a.publish(cat, 'new', fields('444'), (await r.get(cat, 'new')).digest)
        await asyncio.sleep(2)
        check(events.empty(), 'unsubscribe stops events')


def main():
    check(Path(csc_sdk.__file__).resolve() == ROOT / 'python-sdk/csc_sdk.py', 'workspace Python SDK')
    image = 'registry.hub.docker.com/nacos/nacos-server:v3.3.1'
    tag = 'csc-python-' + secrets.token_hex(5)
    pw = secrets.token_urlsafe(24)
    secret = base64.b64encode(secrets.token_bytes(48)).decode()
    jar = ROOT / 'model-plugin/target/model-plugin-0.1.0.jar'
    if not jar.is_file():
        raise RuntimeError('Build model-plugin first')
    with ExitStack() as stack:
        docker('network', 'create', tag)
        stack.callback(docker, 'network', 'rm', tag)

        def start(suffix, image, flags, **env):
            name = tag + suffix
            docker('run', '-d', '--network', tag, '--name', name, *flags,
                   *(a for k in env for a in ('-e', k)), image, env=dict(os.environ, **env))
            stack.callback(docker, 'rm', '-fv', name)
            return name

        pg = start('-pg', 'registry.hub.docker.com/library/postgres:16-alpine', ['-p','127.0.0.1::5432'], POSTGRES_PASSWORD=pw)
        pgport = docker('port', pg, '5432/tcp').decode().strip().split(':')[-1]
        dsn = f'postgresql://postgres:{pw}@127.0.0.1:{pgport}/postgres'
        for _ in range(60):
            try:
                db = stack.enter_context(psycopg.connect(dsn, autocommit=True))
                break
            except psycopg.OperationalError:
                time.sleep(1)
        else:
            raise TimeoutError('Postgres readiness')
        db.execute(docker('run','--rm','--entrypoint','cat',image,'/home/nacos/conf/pg-schema.sql').decode())
        for filename in ('rules.sql','model_jobs.sql'):
            db.execute((ROOT / 'adapter' / filename).read_text())
        for _ in range(100):
            port = random.randrange(21000,44000)
            try:
                with socket.socket() as a, socket.socket() as b:
                    a.bind(('127.0.0.1',port)); b.bind(('127.0.0.1',port+1000))
                break
            except OSError:
                continue
        else:
            raise RuntimeError('No port pair')
        jdbc = f'jdbc:postgresql://{pg}:5432/postgres'
        nacos = start('-nacos', image, ['-p',f'127.0.0.1:{port}:8848','-p',f'127.0.0.1:{port+1000}:9848',
                      '-v',f'{jar}:/home/nacos/plugins/csc.jar:ro'], MODE='standalone', NACOS_AUTH_ENABLE='true',
                      NACOS_AUTH_TOKEN=secret, NACOS_AUTH_IDENTITY_KEY='it', NACOS_AUTH_IDENTITY_VALUE=secrets.token_hex(20),
                      CSC_RULES_JDBC_URL=jdbc, CSC_RULES_USER='postgres', CSC_RULES_PASSWORD=pw,
                      SPRING_DATASOURCE_PLATFORM='postgresql', MYSQL_SERVICE_USER='postgres', MYSQL_SERVICE_PASSWORD=pw,
                      JAVA_TOOL_OPTIONS=f'-Dnacos.plugin.datasource.db.url.0={jdbc} -Dnacos.plugin.datasource.db.pool.config.driver-class-name=org.postgresql.Driver -Dcsc.namespace=public -Dnacos.plugin.config-change.csc-model.enabled=true')
        base = f'http://127.0.0.1:{port}/nacos'

        def post(route, data, headers=None):
            return request(base + '/v3/auth/' + route, urlencode(data).encode(), headers)

        def ready(route, data):
            for _ in range(100):
                try:
                    return post(route, data)
                except (URLError, ConnectionError):
                    time.sleep(1)
            raise TimeoutError('Nacos readiness')

        def stop():
            docker('stop', '-t', '2', nacos)

        def restart():
            docker('start', nacos)
            ready('user/login', dict(username='reader', password=pw))

        ready('user/admin', dict(password=pw))
        headers = {'Authorization': 'Bearer ' + post('user/login', dict(username='nacos',password=pw))['accessToken']}
        for route, data in [('user', dict(username='reader',password=pw)), ('role', dict(username='reader',role='read')),
                            ('permission', dict(role='read',resource='public:machine:config/*',action='r'))]:
            check(post(route, data, headers)['code'] == 0, 'setup ' + route)
        stack.enter_context(patch.dict(os.environ, CSC_PG_DSN=dsn, NACOS_BASE_URL=base, CSC_NACOS_TOKEN_SECRET=secret, CSC_MANAGED_TENANTS='public,second'))
        server = make_server('127.0.0.1', 0, application, request_handler=Quiet)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        stack.callback(server.server_close); stack.callback(thread.join); stack.callback(server.shutdown)
        api = f'http://127.0.0.1:{server.server_port}'
        definitions = [('schema/add', {'port':{'pattern':'^(443|444|445)$'}})]
        definitions.extend(('model/add', dict(category=c, port=dict(type='port',value='443'))) for c in ('machine','machine.virtual'))
        for route, obj in definitions:
            boundary = secrets.token_hex(12)
            body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="data.json"\r\n'
                    f'Content-Type: application/json\r\n\r\n{json.dumps(obj)}\r\n--{boundary}--\r\n').encode()
            request(api + '/v3/admin/' + route, body, dict(headers, **{'Content-Type':'multipart/form-data; boundary=' + boundary}))
        cache = CacheOptions(directory=stack.enter_context(TemporaryDirectory()))
        asyncio.run(probe(base, api, pw, stop, restart, cache))


if __name__ == '__main__':
    main()
