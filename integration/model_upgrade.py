"""Run from repo root: python -m integration.model_upgrade (Docker + adapter deps required)."""
import base64
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
import time
from contextlib import ExitStack
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg
from werkzeug.serving import make_server, WSGIRequestHandler

from adapter.admin import application
from adapter.job_runner import run_one
from adapter.model_update import NacosConfigs
from integration.instance_checks import check_instances
from integration.history_checks import check_history, rollback_ready
from integration.model_checks import check_models


class Quiet(WSGIRequestHandler):
    def log(self, *args, **kwargs):
        pass


def docker(*args, **kwargs):
    return subprocess.check_output(['docker', *args], **kwargs)


def request(url, body=None, headers=None):
    with urlopen(Request(url, data=body, headers=headers or {}), timeout=10) as response:
        return json.load(response)


def main():
    root = Path(__file__).resolve().parents[1]
    name = 'csc-upgrade-' + secrets.token_hex(5)
    pg, nacos = name + '-pg', name + '-nacos'
    password = secrets.token_urlsafe(24)
    secret = base64.b64encode(secrets.token_bytes(48)).decode()
    image = 'registry.hub.docker.com/nacos/nacos-server:v3.3.1'
    with ExitStack() as cleanup:
        docker('network', 'create', name)
        cleanup.callback(docker, 'network', 'rm', name)

        def start(container, port, image, mounts=(), **settings):
            flags = [s for k in settings for s in ('-e', k)]
            docker('run', '-d', '--name', container, '--network', name, '-p', f'127.0.0.1::{port}',
                   *mounts, *flags, image, env=dict(os.environ, **settings))
            cleanup.callback(docker, 'rm', '-fv', container)
            return docker('port', container, f'{port}/tcp').decode().strip().split(':')[-1]

        pg_port = start(pg, 5432, 'registry.hub.docker.com/library/postgres:16-alpine', POSTGRES_PASSWORD=password)
        dsn = f'postgresql://postgres:{password}@127.0.0.1:{pg_port}/postgres'
        for _ in range(60):
            try:
                db = psycopg.connect(dsn, autocommit=True)
                break
            except psycopg.OperationalError:
                time.sleep(1)
        else:
            raise RuntimeError('PostgreSQL not ready')
        cleanup.callback(db.close)
        schema = docker('run', '--rm', '--entrypoint', 'cat', image, '/home/nacos/conf/pg-schema.sql')
        db.execute(schema.decode())
        for filename in ('rules.sql', 'model_jobs.sql', 'history.sql'):
            db.execute((root / 'adapter' / filename).read_text())
        jar = root / 'model-plugin/target/model-plugin-0.1.0.jar'
        if not jar.is_file():
            raise RuntimeError('Build model-plugin with mvn verify first')
        plugin_password = secrets.token_hex(20)
        from psycopg import sql
        db.execute(sql.SQL('CREATE ROLE csc_rules LOGIN PASSWORD {}').format(sql.Literal(plugin_password)))
        db.execute('GRANT SELECT ON csc_model,csc_constraint TO csc_rules')
        db.execute('GRANT SELECT (data_id,group_id,tenant_id,content) ON config_info TO csc_rules')
        port = start(nacos, 8848, image, mounts=('-v', f'{jar}:/home/nacos/plugins/csc-model.jar:ro'),
                     MODE='standalone', NACOS_AUTH_ENABLE='true',
                     CSC_RULES_JDBC_URL=f'jdbc:postgresql://{pg}:5432/postgres?connectTimeout=5&socketTimeout=5',
                     CSC_RULES_USER='csc_rules', CSC_RULES_PASSWORD=plugin_password,
                     NACOS_AUTH_TOKEN=secret, NACOS_AUTH_IDENTITY_KEY='csc-it',
                     NACOS_AUTH_IDENTITY_VALUE=secrets.token_hex(20),
                     SPRING_DATASOURCE_PLATFORM='postgresql', MYSQL_SERVICE_USER='postgres',
                     MYSQL_SERVICE_PASSWORD=password,
                     JAVA_TOOL_OPTIONS=f'-Dnacos.plugin.datasource.db.url.0=jdbc:postgresql://{pg}:5432/postgres '
                     '-Dnacos.plugin.datasource.db.pool.config.driver-class-name=org.postgresql.Driver '
                     '-Dcsc.namespace=public,second -Dnacos.plugin.config-change.csc-model.enabled=true')
        base = f'http://127.0.0.1:{port}/nacos'
        for _ in range(90):
            try:
                request(base + '/v3/auth/user/admin', urlencode({'password':password}).encode())
                break
            except (URLError, ConnectionError):
                time.sleep(1)
        else:
            raise RuntimeError('Nacos not ready')
        assert db.execute("SELECT 1 FROM roles WHERE username='nacos' AND role='ROLE_ADMIN'").fetchone()
        subprocess.run([sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'adapter', '-v'],
                       cwd=root, env=dict(os.environ, CSC_TEST_PG_DSN=dsn), check=True)
        os.environ.update(CSC_PG_DSN=dsn, NACOS_BASE_URL=base, CSC_NACOS_TOKEN_SECRET=secret, CSC_MANAGED_TENANTS='public,second')
        server = make_server('127.0.0.1', 0, application, request_handler=Quiet)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        cleanup.callback(server.server_close)
        cleanup.callback(thread.join)
        cleanup.callback(server.shutdown)
        api = f'http://127.0.0.1:{server.server_port}'
        token = request(api + '/v3/auth/login', urlencode({'username':'nacos','password':password}).encode())['data']['accessToken']
        headers = {'Authorization':'Bearer ' + token}
        request(base + '/v3/auth/user', urlencode({'username':'reader','password':password}).encode(), headers)
        reader = request(api + '/v3/auth/login', urlencode({'username':'reader','password':password}).encode())['data']['accessToken']
        try:
            request(api + '/v3/admin/model/list', headers={'Authorization':'Bearer ' + reader})
        except HTTPError as exc:
            assert exc.code == 403
        else:
            raise AssertionError('Non-admin was granted global model access')

        def upload(route, obj):
            boundary = secrets.token_hex(12)
            body = (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="rules.json"\r\n'
                    f'Content-Type: application/json\r\n\r\n{json.dumps(obj)}\r\n--{boundary}--\r\n').encode()
            return request(api + '/v3/admin/' + route, body, dict(headers, **{'Content-Type':'multipart/form-data; boundary='+boundary}))['data']

        upload('schema/add', {'string':{'pattern':'.+'}})
        field = {'type':'string','value':'east'}
        model = {'category':'machine','name':field}
        upload('model/add', model)
        upload('model/add', dict(model, category='machine.virtual'))
        def discover(selector, credentials=headers, **params):
            return request(api + '/instances?' + urlencode(dict(tenant='public', selector=selector, **params)),
                           headers=credentials)['data']

        assert discover('machine.virtual')['items'] == []
        store = NacosConfigs(base, token)
        for key, category in [('vm','machine'), ('sibling','machine.virtual')]:
            instance = {'configId':key,'category':category,'name':field}
            result = request(store.endpoint, urlencode(dict(namespaceId='public', groupName='machine', dataId=key,
                             content=json.dumps(instance), type='json')).encode(), headers)
            assert result['data'] is True
        assert discover('machine.virtual')['items'] == [{'group':'machine','dataId':'sibling','category':'machine.virtual'}]
        assert discover('machine*', pageSize=1)['hasMore']
        assert discover('machine*', pageSize=1, page=2)['items'][0]['dataId'] == 'vm'
        assert discover('machine*', {'Authorization':'Bearer ' + reader})['items'] == []
        for endpoint, form in [('role', {'role':'csc_reader','username':'reader'}),
                               ('permission', {'role':'csc_reader','resource':'public:machine:config/*','action':'r'})]:
            assert request(base + '/v3/auth/' + endpoint, urlencode(form).encode(), headers)['code'] == 0
        limited = {'Authorization':'Bearer ' + reader}
        check_instances(api, store, limited)
        check_history(api, store, limited)
        assert discover('machine.virtual', limited)['items'] == [{'group':'machine','dataId':'sibling','category':'machine.virtual'}]
        other = dict(configId='vm', category='machine', name=field)
        assert request(store.endpoint, urlencode(dict(namespaceId='second', groupName='machine', dataId='vm',
                       content=json.dumps(other), type='json')).encode(), headers)['data'] is True
        second = api + '/instances?tenant=second&selector=machine'
        assert request(second, headers=headers)['data']['items'][0]['dataId'] == 'vm'
        assert request(second, headers=limited)['data']['items'] == []
        try:
            request(api + '/instances?tenant=other&selector=machine', headers=headers)
        except HTTPError as exc:
            assert exc.code == 403
        else:
            raise AssertionError('Unmanaged tenant was accepted')
        probe = name + '-listener'
        probe_dir = root / 'integration/listener'
        docker('run', '-d', '--name', probe, '--network', name, '-v', f'{probe_dir}:/probe:ro',
               '-e', 'CSC_SERVER', '-e', 'CSC_PASSWORD', '--entrypoint', 'java',
               'registry.hub.docker.com/library/maven:3.9.9-eclipse-temurin-17',
               '-cp', '/probe/target/classes:/probe/target/dependency/*', 'UpgradeListener',
               env=dict(os.environ, CSC_SERVER=nacos + ':8848', CSC_PASSWORD=password))
        cleanup.callback(docker, 'rm', '-fv', probe)

        def wait_marker(marker):
            for _ in range(100):
                if marker in docker('logs', probe, stderr=subprocess.STDOUT).decode().splitlines():
                    return
                if docker('inspect', '-f', '{{.State.Running}}', probe).strip() != b'true':
                    break
                time.sleep(.5)
            raise AssertionError('SDK listener did not report ' + marker)

        wait_marker('CSC_LISTENING')
        ready = {'configId':'vm','category':'machine','name':dict(field, value='ready')}
        rollback_ready(api, store)
        wait_marker('CSC_READY')
        assert upload('model/update', dict(model, zone=field))['migration']['status'] == 'PENDING'
        old = {'configId':'vm','category':'machine','name':dict(field, value='should-not-persist')}
        rejected = request(store.endpoint, urlencode(dict(namespaceId='public', groupName='machine',
                           dataId='vm', content=json.dumps(old), type='json')).encode(), headers)
        assert rejected['data'] is False, 'Plugin did not reject obsolete model content'
        assert store.read('public','machine','vm')[0] == ready
        assert run_one(db, store, writes_paused=True) == ('machine', 2)
        detail = request(api + '/v3/admin/model/get?category=machine', headers=headers)['data']
        assert detail['migration']['status'] == 'SUCCEEDED'
        assert store.read('public','machine','vm')[0]['zone'] == field
        assert 'zone' not in store.read('public','machine','sibling')[0]
        wait_marker('CSC_UPGRADED')
        assert docker('wait', probe).strip() == b'0'
        for resource, query in [('model','category=machine'), ('schema','type=string')]:
            try:
                request(api + '/v3/admin/' + resource + '/delete', b'', headers)
            except HTTPError as exc:
                assert exc.code == 501 and json.load(exc)['code'] == 'NOT_SUPPORTED'
            else:
                raise AssertionError('Unexpected delete success')
            assert request(api + '/v3/admin/' + resource + '/get?' + query, headers=headers)['data']
        try:
            request(api + '/v3/admin/model/get?category=machine')
        except HTTPError as exc:
            assert exc.code == 401
        else:
            raise AssertionError('Missing token was accepted')
        check_models(api, store, db)
        print('PASS: shared role database, rollback callback, HTTP model update, CAS publish, exact category, status, readback, unsupported deletes')


if __name__ == '__main__':
    main()
