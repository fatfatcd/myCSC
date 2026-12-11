"""Run from the repo root: python3 -m integration.multi_node_it (Docker required)."""
import base64
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
NACOS = 'registry.hub.docker.com/nacos/nacos-server:v3.3.1'


def docker(*args, **kwargs):
    return subprocess.check_output(['docker', *args], **kwargs)


def request(url, form=None, token=None):
    body = None if form is None else urlencode(form).encode()
    headers = {'Authorization': 'Bearer '+token} if token else {}
    with urlopen(Request(url, data=body, headers=headers), timeout=5) as response:
        return json.load(response)


def api(url, token, form=None):
    result = request(url, form, token)
    if result['code'] != 0:
        raise RuntimeError(f'{url}: {result["code"]}')
    return result['data']


def wait(check, description):
    last = None
    for _ in range(120):
        try:
            if check():
                return
        except (URLError, OSError) as exc:
            last = exc
        time.sleep(1)
    raise RuntimeError(f'Timed out waiting for {description}') from last


def main():
    if not __debug__:
        raise RuntimeError('Assertions must be enabled')
    jar = ROOT / 'model-plugin/target/model-plugin-0.1.0.jar'
    if not jar.is_file():
        raise RuntimeError('Build model-plugin with clean verify first')
    network = 'csc-multi-' + secrets.token_hex(5)
    pg = network + '-pg'
    nodes = [network + f'-n{i}' for i in range(3)]
    members = {node + ':8848' for node in nodes}
    password = secrets.token_hex(24)
    with ExitStack() as cleanup:
        docker('network', 'create', network)
        cleanup.callback(docker, 'network', 'rm', network)

        def start(name, image, args, env):
            flags = [v for key in env for v in ('-e', key)]
            docker('run', '-d', '--name', name, '--hostname', name, '--network', network,
                   *args, *flags, image, env=dict(os.environ, **env))
            cleanup.callback(docker, 'rm', '-fv', name)

        start(pg, 'registry.hub.docker.com/library/postgres:16-alpine', [], {'POSTGRES_PASSWORD': password})
        wait(lambda: subprocess.run(['docker', 'exec', pg, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres'],
                                    stdout=subprocess.DEVNULL).returncode == 0, 'PG16')

        def sql(script):
            docker('exec', '-i', pg, 'psql', '-U', 'postgres', '-v', 'ON_ERROR_STOP=1', input=script.encode())

        sql(docker('run', '--rm', '--entrypoint', 'cat', NACOS, '/home/nacos/conf/pg-schema.sql').decode())
        sql((ROOT / 'adapter/rules.sql').read_text())
        reader_password = secrets.token_hex(24)
        sql(f"CREATE ROLE reader LOGIN PASSWORD '{reader_password}';"
            'GRANT SELECT ON csc_constraint,csc_model TO reader;'
            'GRANT SELECT (data_id,group_id,tenant_id,content) ON config_info TO reader;'
            "INSERT INTO csc_model(category,fields,updated_by) VALUES "
            "('machine','{}','it'),('machine.virtual','{}','it');")
        jdbc = f'jdbc:postgresql://{pg}:5432/postgres'
        env = dict(MODE='cluster', NACOS_SERVERS=' '.join(sorted(members)), PREFER_HOST_MODE='hostname',
                   JVM_XMS='256m', JVM_XMX='384m', JVM_XMN='96m', NACOS_AUTH_ENABLE='true',
                   NACOS_AUTH_TOKEN=base64.b64encode(secrets.token_bytes(48)).decode(),
                   NACOS_AUTH_IDENTITY_KEY='it', NACOS_AUTH_IDENTITY_VALUE=secrets.token_hex(24),
                   SPRING_DATASOURCE_PLATFORM='postgresql', MYSQL_SERVICE_USER='postgres', MYSQL_SERVICE_PASSWORD=password,
                   CSC_RULES_JDBC_URL=jdbc+'?connectTimeout=5&socketTimeout=5', CSC_RULES_USER='reader',
                   CSC_RULES_PASSWORD=reader_password, JAVA_TOOL_OPTIONS=f'-XX:ActiveProcessorCount=2 '
                   f'-Dnacos.plugin.datasource.db.url.0={jdbc} '
                   '-Dnacos.plugin.datasource.db.pool.config.driver-class-name=org.postgresql.Driver '
                   '-Dcsc.namespace=public -Dnacos.plugin.config-change.csc-model.enabled=true')
        bases = []
        for node in nodes:
            start(node, NACOS, ['-p', '127.0.0.1::8848', '-v', f'{jar}:/home/nacos/plugins/csc.jar:ro'], env)
            port = docker('port', node, '8848/tcp').decode().strip().split(':')[-1]
            bases.append(f'http://127.0.0.1:{port}/nacos/v3/admin')
        auth = bases[0].removesuffix('/admin') + '/auth/user'
        wait(lambda: request(auth+'/admin', {'password': password})['code'] == 0, 'admin initialization')
        token = request(auth+'/login', {'username': 'nacos', 'password': password})['accessToken']

        def ready(base):
            addresses = {m['address'] for m in api(base+'/core/cluster/node/list?state=UP', token)}
            if addresses != members:
                raise OSError(f'Unexpected UP addresses: {addresses}')
            return True

        for base in bases:
            wait(lambda: ready(base), 'three UP members at ' + base)
        print('All nodes report UP:', ', '.join(sorted(members)), flush=True)
        key = dict(namespaceId='public', groupName='machine', dataId='vm')
        initial = dict(configId='vm', category='machine')

        def publish(node, doc, expected):
            result = api(bases[node]+'/cs/config', token, dict(key, content=json.dumps(doc), type='json'))
            assert result is expected, (node, doc, result)

        def read(node, expected):
            result = api(bases[node]+'/cs/config?'+urlencode(key), token)
            assert json.loads(result['content']) == expected, (node, result)

        publish(0, initial, True)
        read(1, initial)
        publish(1, dict(initial, category='machine.virtual'), False)
        read(2, initial)
        sql("BEGIN; INSERT INTO csc_constraint(type,pattern,updated_by) VALUES ('zone','[abc]','it');"
            '''UPDATE csc_model SET fields='{"zone":{"type":"zone","value":"a"}}',version=2 '''
            "WHERE category='machine'; COMMIT;")
        previous = initial
        for i, value in enumerate('abc'):
            publish(i, initial, False)
            read((i+1) % 3, previous)
            previous = dict(initial, zone=dict(type='zone', value=value))
            publish(i, previous, True)
            read((i+1) % 3, previous)
    print('PASS: three-node rules, immutable existing category, cross-node readback')


if __name__ == '__main__':
    main()
