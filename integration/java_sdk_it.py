"""Build starter with dependency:copy-dependencies first; run python -m integration.java_sdk_it."""
import base64
import json
import os
import random
import secrets
import socket
import subprocess
import threading
import tempfile
import time
from contextlib import ExitStack
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar
from urllib.error import URLError
from urllib.parse import urlencode

import psycopg
from werkzeug.serving import make_server
from integration.model_upgrade import Quiet, application, docker, request


Result = TypeVar('Result')


def main(extra_probe: Callable[[str, str, str], Result] | None = None) -> Result | None:
    root = Path(__file__).resolve().parents[1]
    tag = 'csc-java-' + secrets.token_hex(5)
    image = 'registry.hub.docker.com/nacos/nacos-server:v3.3.1'
    password = secrets.token_urlsafe(24)
    secret = base64.b64encode(secrets.token_bytes(48)).decode()
    with ExitStack() as stack:
        docker('network', 'create', tag)
        stack.callback(docker, 'network', 'rm', tag)

        def start(suffix, image, args, **env):
            name = tag + suffix
            docker('run', '-d', '--network', tag, '--name', name, *args,
                   *(a for k in env for a in ('-e', k)), image, env=dict(os.environ, **env))
            stack.callback(docker, 'rm', '-fv', name)
            return name

        pg = start('-pg', 'registry.hub.docker.com/library/postgres:16-alpine', ['-p','127.0.0.1::5432'], POSTGRES_PASSWORD=password)
        pgport = docker('port', pg, '5432/tcp').decode().strip().split(':')[-1]
        dsn = f'postgresql://postgres:{password}@127.0.0.1:{pgport}/postgres'
        for _ in range(60):
            try:
                db = stack.enter_context(psycopg.connect(dsn, autocommit=True)); break
            except psycopg.OperationalError:
                time.sleep(1)
        else:
            raise RuntimeError('Postgres not ready')
        db.execute(docker('run','--rm','--entrypoint','cat',image,'/home/nacos/conf/pg-schema.sql').decode())
        for f in ('rules.sql','model_jobs.sql'):
            db.execute((root/'adapter'/f).read_text())
        for _ in range(100):
            port=random.randrange(21000,44000)
            try:
                with socket.socket() as a, socket.socket() as b:
                    a.bind(('127.0.0.1',port)); b.bind(('127.0.0.1',port+1000)); break
            except OSError:
                continue
        else:
            raise RuntimeError('No port pair available')
        jar = root/'model-plugin/target/model-plugin-0.1.0.jar'
        assert jar.is_file()
        jdbc=f'jdbc:postgresql://{pg}:5432/postgres'
        start('-nacos',image,['-p',f'127.0.0.1:{port}:8848','-p',f'127.0.0.1:{port+1000}:9848','-v',f'{jar}:/home/nacos/plugins/csc.jar:ro'],
              MODE='standalone',NACOS_AUTH_ENABLE='true',NACOS_AUTH_TOKEN=secret,NACOS_AUTH_IDENTITY_KEY='it',NACOS_AUTH_IDENTITY_VALUE=secrets.token_hex(20),
              CSC_RULES_JDBC_URL=jdbc,CSC_RULES_USER='postgres',CSC_RULES_PASSWORD=password,SPRING_DATASOURCE_PLATFORM='postgresql',
              MYSQL_SERVICE_USER='postgres',MYSQL_SERVICE_PASSWORD=password,JAVA_TOOL_OPTIONS=f'-Dnacos.plugin.datasource.db.url.0={jdbc} '
              '-Dnacos.plugin.datasource.db.pool.config.driver-class-name=org.postgresql.Driver -Dcsc.namespace=public -Dnacos.plugin.config-change.csc-model.enabled=true')
        base=f'http://127.0.0.1:{port}/nacos'
        def post(path, data, headers=None):
            return request(base+path,urlencode(data).encode(),headers)
        for _ in range(100):
            try:
                post('/v3/auth/user/admin',{'password':password}); break
            except (URLError,ConnectionError):
                time.sleep(1)
        else:
            raise RuntimeError('Nacos not ready')
        token=post('/v3/auth/user/login',dict(username='nacos',password=password))['accessToken']
        headers={'Authorization':'Bearer '+token}
        for route,data in [('user',dict(username='reader',password=password)),('role',dict(role='read',username='reader')),
                           ('permission',dict(role='read',resource='public:machine:config/*',action='r'))]:
            assert post('/v3/auth/'+route,data,headers)['code']==0
        os.environ.update(CSC_PG_DSN=dsn,NACOS_BASE_URL=base,CSC_NACOS_TOKEN_SECRET=secret,CSC_MANAGED_TENANTS='public,second')
        server=make_server('127.0.0.1',0,application,request_handler=Quiet)
        t=threading.Thread(target=server.serve_forever); t.start()
        stack.callback(server.server_close); stack.callback(t.join); stack.callback(server.shutdown)
        api=f'http://127.0.0.1:{server.server_port}'
        field={'type':'port','value':'443'}
        for route,obj in [('schema/add',{'port':{'pattern':'^(443|444)$'}}),('model/add',{'category':'machine','port':field}),
                          ('model/add',{'category':'machine.virtual','port':field})]:
            boundary=secrets.token_hex(12)
            body=(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="data.json"\r\n'
                  f'Content-Type: application/json\r\n\r\n{json.dumps(obj)}\r\n--{boundary}--\r\n').encode()
            request(api+'/v3/admin/'+route,body,dict(headers,**{'Content-Type':'multipart/form-data; boundary='+boundary}))
        if extra_probe is not None:
            return extra_probe(base, api, password)
        markers=Path(stack.enter_context(tempfile.TemporaryDirectory(prefix='csc-java-it-')))
        command=['java','-Duser.home='+str(markers),'-cp','starter/target/classes:starter/target/dependency/*','integration/java_sdk_probe/Probe.java']
        probe_env=dict(os.environ,CSC_PASSWORD=password,CSC_NACOS_URL=base,CSC_ADAPTER_URL=api,CSC_IT_DIR=str(markers))
        probe=subprocess.Popen(command,cwd=root,env=probe_env)
        stack.callback(probe.wait); stack.callback(probe.kill)
        for _ in range(240):
            if probe.poll() is not None: raise RuntimeError('Probe stopped before outage test')
            if (markers/'ready').exists(): break
            time.sleep(.5)
        else: raise TimeoutError('Probe not ready')
        docker('stop','-t','2',tag+'-nacos')
        subprocess.run([*command,'offline'],cwd=root,env=probe_env,check=True,timeout=30)
        docker('start',tag+'-nacos')
        for _ in range(100):
            try:
                post('/v3/auth/user/login',dict(username='reader',password=password)); break
            except (URLError,ConnectionError): time.sleep(1)
        else: raise RuntimeError('Nacos did not recover')
        (markers/'restarted').touch()
        if probe.wait(timeout=90)!=0: raise RuntimeError('Probe failed')

if __name__=='__main__':
    main()
