import base64
import io
import os
from pathlib import Path
import secrets
import time
import unittest
from unittest.mock import patch
from uuid import uuid4


@unittest.skipUnless(os.getenv('CSC_TEST_PG_DSN'), 'requires disposable PostgreSQL')
class AdminTest(unittest.TestCase):
    def setUp(self):
        import jwt
        import psycopg
        from werkzeug.test import Client
        from adapter.admin import application

        schema = 'test_' + uuid4().hex
        dsn = os.environ['CSC_TEST_PG_DSN']
        db = psycopg.connect(dsn, autocommit=True)
        self.addCleanup(db.close)
        db.execute('CREATE SCHEMA ' + schema)
        self.addCleanup(db.execute, 'DROP SCHEMA ' + schema + ' CASCADE')
        db.execute('SET search_path TO ' + schema)
        db.execute(Path(__file__).with_name('rules.sql').read_text())
        db.execute(Path(__file__).with_name('model_jobs.sql').read_text())
        db.execute('CREATE TABLE users(username text,enabled boolean); CREATE TABLE roles(username text,role text)')
        db.execute("INSERT INTO users VALUES ('ops',true); INSERT INTO roles VALUES ('ops','ROLE_ADMIN')")
        self.db = db
        secret = secrets.token_bytes(48)
        self.env = patch.dict(os.environ, CSC_PG_DSN=psycopg.conninfo.make_conninfo(dsn, options='-csearch_path='+schema),
                              CSC_NACOS_TOKEN_SECRET=base64.b64encode(secret).decode())
        self.env.start()
        self.addCleanup(self.env.stop)
        self.client = Client(application)
        self.headers = {'Authorization': 'Bearer ' + jwt.encode({'sub':'ops', 'exp':int(time.time())+300}, secret, algorithm='HS384')}

    def test_roundtrip(self):
        for path, raw in [('schema/add', b'{"port":{"pattern":"443"}}'),
                          ('model/add', b'{"category":"machine","p":{"type":"port","value":"443"}}')]:
            response = self.client.post('/v3/admin/'+path, headers=self.headers, data={'file':(io.BytesIO(raw),'rules.json')})
            self.assertEqual(response.status_code, 201)
        response = self.client.get('/v3/admin/model/get?category=machine', headers=self.headers)
        self.assertEqual(response.json['data']['model']['p']['value'], '443')
        self.assertEqual(self.db.execute('SELECT updated_by FROM csc_model').fetchone(), ('ops',))
        self.assertEqual(self.client.get('/v3/admin/schema/get?type=port', headers=self.headers).json['data']['pattern'], '443')

    def test_auth(self):
        url = '/v3/admin/schema/get?type=port'
        self.assertEqual(self.client.get(url).status_code, 401)
        self.assertEqual(self.client.get(url, headers={'Authorization':'Bearer invalid'}).status_code, 401)
        self.assertEqual(self.client.get(url, headers=self.headers).status_code, 404)
        self.db.execute('DELETE FROM roles')
        self.assertEqual(self.client.get(url, headers=self.headers).status_code, 403)

    def test_lists(self):
        for name in ('z', 'a', 'm'):
            self.db.execute('INSERT INTO csc_constraint(type,pattern,updated_by) VALUES (%s,%s,%s)', (name,'.*','ops'))
            self.db.execute("INSERT INTO csc_model(category,fields,updated_by) VALUES (%s,'{}','ops')", (name,))
        for path, key in [('schema', 'type'), ('model', 'category')]:
            url = '/v3/admin/' + path + '/list'
            def fetch(query):
                return self.client.get(url + query, headers=self.headers).json['data']
            first = fetch('?pageSize=2')
            self.assertEqual([item[key] for item in first['items']], ['a', 'm'])
            self.assertTrue(first['hasMore'])
            last = fetch('?pageSize=2&page=2')
            self.assertFalse(last['hasMore'])
            self.assertEqual(last['items'], [{'category':'z','version':1}] if path == 'model' else
                             [{'type':'z','pattern':'.*','description':''}])
            self.assertEqual(fetch('?page=3'), {'items':[], 'page':3, 'pageSize':50, 'hasMore':False})
            for query in ('?page=0','?pageSize=201','?page=1&page=2','?tenant=a','?pageSize=abc'):
                self.assertEqual(self.client.get(url + query, headers=self.headers).status_code, 400)
            self.assertEqual(self.client.get(url).status_code, 401)
        self.db.execute('DELETE FROM roles')
        self.assertEqual(self.client.get('/v3/admin/model/list', headers=self.headers).status_code, 403)
