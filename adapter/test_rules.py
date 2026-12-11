import json
import os
from pathlib import Path
import unittest

from rules import add_constraints, add_model, get_model, parse_upload


class UploadTest(unittest.TestCase):
    def test_duplicate_key(self):
        with self.assertRaisesRegex(ValueError, 'duplicate key'):
            parse_upload('{"port":{"pattern":"x","pattern":"y"}}')


@unittest.skipUnless(os.getenv('CSC_TEST_PG_DSN'), 'requires disposable PostgreSQL')
class RulesTest(unittest.TestCase):
    def setUp(self):
        import psycopg
        from uuid import uuid4
        self.conn = psycopg.connect(os.environ['CSC_TEST_PG_DSN'], autocommit=True)
        self.addCleanup(self.conn.close)
        schema = 'test_' + uuid4().hex
        self.conn.execute('CREATE SCHEMA ' + schema)
        self.addCleanup(self.conn.execute, 'DROP SCHEMA ' + schema + ' CASCADE')
        self.conn.execute('SET search_path TO ' + schema)
        self.conn.execute(Path(__file__).with_name('rules.sql').read_text())
        add_constraints(self.conn, '{"port":{"pattern":"443|444"}}', 'ops')

    def test_atomic_import(self):
        from psycopg.errors import UniqueViolation
        with self.assertRaises(UniqueViolation):
            add_constraints(self.conn, '{"extra":{"pattern":"x"},"port":{"pattern":"y"}}', 'ops')
        self.assertEqual(self.conn.execute('SELECT type,updated_by FROM csc_constraint').fetchall(), [('port','ops')])

    def test_parent_child(self):
        model = {'category': 'machine', 'p': {'type': 'port', 'value': '443'}}
        for category in ('machine', 'machine.virtual'):
            model['category'] = category
            add_model(self.conn, json.dumps(model), 'ops')
            self.assertEqual(get_model(self.conn, category)['model'], model)
        for name, kind, value in [('p','port','70000'), ('extra','port','443'), ('p','missing','443')]:
            with self.assertRaises(ValueError):
                add_model(self.conn, json.dumps({'category':'machine.bad', name:{'type':kind,'value':value}}), 'ops')
            with self.assertRaises(KeyError):
                get_model(self.conn, 'machine.bad')
