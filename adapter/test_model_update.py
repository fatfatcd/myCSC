import unittest
from unittest.mock import Mock

from model_update import update_instances


class ModelUpdateTest(unittest.TestCase):
    def setUp(self):
        self.store = Mock()
        self.value = {'type': 'string', 'value': 'east'}
        self.old = {'category': 'machine.virtual', 'legacy': self.value}
        self.new = {'category': 'machine.virtual', 'zone': self.value}
        self.body = {'category': 'machine.virtual', 'configId': 'a', 'legacy': self.value}
        self.store.ids.return_value = ['a']
        self.store.read.return_value = (self.body, 'old-md5')

    def run_update(self, **kwargs):
        return update_instances(self.store, 'demo', self.old, self.new, **kwargs)

    def test_add_remove_and_replay(self):
        self.assertEqual(1, self.run_update(apply=True, writes_paused=True))
        expected = {'category': 'machine.virtual', 'configId': 'a', 'zone': self.value}
        self.store.ids.assert_called_once_with('demo', 'machine')
        self.store.publish.assert_called_once_with('demo', 'machine', 'a', expected, 'old-md5')
        self.store.read.return_value = (expected, 'new-md5')
        self.assertEqual(0, self.run_update(apply=True, writes_paused=True))
        self.assertEqual(1, self.store.publish.call_count)

    def test_keeps_user_value(self):
        self.body['zone'] = {'type': 'string', 'value': 'west'}
        self.run_update(apply=True, writes_paused=True)
        self.assertEqual('west', self.store.publish.call_args.args[3]['zone']['value'])

    def test_default_only_does_not_even_list(self):
        self.new = {**self.old, 'legacy': {'type': 'string', 'value': 'west'}}
        self.assertEqual(0, self.run_update(apply=True))
        self.store.ids.assert_not_called()

    def test_excludes_sibling_in_same_group(self):
        self.body['category'] = 'machine.other'
        self.assertEqual(0, self.run_update(apply=True, writes_paused=True))
        self.store.publish.assert_not_called()

    def test_preview_and_maintenance_guard(self):
        self.assertEqual(1, self.run_update())
        with self.assertRaises(ValueError):
            self.run_update(apply=True)
        self.store.publish.assert_not_called()

    def test_missing_digest_no_fallback(self):
        self.store.read.return_value = (self.body, None)
        with self.assertRaises(ValueError):
            self.run_update(apply=True, writes_paused=True)
        self.store.publish.assert_not_called()
