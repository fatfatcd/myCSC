import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from _csc_cache import Snapshots
from csc_sdk import CacheOptions
from sdk_fixture import value


class Cache(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = Snapshots(CacheOptions(directory=self.root, max_age=86400), ('server', 'tenant', 'user'))
        self.stamp = time.time() - 1
        self.original = {('vm', 'a'): value('a', 1)}
        self.store.save('vm', self.original, self.stamp)
        self.store.save('vm*', self.original, self.stamp)

    def test_failed_commit_preserves_both_overlapping_manifests(self):
        updated = {('vm', 'a'): value('a', 2)}
        with patch('_csc_cache._commit', side_effect=OSError()), self.assertRaises(OSError):
            self.store.save('vm', updated, self.stamp)
        for selector in ('vm', 'vm*'):
            self.assertEqual(self.store.load(selector), (self.original, self.stamp))
        self.store.save('vm', updated, self.stamp)
        self.assertEqual(self.store.load('vm*'), (self.original, self.stamp))
        self.assertEqual(self.store.load('vm'), (updated, self.stamp))
        self.assertEqual(len(list(self.root.rglob('*.body'))), 2)

    def test_deletion_clears_all_references_before_gc(self):
        self.store.invalidate(('vm', 'a'), False)
        for selector in ('vm', 'vm*'):
            self.assertEqual(self.store.load(selector), ({}, self.stamp))
        self.assertEqual(list(self.root.rglob('*.body')), [])

    def test_max_age_inclusive_and_no_removal(self):
        with patch('time.time', return_value=self.stamp + 86400):
            self.assertEqual(self.store.load('vm'), (self.original, self.stamp))
        with patch('time.time', return_value=self.stamp + 86401), self.assertRaises(ValueError):
            self.store.load('vm')
        self.assertEqual(self.store.load('vm'), (self.original, self.stamp))
