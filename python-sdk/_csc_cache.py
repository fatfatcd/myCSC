"""Atomic per-selector snapshots. Never use an external identifier as a path."""
import hashlib
import json
import math
import os
import stat
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from threading import Lock

from _csc_types import CacheOptions, Key, Value, checked_value, matches, required

if os.name == 'posix':
    import fcntl

_lock = Lock()


def _hash(*parts: str) -> str:
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()


def _write(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            stream.close()
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def _read(path: Path) -> bytes:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or (os.name == 'posix' and
            (info.st_uid != os.getuid() or info.st_mode & 0o077)):
        raise PermissionError('Unsafe snapshot file')
    return path.read_bytes()


def _manifest(path: Path) -> dict:
    obj = json.loads(_read(path))
    checksum = obj.pop('checksum')
    if checksum != _hash(json.dumps(obj, sort_keys=True)):
        raise ValueError('Damaged manifest')
    return obj


def _commit(path: Path, obj: dict) -> None:
    obj['checksum'] = _hash(json.dumps(obj, sort_keys=True))
    _write(path, json.dumps(obj).encode())


class Snapshots:
    def __init__(self, options: CacheOptions, identity: tuple[str, ...]):
        self.options = options
        self.scope = _hash(options.environment, options.application, *identity)
        self.root = Path(options.directory).expanduser() / self.scope

    @contextmanager
    def _locked(self):
        # Serialize read/replace/GC across handles and (on POSIX) processes.
        with _lock:
            if self.root.parent.is_symlink():
                raise PermissionError('Unsafe snapshot directory')
            self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
            info = self.root.lstat()
            if not stat.S_ISDIR(info.st_mode):
                raise PermissionError('Unsafe snapshot scope')
            if os.name != 'posix':
                yield
                return
            if info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise PermissionError('Unsafe snapshot permissions')
            fd = os.open(self.root, os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                yield
                os.fsync(fd)
            finally:
                os.close(fd)

    def _path(self, selector: str) -> Path:
        return self.root / (_hash(selector) + '.json')

    def load(self, selector: str) -> tuple[dict[Key, Value], float]:
        with self._locked():
            obj = _manifest(self._path(selector))
            stamp = obj['lastFullSyncTime']
            if (obj['version'] != 1 or obj['scope'] != self.scope or obj['selector'] != selector
                    or not isinstance(obj['members'], list) or type(stamp) not in (float, int)
                    or not math.isfinite(stamp) or not 0 < stamp <= time.time()):
                raise ValueError('Invalid snapshot')
            values = {}
            for item in obj['members']:
                key = required(item['category']), required(item['configId'])
                digest = required(item['digest'])
                name = _hash(*key, digest) + '.body'
                if (key in values or not matches(selector, key[0]) or item['file'] != name
                        or item['group'] != key[0].split('.')[0]):
                    raise ValueError('Unexpected member')
                values[key] = checked_value(key, _read(self.root / name).decode(), digest)
            limit = self.options.max_age
            if limit is not None and time.time() - stamp > limit:
                raise ValueError('Expired snapshot')
            return values, stamp

    def save(self, selector: str, values: dict[Key, Value], stamp: float) -> None:
        with self._locked():
            members = []
            for key, value in values.items():
                name = _hash(*key, value.digest) + '.body'
                path = self.root / name
                data = value.content.encode()
                if not path.exists() or _read(path) != data:
                    _write(path, data)
                members.append(dict(category=key[0], group=key[0].split('.')[0], configId=key[1],
                                    digest=value.digest, file=name))
            _commit(self._path(selector), dict(version=1, scope=self.scope, selector=selector,
                                               lastFullSyncTime=stamp, members=members))
            self._collect()

    def invalidate(self, key: Key | None, denied: bool) -> None:
        """A confirmed deletion edits every referring manifest; denial invalidates it."""
        with self._locked():
            for path in self.root.glob('*.json'):
                if key is None:
                    path.unlink()
                    continue
                try:
                    obj = _manifest(path)
                    kept = [m for m in obj['members'] if (m['category'], m['configId']) != key]
                    if len(kept) == len(obj['members']):
                        continue
                    if denied:
                        path.unlink()
                    else:
                        obj['members'] = kept
                        _commit(path, obj)
                except (KeyError, TypeError, ValueError, AttributeError):
                    path.unlink()
            self._collect()

    def _collect(self) -> None:
        try:
            refs = {m['file'] for p in self.root.glob('*.json') for m in _manifest(p)['members']}
        except (KeyError, TypeError, ValueError, AttributeError):
            return  # Never guess which versions an unreadable manifest references.
        for path in self.root.glob('*.body'):
            if path.name not in refs:
                path.unlink()
