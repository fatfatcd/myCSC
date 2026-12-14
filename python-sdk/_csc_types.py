"""Shared values and boundary checks for the CSC client."""
import hashlib
import json
import math
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

NOT_EXISTS: Final = 'NOT_EXISTS'
Key = tuple[str, str]


class Refused(RuntimeError):
    outcome = 'REJECTED'

    def __init__(self, status: int, code: str | int | None):
        super().__init__(f'Request refused: HTTP {status}, code={code}')
        self.status, self.code = status, code


class Conflict(Refused):
    outcome = 'CONFLICT'


class WriteUnknown(RuntimeError):
    outcome = 'UNKNOWN'

    def __init__(self, category: str, config_id: str):
        super().__init__('Write outcome unknown; read the original instance before retrying')
        self.category, self.config_id = category, config_id


class SubscriptionClosed(RuntimeError):
    """The handle was closed before the caller obtained the initial result."""


@dataclass(frozen=True, slots=True)
class CacheOptions:
    """Disk policy. max_age is in seconds; None permits any age."""
    enabled: bool = True
    directory: Path | str = field(default_factory=lambda: Path.cwd() / '.csc-cache')
    allow_offline_startup: bool = True
    max_age: float | None = None
    environment: str = 'default'
    application: str = 'default'

    def __post_init__(self):
        if type(self.enabled) is not bool or type(self.allow_offline_startup) is not bool:
            raise ValueError('Invalid cache policy')
        required(str(self.directory))
        required(self.environment)
        required(self.application)
        if self.max_age is not None:
            positive(self.max_age)


@dataclass(frozen=True, slots=True)
class Value:
    content: str
    digest: str


@dataclass(frozen=True, slots=True)
class Config:
    category: str
    config_id: str
    content: str
    digest: str


@dataclass(frozen=True, slots=True)
class InitialConfigs:
    configs: tuple[Config, ...]
    source: str
    last_full_sync_time: float
    state: str


@dataclass(frozen=True, slots=True)
class Status:
    selector: str
    state: str
    initial_complete: bool
    member_count: int
    last_full_sync_time: float | None
    error_type: str | None
    stage: str | None
    category: str | None = None
    config_id: str | None = None


@dataclass(frozen=True, slots=True)
class Event:
    kind: str
    category: str
    config_id: str
    value: Value | None

    @property
    def content(self) -> str | None:
        return self.value.content if self.value else None

    @property
    def digest(self) -> str | None:
        return self.value.digest if self.value else None


def required(text: str) -> str:
    if not isinstance(text, str) or not text.strip():
        raise ValueError('Missing parameter')
    return text


def positive(seconds: float) -> float:
    if type(seconds) not in (int, float) or not math.isfinite(seconds) or seconds <= 0:
        raise ValueError('Expected positive duration')
    return seconds


def matches(selector: str, category: str) -> bool:
    return category.startswith(selector[:-1]) if selector.endswith('*') else category == selector


def checked_value(key: Key, content: str, digest: str) -> Value:
    body = json.loads(required(content))
    if not isinstance(body, dict) or (body.get('category'), body.get('configId')) != key:
        raise ValueError('Instance identity mismatch')
    if hashlib.md5(content.encode(), usedforsecurity=False).hexdigest() != required(digest).lower():
        raise ValueError('Instance digest mismatch')
    return Value(content, digest.lower())
