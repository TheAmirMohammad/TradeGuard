"""Live state store: kill-switch flag, limit overrides, rate-limit counters (ADR-0003).

Any StoreError is treated by the caller as "unsafe": orders are rejected (fail closed).
"""

from __future__ import annotations

import json
from typing import Any, Protocol


class StoreError(Exception):
    pass


class StateStore(Protocol):
    def get_kill(self) -> dict[str, Any] | None: ...
    def set_kill(self, value: dict[str, Any] | None) -> None: ...
    def get_overrides(self) -> dict[str, int]: ...
    def set_overrides(self, value: dict[str, int]) -> None: ...
    def incr_window(self, window_s: int, now_ms: int) -> int: ...


class MemoryStore:
    def __init__(self) -> None:
        self.kill: dict[str, Any] | None = None
        self.overrides: dict[str, int] = {}
        self.counts: dict[int, int] = {}

    def get_kill(self) -> dict[str, Any] | None:
        return self.kill

    def set_kill(self, value: dict[str, Any] | None) -> None:
        self.kill = value

    def get_overrides(self) -> dict[str, int]:
        return dict(self.overrides)

    def set_overrides(self, value: dict[str, int]) -> None:
        self.overrides = dict(value)

    def incr_window(self, window_s: int, now_ms: int) -> int:
        bucket = now_ms // (window_s * 1000)
        self.counts = {b: n for b, n in self.counts.items() if b >= bucket}
        self.counts[bucket] = self.counts.get(bucket, 0) + 1
        return self.counts[bucket]


class RedisStore:
    def __init__(self, client: Any, prefix: str = "tg:") -> None:
        self.r, self.p = client, prefix

    def _wrap(self, fn: Any) -> Any:
        try:
            return fn()
        except Exception as e:  # redis.RedisError and connection errors alike
            raise StoreError(str(e)) from e

    def get_kill(self) -> dict[str, Any] | None:
        raw = self._wrap(lambda: self.r.get(self.p + "kill"))
        return json.loads(raw) if raw else None

    def set_kill(self, value: dict[str, Any] | None) -> None:
        if value is None:
            self._wrap(lambda: self.r.delete(self.p + "kill"))
        else:
            self._wrap(lambda: self.r.set(self.p + "kill", json.dumps(value)))

    def get_overrides(self) -> dict[str, int]:
        raw = self._wrap(lambda: self.r.get(self.p + "limits"))
        return json.loads(raw) if raw else {}

    def set_overrides(self, value: dict[str, int]) -> None:
        self._wrap(lambda: self.r.set(self.p + "limits", json.dumps(value)))

    def incr_window(self, window_s: int, now_ms: int) -> int:
        key = f"{self.p}rl:{now_ms // (window_s * 1000)}"

        def go() -> int:
            pipe = self.r.pipeline()
            pipe.incr(key)
            pipe.expire(key, window_s * 2)
            return int(pipe.execute()[0])

        return int(self._wrap(go))
