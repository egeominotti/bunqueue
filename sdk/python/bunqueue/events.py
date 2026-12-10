"""Minimal thread-safe event emitter (mirrors Node's EventEmitter subset)."""

from __future__ import annotations

import logging
import threading
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger("bunqueue")

Listener = Callable[..., None]


class EventEmitter:
    """on/once/off/emit with the semantics the TS client exposes."""

    def __init__(self) -> None:
        self._listeners: Dict[str, List[Listener]] = {}
        self._once: Dict[str, List[Listener]] = {}
        self._lock = threading.Lock()

    def on(self, event: str, listener: Listener) -> "EventEmitter":
        with self._lock:
            self._listeners.setdefault(event, []).append(listener)
        return self

    def once(self, event: str, listener: Listener) -> "EventEmitter":
        with self._lock:
            self._once.setdefault(event, []).append(listener)
        return self

    def off(self, event: str, listener: Listener) -> "EventEmitter":
        with self._lock:
            for registry in (self._listeners, self._once):
                if event in registry and listener in registry[event]:
                    registry[event].remove(listener)
                    if not registry[event]:
                        del registry[event]
        return self

    def remove_all_listeners(self, event: Optional[str] = None) -> None:
        with self._lock:
            if event is None:
                self._listeners.clear()
                self._once.clear()
            else:
                self._listeners.pop(event, None)
                self._once.pop(event, None)

    def _has_listeners(self, event: str) -> bool:
        """True while an ``on`` or ``once`` listener is attached for ``event``."""
        if event not in self._listeners and event not in self._once:
            return False
        with self._lock:
            return bool(self._listeners.get(event)) or bool(self._once.get(event))

    def emit(self, event: str, *args: Any) -> None:
        if event not in self._listeners and event not in self._once:
            return
        with self._lock:
            reg = self._listeners.get(event)
            once = self._once.pop(event, None)
            if not reg and not once:
                return
            listeners = list(reg) if reg else []
            if once:
                listeners.extend(once)
        for listener in listeners:
            try:
                listener(*args)
            except Exception:  # noqa: BLE001 - listeners must not kill the emitter
                logger.warning("listener for %r raised", event, exc_info=True)
