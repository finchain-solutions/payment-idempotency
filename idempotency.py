"""Idempotency keys for payment APIs, backed by SQLite (stdlib only).

The idea: the client sends one key per user intent. The first request with that
key runs the operation and stores the result. A repeat returns the stored result
instead of charging again.

Rules implemented here:
* same key, same request  -> the stored response is returned
* same key, other request -> rejected (KeyReusedError)
* same key still running  -> rejected (InProgressError), the client retries later
* operation failed with a safe error -> the key is released, a retry may run it
* operation outcome unknown (timeout, crash) -> the key stays locked, because
  running it again could pay twice. Resolve it with the provider first.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from typing import Any, Callable, Mapping

__all__ = ["IdempotencyStore", "KeyReusedError", "InProgressError", "NotPendingError", "SafeToRetry"]

PENDING, DONE = "pending", "done"


class KeyReusedError(Exception):
    """The same key arrived with a different request body."""


class InProgressError(Exception):
    """The first request with this key has not finished (or its outcome is unknown)."""


class NotPendingError(LookupError):
    """resolve() or release() was called for a key that is not waiting for an outcome."""


class SafeToRetry(Exception):
    """Raise from the operation when you KNOW nothing happened, e.g. the request
    was rejected before it reached the payment provider."""


def fingerprint(request: Mapping[str, Any]) -> str:
    """Stable hash of a JSON request body: key order and spacing do not matter."""
    canonical = json.dumps(request, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class IdempotencyStore:
    def __init__(self, path: str = ":memory:", ttl_seconds: int = 24 * 3600, clock: Callable[[], float] = time.time):
        # isolation_level=None: we control transactions explicitly
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None, check_same_thread=False)
        self._lock = threading.Lock()  # threads share one connection, so its transactions must not mix
        self.ttl = ttl_seconds
        self.clock = clock
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS idempotency ("
            " scope TEXT NOT NULL, key TEXT NOT NULL, fp TEXT NOT NULL, state TEXT NOT NULL,"
            " response TEXT, created REAL NOT NULL, PRIMARY KEY (scope, key))"
        )

    def run(self, scope: str, key: str, request: Mapping[str, Any], operation: Callable[[], Any]) -> Any:
        """Run `operation` at most once for (scope, key).

        `scope` is usually the merchant or user id, so two customers can use the
        same key without seeing each other's results. The result of `operation`
        must be JSON serialisable.
        """
        if not key:
            raise ValueError("idempotency key is required")
        fp = fingerprint(request)
        stored = self._claim(scope, key, fp)
        if stored is not None:
            return json.loads(stored)

        try:
            result = operation()
        except SafeToRetry:
            self._release(scope, key)
            raise
        # Any other exception leaves the key pending on purpose: outcome unknown.
        self._finish(scope, key, json.dumps(result))
        return result

    def resolve(self, scope: str, key: str, response: Any) -> None:
        """Record the outcome you confirmed with the provider for a pending key.

        Raises NotPendingError if the key is unknown or already finished, so a typo
        is noticed and a stored response is never overwritten.
        """
        if not self._finish(scope, key, json.dumps(response)):
            raise NotPendingError(key)

    def release(self, scope: str, key: str) -> None:
        """Release a pending key after confirming that nothing happened."""
        if not self._release(scope, key):
            raise NotPendingError(key)

    def purge_expired(self) -> int:
        """Delete finished keys older than the TTL. Pending keys are kept."""
        with self._lock:
            return self.db.execute(
                "DELETE FROM idempotency WHERE state = ? AND created < ?", (DONE, self.clock() - self.ttl)
            ).rowcount

    # internals ---------------------------------------------------------------
    def _claim(self, scope: str, key: str, fp: str) -> str | None:
        """Return the stored response, or None if this caller now owns the key."""
        with self._lock:
            return self._claim_locked(scope, key, fp)

    def _claim_locked(self, scope: str, key: str, fp: str) -> str | None:
        self.db.execute("BEGIN IMMEDIATE")  # one writer at a time
        try:
            row = self.db.execute("SELECT fp, state, response, created FROM idempotency WHERE scope = ? AND key = ?", (scope, key)).fetchone()
            if row is not None:
                old_fp, state, response, created = row
                if state == DONE and created < self.clock() - self.ttl:
                    self.db.execute("DELETE FROM idempotency WHERE scope = ? AND key = ?", (scope, key))
                    row = None
                elif old_fp != fp:
                    raise KeyReusedError(key)
                elif state == PENDING:
                    raise InProgressError(key)
                else:
                    return response
            self.db.execute(
                "INSERT INTO idempotency (scope, key, fp, state, created) VALUES (?, ?, ?, ?, ?)",
                (scope, key, fp, PENDING, self.clock()),
            )
            return None
        finally:
            self.db.execute("COMMIT")

    def _finish(self, scope: str, key: str, response: str) -> bool:
        with self._lock:
            return self.db.execute(
                "UPDATE idempotency SET state = ?, response = ? WHERE scope = ? AND key = ? AND state = ?",
                (DONE, response, scope, key, PENDING),
            ).rowcount == 1

    def _release(self, scope: str, key: str) -> bool:
        with self._lock:
            return self.db.execute(
                "DELETE FROM idempotency WHERE scope = ? AND key = ? AND state = ?", (scope, key, PENDING)
            ).rowcount == 1
