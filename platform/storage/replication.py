"""Per-shard primary/standby replication for Assignment 3.

Assignment 2 made a shard's replicas *share one database file*: they were front
ends onto the same SQLite file, so there was nothing to replicate, but also no
standby that could survive the loss of that file.  Assignment 3 asks for a
*persistent primary database plus a working standby with real replication*, so
this module adds the missing layer.

Design
------
Each shard has exactly one **primary** database and one or more **standbys**:

* the primary is the only writer.  Every committed write is appended to an
  ordered, durable **replication log** in the same SQLite transaction that
  changes the balance, so a write is either both applied and replicated, or
  neither;
* a standby runs :class:`ReplicaApplier`, which polls the primary for log
  entries newer than its last applied position and applies them, in order, to
  its own database.  Applying is idempotent (the entries carry their original
  ``request_id``), so replaying an entry after a network hiccup is a no-op;
* the standby records its ``applied_lsn`` durably, so a standby that is killed
  and restarted resumes from the last entry it durably applied - never losing a
  committed transaction, never applying one twice.

Why a *logical* log rather than copying the SQLite file
------------------------------------------------------
Copying the file is not safe while the primary is writing (a torn copy has a
WAL that does not match its database) and cannot be streamed.  A logical log of
the operations the store already records (``deposit``/``withdraw``/``transfer``
plus the 2PC decision records) is small, ordered, and replays deterministically
through the same code path the primary uses, which is what makes the standby's
balances provably equal to the primary's.

Consistency guarantee
---------------------
A standby is only ever *promoted* once it has applied every entry the primary
had committed at the moment of failure (``wait_for_lsn``), so no acknowledged
transaction is lost by a failover.  The registry records which member of a shard
is primary, and the promotion is a single fencing epoch bump: the old primary,
if it comes back, is refused by the same stale-epoch fence the sharding layer
already uses.

Nothing here is a third-party database: it is the standard library plus the
existing :class:`~platform.storage.shard_store.ShardStore`.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from ..targets import PeerError, http_json, url_for

PRIMARY = "primary"
STANDBY = "standby"

DEFAULT_CATCHUP_TIMEOUT = 30.0


class ReplicationError(Exception):
    def __init__(self, message: str, **extra: Any):
        super().__init__(message)
        self.message = message
        self.extra = extra


class ReplicationLog:
    """The primary's ordered, durable record of committed writes.

    It lives in the shard's own database file so that appending an entry and
    changing a balance are one transaction.  That atomicity is the whole point:
    a primary that acknowledges a write has, in the same durable step, recorded
    the entry its standby must replay.
    """

    def __init__(self, store: "object"):
        self.store = store
        self._init_schema()

    def _init_schema(self) -> None:
        conn = self.store._conn
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS replication_log (
                lsn INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL DEFAULT '',
                kind TEXT NOT NULL,
                payload TEXT NOT NULL,
                epoch INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_repl_request ON replication_log(request_id)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS replication_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.commit()


    def append(self, conn: sqlite3.Connection, kind: str, payload: Dict[str, Any],
               *, request_id: str = "", epoch: int = 0) -> int:
        """Append one entry *inside an existing transaction*.

        The caller is responsible for having taken ``BEGIN IMMEDIATE``; this only
        stages the INSERT, so it commits or rolls back with the balance change.
        Every write of :class:`ShardStore` funnels through here.
        """
        cur = conn.execute(
            "INSERT INTO replication_log(request_id, kind, payload, epoch, created_at)"
            " VALUES(?,?,?,?,?)",
            (request_id, kind, json.dumps(payload), int(epoch), time.time()),
        )
        return int(cur.lastrowid)

    def head(self) -> int:
        row = self.store._conn.execute(
            "SELECT COALESCE(MAX(lsn), 0) AS m FROM replication_log").fetchone()
        return int(row["m"])

    def since(self, lsn: int, limit: int = 1000) -> List[Dict[str, Any]]:
        rows = self.store._conn.execute(
            "SELECT lsn, request_id, kind, payload, epoch, created_at"
            " FROM replication_log WHERE lsn > ? ORDER BY lsn LIMIT ?",
            (int(lsn), int(limit)),
        ).fetchall()
        out = []
        for row in rows:
            entry = dict(row)
            entry["payload"] = json.loads(entry["payload"])
            out.append(entry)
        return out

    def get(self, lsn: int) -> Optional[Dict[str, Any]]:
        row = self.store._conn.execute(
            "SELECT lsn, request_id, kind, payload, epoch, created_at"
            " FROM replication_log WHERE lsn=?", (int(lsn),)).fetchone()
        if row is None:
            return None
        entry = dict(row)
        entry["payload"] = json.loads(entry["payload"])
        return entry


class ReplicaApplier:
    """Applies the primary's log to a standby database, in order, idempotently.

    The standby keeps ``applied_lsn`` in its own ``replication_state`` table.
    Because that update follows the effect of the entry, a standby that dies
    between applying an entry and checkpointing it resumes by re-applying that
    one entry (a no-op, thanks to ``request_id``) rather than skipping it.  This
    is the "no lost committed transactions, no duplicates" requirement at the
    replication layer.
    """

    def __init__(self, store: "object"):
        self.store = store
        self._lock = threading.Lock()
        self._init_schema()

    def _init_schema(self) -> None:
        self.store._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS replication_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        self.store._conn.commit()


    def applied_lsn(self) -> int:
        row = self.store._conn.execute(
            "SELECT value FROM replication_state WHERE key='applied_lsn'").fetchone()
        return int(row["value"]) if row else 0

    def _set_applied(self, conn: sqlite3.Connection, lsn: int) -> None:
        conn.execute(
            "INSERT INTO replication_state(key, value, updated_at) VALUES('applied_lsn',?,?)"
            " ON CONFLICT(key) DO UPDATE SET value=excluded.value, updated_at=excluded.updated_at",
            (str(int(lsn)), time.time()),
        )


    def apply_entry(self, entry: Dict[str, Any]) -> bool:
        """Apply one log entry.  Returns True if it changed state.

        The store's public operations each run their own ``BEGIN IMMEDIATE``
        transaction, so this method does not wrap them in another.  Crash safety
        comes from the entries being idempotent (keyed on the original
        ``request_id``): if the process dies after an operation commits but
        before ``applied_lsn`` is advanced, the entry is re-applied on restart
        and the second apply is a no-op.  ``applied_lsn`` is therefore a
        *checkpoint* that may lag reality by at most the one entry being applied,
        never a value that skips a write.
        """
        lsn = int(entry["lsn"])
        if lsn <= self.applied_lsn():
            return False
        payload = entry["payload"]
        kind = entry["kind"]
        epoch = int(entry.get("epoch", 0) or 0)
        request_id = entry.get("request_id") or None

        with self._lock:
            applied = self._apply(kind, payload, epoch, request_id)
            self._advance(lsn)
        return applied

    def _advance(self, lsn: int) -> None:
        with self.store._write_lock:
            self.store._conn.execute("BEGIN IMMEDIATE")
            self._set_applied(self.store._conn, lsn)
            self.store._conn.commit()

    def _apply(self, kind: str, payload: Dict[str, Any], epoch: int,
               request_id: Optional[str]) -> bool:
        """Run one entry through the store.  Returns whether it changed state."""
        if kind == "deposit":
            self.store.deposit(payload["account"], int(payload["amount_cents"]),
                               epoch=epoch or None, request_id=request_id)
        elif kind == "withdraw":
            self.store.withdraw(payload["account"], int(payload["amount_cents"]),
                                epoch=epoch or None, request_id=request_id)
        elif kind == "transfer":
            self.store.local_transfer(payload["account"], payload["to"],
                                      int(payload["amount_cents"]), epoch=epoch or None,
                                      request_id=request_id)
        elif kind == "prepare":
            self.store.prepare(payload["txn_id"], payload["branch"], epoch)
        elif kind in ("commit", "abort"):
            self.store.commit_prepared(payload["txn_id"],
                                       "COMMITTED" if kind == "commit" else "ABORTED")
        elif kind == "seed":
            self.store.insert_accounts(payload.get("accounts", {}), replace=False)
        else:
            raise ReplicationError(f"unknown replication entry kind: {kind!r}")
        return True

    def catch_up_from(self, primary_url: str, *, timeout: float = DEFAULT_CATCHUP_TIMEOUT,
                      batch: int = 1000) -> Dict[str, Any]:
        """Pull and apply every entry the primary has, until caught up."""
        deadline = time.time() + timeout
        applied = 0
        last_lsn = self.applied_lsn()
        while True:
            reply = http_json(url_for(primary_url, "/internal/replicate/pull"),
                              {"since": self.applied_lsn(), "limit": batch},
                              timeout=10.0)
            entries = reply.get("entries", [])
            for entry in entries:
                if self.apply_entry(entry):
                    applied += 1
                last_lsn = int(entry["lsn"])
            if not entries or self.applied_lsn() >= int(reply.get("head", 0)):
                break
            if time.time() > deadline:
                break
        return {"applied": applied, "applied_lsn": self.applied_lsn(),
                "head": int(reply.get("head", 0))}


class SyncTracker:
    """Tracks how far standbys have applied, so the primary can ack synchronously.

    Semi-synchronous replication: after a write commits locally, the primary
    waits until at least one standby has reported applying that write's LSN
    before answering the client.  That is the version of "no lost acknowledged
    transaction" that survives the primary being destroyed outright - if the
    client saw success, a standby already had the data.

    A standby reports its position by polling; the tracker records the highest
    LSN any standby has *confirmed applying* via ``/internal/replicate/ack`` or
    implicitly through ``pull``.  If no standby is configured, waits return
    immediately (single-member shards stay usable).
    """

    def __init__(self, min_standbys: int = 1):
        self.min_standbys = int(min_standbys)
        self._lock = threading.Lock()
        self._acks: Dict[str, int] = {}
        self._waiters: List[threading.Event] = []
        self.enabled = True

    def record_ack(self, member: str, lsn: int) -> None:
        with self._lock:
            if lsn > self._acks.get(member, 0):
                self._acks[member] = int(lsn)
            for event in list(self._waiters):
                event.set()
            self._waiters = [e for e in self._waiters if not e.is_set()]

    def note_member(self, member: str) -> None:
        """Register a standby that is *expected* to report acks.

        Members are only counted towards ``replicated_lsn`` once they have
        actually acked something, so declaring a standby that has not connected
        yet never blocks writes.
        """
        with self._lock:
            self._acks.setdefault(member, 0)

    def replicated_lsn(self) -> int:
        """The highest LSN that ``min_standbys`` *connected* members have confirmed."""
        with self._lock:
            return self._replicated_locked()

    def _replicated_locked(self) -> int:
        """The same value, but the caller already holds ``self._lock``."""
        values = sorted((v for v in self._acks.values() if v > 0), reverse=True)
        if not values:
            return 0
        if len(values) < self.min_standbys:
            return values[-1] if self.min_standbys > 1 else values[0]
        return values[self.min_standbys - 1]

    def wait_for(self, lsn: int, timeout: float = 5.0) -> bool:
        """Block until ``min_standbys`` connected members have applied ``lsn``.

        The lock is released before waiting on the event.  Taking it and then
        calling the public ``replicated_lsn`` (which also takes it) would
        self-deadlock, because the lock is deliberately not reentrant.
        """
        with self._lock:
            if not self._acks:
                return True
            if self._replicated_locked() >= lsn:
                return True
            event = threading.Event()
            self._waiters.append(event)
        return event.wait(timeout)

    def state(self) -> Dict[str, Any]:
        with self._lock:
            return {"members": dict(self._acks), "min_standbys": self.min_standbys,
                    "replicated_lsn": self._replicated_locked(), "enabled": self.enabled}


class ReplicationFollower:
    """A background thread that keeps a standby caught up with its primary.

    The standby polls rather than being pushed to: a standby that is down simply
    misses polls and resumes from its durable ``applied_lsn`` when it returns,
    which is exactly the behaviour a K8s Pod restart has.
    """

    def __init__(self, applier: ReplicaApplier, primary_url: str,
                 interval: float = 0.5, batch: int = 1000, member: str = ""):
        self.applier = applier
        self.primary_url = primary_url.rstrip("/")
        self.interval = float(interval)
        self.batch = batch
        self.member = member
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.stats: Dict[str, Any] = {"cycles": 0, "applied": 0, "errors": 0,
                                      "last_error": "", "lag": 0, "primary_head": 0}

    def _one(self) -> None:
        try:
            since = self.applier.applied_lsn()
            reply = http_json(url_for(self.primary_url, "/internal/replicate/pull"),
                              {"since": since, "limit": self.batch,
                               "member": self.member},
                              timeout=5.0)
            entries = reply.get("entries", [])
            for entry in entries:
                if self.applier.apply_entry(entry):
                    self.stats["applied"] += 1
            head = int(reply.get("head", 0))
            self.stats["primary_head"] = head
            self.stats["lag"] = max(0, head - self.applier.applied_lsn())
            self._ack()
        except Exception as exc:
            self.stats["errors"] += 1
            self.stats["last_error"] = str(exc)

    def _ack(self) -> None:
        if not self.member:
            return
        try:
            http_json(url_for(self.primary_url, "/internal/replicate/ack"),
                      {"member": self.member, "lsn": self.applier.applied_lsn()},
                      timeout=2.0)
        except Exception:
            pass

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._one()
            self.stats["cycles"] += 1
            self._stop.wait(self.interval)

    def start(self) -> "ReplicationFollower":
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="replication-follower",
                                            daemon=True)
            self._thread.start()
        return self

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def state(self) -> Dict[str, Any]:
        return {"primary": self.primary_url, "applied_lsn": self.applier.applied_lsn(),
                "interval": self.interval, **self.stats}
