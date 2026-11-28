"""Assignment 3 failover guards: the checks that stop a wrong promotion.

Two bugs found while building Assignment 3 are worth locking down with tests,
because both are easy to reintroduce and both are silent:

    * a member that has *never been seen healthy* is not "down" - it is "still
      starting".  A controller that misses this performs a spurious failover on
      every fresh deployment, promoting a standby over a primary that was merely
      booting;
    * a balance read must be answered by the primary (the read guard), so a
      lagging or demoted copy can never answer a read-your-writes question with a
      stale value.

These are pure-logic checks - no cluster, no network - so they run in
milliseconds and are safe to keep in the graded suite alongside the wire-level
experiments.
"""

from __future__ import annotations

import tempfile
import time
from pathlib import Path

from platform.failover import FailoverController
from platform.shard_server import ShardService, STANDBY, PRIMARY

from .helpers import check, check_eq


class _FakeTopology:
    """A topology view with a fixed set of shards, for logic-only tests."""

    def __init__(self, shards):
        self._shards = shards
        self.writes = []

    def topology(self):
        return self._shards

    def set(self, shard, **kwargs):
        self.writes.append((shard, kwargs))
        self._shards[shard] = {
            "shard": shard,
            "primary": kwargs.get("primary_url", ""),
            "standbys": list(kwargs.get("standby_urls", [])),
            "epoch": int(kwargs.get("epoch", 0)),
        }


def test_never_seen_member_is_not_down():
    """A member the controller has not observed healthy is not declared down.

    This is the fix for the spurious failover on a fresh deployment: however
    many probes a booting Pod misses, it has not died, it just has not come up.
    """
    controller = FailoverController(None, topology=_FakeTopology({}))
    url = "http://shard-a-db-0.shard-a-db:8080"
    for _ in range(10):
        controller._misses[url] = controller._misses.get(url, 0) + 1
    check(controller._is_down(url) is False,
          "a never-seen-healthy member is not declared down")


def test_previously_healthy_member_is_down_after_threshold():
    """Real failover still works: a member seen healthy, then missing N probes."""
    controller = FailoverController(None, topology=_FakeTopology({}))
    url = "http://shard-a-db-0.shard-a-db:8080"
    controller._seen_healthy.add(url)
    controller._misses[url] = 3
    check(controller._is_down(url) is True,
          "a previously healthy member is down after the threshold")


def test_startup_grace_window():
    """Promotions are suppressed only during the startup grace."""
    controller = FailoverController(None, topology=_FakeTopology({}),
                                    startup_grace=30.0)
    check(controller._in_startup_grace() is True,
          "the controller starts inside its grace window")
    controller._started_at = time.time() - 60.0
    check(controller._in_startup_grace() is False,
          "the grace window closes once the grace period elapses")


def test_startup_grace_suppresses_promotion():
    """Even a member that looks down is not failed over during the grace.

    The controller is given a topology whose primary is recorded as down, and
    asked to reconcile within the grace window; it must make no promotion.
    """
    primary = "http://shard-a-db-0.shard-a-db:8080"
    standby = "http://shard-a-db-1.shard-a-db:8080"
    topo = _FakeTopology({
        "A": {"shard": "A", "primary": primary, "standbys": [standby], "epoch": 1},
    })
    controller = FailoverController(None, topology=topo, startup_grace=60.0)
    controller._seen_healthy.add(primary)
    controller._misses[primary] = 5
    controller._probe = lambda url: None
    actions = controller.reconcile_once()
    check(all(a.get("action") != "promote" for a in (actions or [])),
          "no promotion happens during the startup grace window")


def test_standby_refuses_balance_read():
    """The read guard: a standby must not answer an authoritative balance.

    A frontend that has a stale topology could otherwise read a balance from a
    lagging copy, breaking read-your-writes for a deposit it was just told
    succeeded.
    """
    db = str(Path(tempfile.mkdtemp()) / "shard-A.db")
    service = ShardService("127.0.0.1", 0, "A", db,
                           seed={"A0001": 100000}, role=STANDBY,
                           primary_url="http://primary:8080")
    from platform.http_service import AppError
    try:
        service._account({"account": "A0001"})
        check(False, "a standby refused a balance read")
    except AppError as exc:
        check_eq(exc.code, "not_primary", "a standby refuses a balance read")
    service.close()


def test_primary_serves_balance_read():
    """The primary, by contrast, answers the read."""
    db = str(Path(tempfile.mkdtemp()) / "shard-A.db")
    service = ShardService("127.0.0.1", 0, "A", db,
                           seed={"A0001": 100000}, role=PRIMARY)
    reply = service._account({"account": "A0001"})
    check_eq(reply.get("balance_cents"), 100000, "the primary serves a balance read")
    service.close()
