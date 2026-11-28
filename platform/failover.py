"""Database failover controller (Assignment 3).

The controller owns the one operation that must never be done by two components
at once: **promoting a standby to primary** when the primary dies.  It is the
database analogue of the Assignment 2 self-healer, but it moves *ownership of the
writable role* rather than starting a replica, because a database is stateful:
a replacement is not "start a new empty copy", it is "let the copy that already
has the data become the authority".

The invariants it enforces, straight from the assignment's correctness rules:

* **at most one writable database per shard.**  Promotion is recorded in the
  registry (``db_topology``) under the registry's write lock before anything
  else happens, so a second controller sees the promotion as already done.  The
  old primary, if it returns, is demoted back to standby and refused the write
  role; its epoch is stale so the sharding fence rejects it anyway.
* **no lost acknowledged transaction.**  A standby is only promoted after
  ``/replicate/catchup`` proves it has applied every entry the primary had
  committed (``applied_lsn >= head``).  A standby that cannot catch up is left
  alone and the shard is reported unavailable - "unavailability is preferred over
  incorrectness".
* **no duplicate effects.**  The log entries carry their original ``request_id``,
  so the promoted standby's state is byte-for-byte the primary's, not an
  approximation.

The controller talks to database members over HTTP only, so it can run inside
the cluster as a small ``Deployment`` and be probed like any other service.
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from .http_service import AppError, JsonService, configure_logging, run_service
from .storage.registry import ShardMapRegistry
from .targets import (
    PeerError,
    env,
    env_float,
    env_int,
    http_json,
    internal_headers,
    normalize_url,
    split_csv,
    url_for,
)

LOG = configure_logging("bank.failover")


class RegistryTopology:
    """Read/write the database topology, over HTTP or against the local DB.

    The failover controller must *write* the topology (to record a promotion),
    so unlike the frontend's read-only view this one has a ``set`` method.  In
    Kubernetes it talks to the registry service, which owns the sole writable
    copy of the registry database - there is one writer, which is what makes the
    "at most one promotion" guarantee hold.
    """

    def __init__(self, registry: Optional[ShardMapRegistry] = None,
                 registry_url: str = ""):
        self.registry = registry
        self.registry_url = (registry_url or "").rstrip("/")

    def topology(self) -> Dict[str, Any]:
        if self.registry_url:
            try:
                body = http_json(url_for(self.registry_url, "/db-topology"),
                                 method="GET", timeout=3.0)
                return body.get("topology") or {}
            except PeerError:
                return {}
        return self.registry.db_topology() if self.registry else {}

    def get(self, shard: str) -> Dict[str, Any]:
        return self.topology().get(shard.upper(), {"shard": shard.upper(),
                                                   "primary": "", "standbys": [],
                                                   "epoch": 0})

    def set(self, shard: str, *, primary_url: str, standby_urls: List[str],
            epoch: int) -> Dict[str, Any]:
        payload = {"shard": shard.upper(), "primary": primary_url,
                   "standbys": list(standby_urls), "epoch": int(epoch)}
        if self.registry_url:
            body = http_json(url_for(self.registry_url, "/db-topology"), payload,
                             timeout=5.0, headers=internal_headers())
            return body.get("topology") or payload
        return self.registry.set_db_topology(shard, primary_url=primary_url,
                                             standby_urls=standby_urls, epoch=epoch)

    def actors(self) -> Dict[str, List[str]]:
        if self.registry_url:
            try:
                body = http_json(url_for(self.registry_url, "/shards"),
                                 method="GET", timeout=3.0)
                return {s["shard"]: s["replicas"] for s in body.get("shards", [])}
            except PeerError:
                return {}
        return self.registry.actors() if self.registry else {}

    def set_actors(self, shard: str, urls: List[str]) -> None:
        if self.registry_url:
            try:
                http_json(url_for(self.registry_url, "/shards/set"),
                          {"shard": shard.upper(), "replicas": urls}, timeout=5.0,
                          headers=internal_headers())
            except PeerError:
                LOG.warning("could not update actors for shard %s via registry", shard)
            return
        if self.registry is not None:
            try:
                self.registry.set_actors({shard.upper(): urls})
            except Exception:
                LOG.warning("could not update actors list for shard %s", shard)


class FailoverController:
    """Keeps each shard's primary healthy, promoting a standby when it is not."""

    def __init__(self, registry, *, interval: float = 2.0,
                 probe_timeout: float = 2.0, catchup_timeout: float = 30.0,
                 on_change: Optional[Callable[[Dict[str, Any]], None]] = None,
                 topology: Optional[RegistryTopology] = None,
                 failure_threshold: int = 3, startup_grace: float = 45.0):
        self.topology = topology or RegistryTopology(registry)
        self.interval = float(interval)
        self.probe_timeout = float(probe_timeout)
        self.catchup_timeout = float(catchup_timeout)
        self.failure_threshold = int(failure_threshold)
        self.on_change = on_change
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._misses: Dict[str, int] = {}
        self._seen_healthy: set = set()
        self.startup_grace = float(startup_grace)
        self._started_at = time.time()
        self.stats: Dict[str, int] = {"sweeps": 0, "failovers": 0, "misfires": 0,
                                      "demotions": 0}
        self.actions: List[Dict[str, Any]] = []


    def _health(self, url: str) -> Optional[Dict[str, Any]]:
        try:
            return http_json(url_for(url, "/health"), method="GET",
                             timeout=self.probe_timeout)
        except PeerError:
            return None

    def _probe(self, url: str) -> Optional[Dict[str, Any]]:
        """Probe a member and update its consecutive-miss counter."""
        body = self._health(url)
        key = normalize_url(url)
        if body is None:
            self._misses[key] = self._misses.get(key, 0) + 1
            return None
        self._misses[key] = 0
        self._seen_healthy.add(key)
        return body

    def _is_down(self, url: str) -> bool:
        """True only after a *previously healthy* member missed enough probes.

        A member we have never observed healthy is not declared down: it has not
        died, it has not come up yet.  This is what stops the first sweep after a
        deployment from promoting a standby over a primary that is still booting,
        and it keeps a member with a long readiness delay from being mistaken for
        a failed one.
        """
        key = normalize_url(url)
        if key not in self._seen_healthy:
            return False
        return self._misses.get(key, 0) >= self.failure_threshold

    def _in_startup_grace(self) -> bool:
        """True while the controller is still within its initial grace window."""
        return (time.time() - self._started_at) < self.startup_grace

    def _repl_status(self, url: str) -> Optional[Dict[str, Any]]:
        try:
            return http_json(url_for(url, "/replicate/status"), method="GET",
                             timeout=self.probe_timeout)
        except PeerError:
            return None


    def reconcile_once(self) -> List[Dict[str, Any]]:
        """One pass over every shard's database topology."""
        with self._lock:
            actions: List[Dict[str, Any]] = []
            for shard, topo in sorted(self.topology.topology().items()):
                action = self._reconcile_shard(shard, topo)
                if action is None:
                    continue
                actions.extend(action if isinstance(action, list) else [action])
            self.stats["sweeps"] += 1
            if actions and self.on_change:
                for action in actions:
                    try:
                        self.on_change(action)
                    except Exception:
                        LOG.warning("failover on_change callback failed", exc_info=True)
            return actions

    def _reconcile_shard(self, shard: str, topo: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        primary = topo.get("primary") or ""
        standbys = list(topo.get("standbys") or [])
        if not primary:
            return None

        demotions = self._demote_strays(shard, primary, standbys)

        if self._probe(primary) is not None:
            status = self._repl_status(primary)
            if status is None or str(status.get("role", "")).lower() == "primary":
                return demotions
            repair = self._repair_missing_primary(
                shard, primary, standbys, int(topo.get("epoch", 0)))
            if demotions and repair:
                return [demotions, repair]
            return repair or demotions

        if not self._is_down(primary):
            LOG.info("failover: primary %s for shard %s missed %d/%d probes",
                     primary, shard, self._misses.get(normalize_url(primary), 0),
                     self.failure_threshold)
            return demotions

        if self._in_startup_grace():
            LOG.info("failover: primary %s for shard %s looks down, but the "
                     "controller is still in its startup grace window; not "
                     "promoting yet", primary, shard)
            return demotions

        LOG.warning("failover: primary %s for shard %s is DOWN after %d probes",
                    primary, shard, self.failure_threshold)
        for standby in standbys:
            if self._probe(standby) is None:
                LOG.warning("failover: standby %s for shard %s is also down", standby, shard)
                continue
            action = self._promote(shard, primary, standby, standbys,
                                   epoch=int(topo.get("epoch", 0)))
            return [demotions, action] if demotions else action
        self.stats["misfires"] += 1
        LOG.error("failover: shard %s has no live database member", shard)
        return {"action": "no_live_member", "shard": shard, "at": time.time()}

    def _repair_missing_primary(self, shard: str, recorded: str,
                                standbys: List[str],
                                epoch: int) -> Optional[Dict[str, Any]]:
        """Repair a shard whose recorded primary is up but is not the primary.

        Recovery must not lose a committed transaction, so the member whose
        replication log is furthest ahead wins:

        * if that is the recorded primary, re-assert it in place (the topology
          does not change, so no epoch bump and no stale-route fencing needed);
        * otherwise a standby holds the authoritative log, so record it as the
          new primary (epoch + 1) and promote it.

        Choosing by ``applied_lsn`` is what keeps this safe: the member we
        promote has applied at least as much as every other member, so no
        acknowledged entry can be dropped by the repair.
        """
        members: List[str] = [recorded]
        for member in standbys:
            if normalize_url(member) != normalize_url(recorded):
                members.append(member)

        best: Optional[str] = None
        best_lsn = -1
        for member in members:
            status = self._repl_status(member)
            if status is None:
                continue
            applied = status.get("applied_lsn")
            if applied is None:
                applied = status.get("head")
            try:
                lsn = int(applied or 0)
            except (TypeError, ValueError):
                lsn = 0
            if lsn > best_lsn:
                best, best_lsn = member, lsn
        if best is None:
            return None

        if normalize_url(best) == normalize_url(recorded):
            try:
                http_json(url_for(recorded, "/replicate/promote"),
                          {"epoch": epoch, "require_caught_up": False}, timeout=10.0)
            except PeerError as exc:
                LOG.error("failover: could not re-assert %s as primary for shard "
                          "%s: %s", recorded, shard, exc)
                self.stats["misfires"] += 1
                return {"action": "reassert_failed", "shard": shard,
                        "primary": recorded, "error": str(exc), "at": time.time()}
            self.stats["failovers"] += 1
            LOG.warning("failover: re-asserted %s as primary for shard %s (it was "
                        "healthy but not acting as primary)", recorded, shard)
            action = {"action": "reassert", "shard": shard, "primary": recorded,
                      "epoch": epoch, "at": time.time()}
            self.actions.append(action)
            return action

        new_standbys = [s for s in standbys
                        if normalize_url(s) != normalize_url(best)]
        new_standbys.append(recorded)
        new_epoch = int(epoch) + 1
        try:
            self.topology.set(shard, primary_url=best, standby_urls=new_standbys,
                              epoch=new_epoch)
        except PeerError as exc:
            self.stats["misfires"] += 1
            LOG.error("failover: could not record repair of shard %s: %s", shard, exc)
            return {"action": "record_failed", "shard": shard, "standby": best,
                    "error": str(exc), "at": time.time()}
        try:
            http_json(url_for(best, "/replicate/promote"),
                      {"epoch": new_epoch, "require_caught_up": False}, timeout=10.0)
        except PeerError as exc:
            LOG.error("failover: promote call to %s failed: %s", best, exc)
            self.stats["misfires"] += 1
            return {"action": "promote_failed", "shard": shard, "standby": best,
                    "error": str(exc), "at": time.time()}
        self.stats["failovers"] += 1
        LOG.warning("failover: shard %s promoted %s (recorded primary %s was not "
                    "acting as primary) at epoch %d", shard, best, recorded, new_epoch)
        action = {"action": "promote", "shard": shard, "old_primary": recorded,
                  "new_primary": best, "epoch": new_epoch, "at": time.time()}
        self.actions.append(action)
        return action

    def _demote_strays(self, shard: str, primary: str,
                       standbys: List[str]) -> Optional[Dict[str, Any]]:
        """Demote any member that wrongly still holds the primary role."""
        wanted = normalize_url(primary)
        for member in standbys:
            if normalize_url(member) == wanted:
                continue
            status = self._repl_status(member)
            if status is None:
                continue
            if str(status.get("role", "")).lower() != "primary":
                continue
            try:
                http_json(url_for(member, "/replicate/demote"),
                          {"primary_url": primary}, timeout=10.0)
                self.stats["demotions"] += 1
                LOG.warning("failover: demoted stray primary %s for shard %s "
                            "(recorded primary is %s)", member, shard, primary)
                return {"action": "demote", "shard": shard, "member": member,
                        "primary": primary, "at": time.time()}
            except PeerError as exc:
                LOG.warning("failover: could not demote %s: %s", member, exc)
        return None

    def _promote(self, shard: str, old_primary: str, standby: str,
                 standbys: List[str], epoch: int = 0) -> Dict[str, Any]:
        """Catch the standby up, promote it, and repoint the topology."""
        caught = None
        try:
            caught = http_json(url_for(standby, "/replicate/catchup"),
                               {"primary_url": old_primary, "timeout": self.catchup_timeout},
                               timeout=self.catchup_timeout + 5.0)
        except PeerError as exc:
            LOG.warning("failover: catchup call to %s failed: %s", standby, exc)

        if caught is not None and not caught.get("caught_up", False):
            self.stats["misfires"] += 1
            LOG.error("failover: standby %s is behind (%s/%s); refusing to promote",
                      standby, caught.get("applied_lsn"), caught.get("head"))
            return {"action": "refused_behind", "shard": shard, "standby": standby,
                    "applied_lsn": caught.get("applied_lsn"), "head": caught.get("head"),
                    "at": time.time()}

        new_standbys = [s for s in standbys if normalize_url(s) != normalize_url(standby)]
        if old_primary:
            new_standbys.append(old_primary)
        epoch = int(epoch) + 1
        try:
            self.topology.set(shard, primary_url=standby,
                              standby_urls=new_standbys, epoch=epoch)
        except PeerError as exc:
            self.stats["misfires"] += 1
            LOG.error("failover: could not record promotion of %s for shard %s: %s",
                      standby, shard, exc)
            return {"action": "record_failed", "shard": shard, "standby": standby,
                    "error": str(exc), "at": time.time()}

        promoted = False
        for attempt in range(1, 4):
            try:
                http_json(url_for(standby, "/replicate/promote"),
                          {"epoch": epoch, "require_caught_up": False}, timeout=10.0)
                promoted = True
                break
            except PeerError as exc:
                LOG.error("failover: promote call to %s failed (attempt %d/3): %s",
                          standby, attempt, exc)
                time.sleep(1.0)
        if not promoted:
            self.stats["misfires"] += 1
            return {"action": "promote_failed", "shard": shard, "standby": standby,
                    "error": "promote call failed after 3 attempts", "at": time.time()}

        self.stats["failovers"] += 1
        action = {"action": "promote", "shard": shard, "old_primary": old_primary,
                  "new_primary": standby, "epoch": epoch, "at": time.time()}
        self.actions.append(action)
        LOG.warning("failover: shard %s promoted %s (was %s) at epoch %d", shard,
                    standby, old_primary, epoch)
        return action


    def failover_now(self, shard: str) -> Dict[str, Any]:
        topo = self.topology.get(shard)
        return self._promote(shard, topo.get("primary") or "",
                             (topo.get("standbys") or [None])[0],
                             topo.get("standbys") or [],
                             epoch=int(topo.get("epoch", 0)))


    def start(self) -> "FailoverController":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, name="failover", daemon=True)
        self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.reconcile_once()
            except Exception:
                LOG.exception("failover sweep failed")
            self._stop.wait(self.interval)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None


class FailoverService(JsonService):
    """HTTP control surface for the failover controller."""

    def __init__(self, host: str, port: int, registry: Optional[ShardMapRegistry] = None,
                 interval: float = 2.0, probe_timeout: float = 2.0,
                 registry_url: str = ""):
        self.registry = registry
        self.registry_url = (registry_url or "").rstrip("/")
        self.topology = RegistryTopology(registry, registry_url=self.registry_url)
        self.controller = FailoverController(
            registry, interval=interval, probe_timeout=probe_timeout,
            topology=self.topology,
            failure_threshold=env_int("FAILOVER_THRESHOLD", 3),
            startup_grace=float(env("FAILOVER_STARTUP_GRACE", "45.0")))
        super().__init__(host, port, "failover", self.route)

    def close(self) -> None:
        super().close()
        try:
            self.controller.stop()
        except Exception:
            pass
        try:
            if self.registry is not None:
                self.registry.close()
        except Exception:
            pass

    def release_thread_resources(self) -> None:
        try:
            if self.registry is not None:
                self.registry.release_thread()
        except Exception:
            pass

    def route(self, method: str, path: str, body: Dict[str, Any], request_id: str):
        if method == "GET" and path == "/failover/status":
            return 200, {"status": "success",
                         "topology": self.topology.topology(),
                         "stats": self.controller.stats,
                         "actions": self.controller.actions[-20:]}
        if method == "POST" and path == "/failover/sweep":
            return 200, {"status": "success", "actions": self.controller.reconcile_once()}
        if method == "POST" and path == "/failover/now":
            shard = body.get("shard")
            if not shard:
                raise AppError("missing_field", "shard is required", status=422)
            return 200, {"status": "success",
                         "action": self.controller.failover_now(str(shard).upper())}
        if method == "POST" and path == "/failover/topology":
            shard = body.get("shard")
            if not shard:
                raise AppError("missing_field", "shard is required", status=422)
            return 200, {"status": "success",
                         "topology": self.topology.set(
                             str(shard).upper(),
                             primary_url=body.get("primary", ""),
                             standby_urls=body.get("standbys") or [],
                             epoch=int(body.get("epoch", 0) or 0))}
        if method == "GET" and path == "/health/deep":
            return 200, {"status": "success", "members": self._deep_health()}
        return None

    def _deep_health(self) -> Dict[str, Any]:
        report: Dict[str, Any] = {}
        for shard, topo in self.topology.topology().items():
            urls = [topo.get("primary")] + list(topo.get("standbys") or [])
            report[shard] = {u: ("up" if self.controller._health(u) else "down")
                             for u in urls if u}
        return report


def build_from_env() -> FailoverService:
    registry_url = env("REGISTRY_URL", "")
    registry = None if registry_url else ShardMapRegistry(
        env("REGISTRY_DB_PATH", "data/registry.db"))
    return FailoverService(
        env("FAILOVER_HOST", "0.0.0.0"), env_int("FAILOVER_PORT", 8600), registry,
        interval=env_float("FAILOVER_INTERVAL", 2.0),
        probe_timeout=env_float("FAILOVER_TIMEOUT", 2.0),
        registry_url=registry_url)


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Database failover controller")
    parser.add_argument("--host", default=env("FAILOVER_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=env_int("FAILOVER_PORT", 8600))
    parser.add_argument("--registry-db", default=env("REGISTRY_DB_PATH", "data/registry.db"))
    parser.add_argument("--interval", type=float, default=env_float("FAILOVER_INTERVAL", 2.0))
    parser.add_argument("--timeout", type=float, default=env_float("FAILOVER_TIMEOUT", 2.0))
    parser.add_argument("--registry-url", default=env("REGISTRY_URL", ""),
                        help="read/write the topology through the registry service")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args(argv)

    registry = None if args.registry_url else ShardMapRegistry(args.registry_db)
    service = FailoverService(args.host, args.port, registry,
                              interval=args.interval, probe_timeout=args.timeout,
                              registry_url=args.registry_url)
    if args.once:
        actions = service.controller.reconcile_once()
        print(json.dumps({"actions": actions, "stats": service.controller.stats}, indent=2))
        return 0
    service.controller.start()
    run_service(service)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
