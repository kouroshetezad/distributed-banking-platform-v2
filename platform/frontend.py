"""The stateless shard application replica (Assignment 3).

In Assignment 2 a "shard replica" *was* the process that held the store: two
replicas shared one database file.  Assignment 3 separates the two concerns the
assignment names explicitly:

* **application replicas** are *stateless*: they hold no balances, open no
  database, and can be created, killed or replaced at will.  Each one forwards a
  request to whichever database member currently holds the *primary* role for the
  shard.  This is what makes autoscaling and rolling updates safe - a stateless
  replica has nothing to lose, so adding or removing one cannot change a balance;
* **database members** are the stateful part: one primary and one standby per
  shard, each with its own persistent volume, replicating the log described in
  :mod:`platform.storage.replication`.

The frontend asks the registry "who is primary for shard A *now*" on every
request (cached briefly), so a failover that promotes the standby is picked up
without restarting any application replica.  It writes nothing of its own, so it
never needs a volume and can live in an ordinary ``Deployment``.
"""

from __future__ import annotations

import argparse
import threading
import time
from typing import Any, Dict, List, Optional

from .http_service import AppError, JsonService, configure_logging, run_service
from .storage.registry import ShardMapRegistry
from .targets import (
    PeerError,
    env,
    env_float,
    env_int,
    http_json,
    normalize_url,
    url_for,
)

LOG = configure_logging("bank.frontend")


class PrimaryResolver:
    """Finds the URL of the current primary database member for a shard.

    Two sources, in order:

    * the registry **HTTP service** (``REGISTRY_URL``), which is what a
      stateless frontend uses inside Kubernetes - it cannot mount the registry's
      ``ReadWriteOnce`` volume, and reading the topology over HTTP also means it
      sees a failover the moment the registry records it;
    * the registry **database** (``REGISTRY_DB_PATH``), used by local runs where
      everything shares one directory.

    Either way the answer is cached for a fraction of a second, so a burst of
    requests resolves the primary once, and a failover is picked up on the next
    refresh without a restart.
    """

    def __init__(self, registry: Optional[ShardMapRegistry] = None, ttl: float = 0.5,
                 registry_url: str = ""):
        self.registry = registry
        self.registry_url = (registry_url or "").rstrip("/")
        self.ttl = float(ttl)
        self._lock = threading.Lock()
        self._cache: Dict[str, Any] = {}
        self._cached_at = 0.0

    def topology(self, force: bool = False) -> Dict[str, Any]:
        with self._lock:
            age = time.time() - self._cached_at
            if force or age > self.ttl or not self._cache:
                self._cache = self._fetch_topology()
                self._cached_at = time.time()
            return self._cache

    def _fetch_topology(self) -> Dict[str, Any]:
        if self.registry_url:
            try:
                body = http_json(url_for(self.registry_url, "/db-topology"),
                                 method="GET", timeout=2.0)
                return body.get("topology") or {}
            except PeerError as exc:
                LOG.warning("registry %s unreachable for topology: %s",
                            self.registry_url, exc)
                return self._cache
        if self.registry is not None:
            return self.registry.db_topology()
        return {}

    def _actors(self) -> Dict[str, List[str]]:
        if self.registry_url:
            try:
                body = http_json(url_for(self.registry_url, "/shards"),
                                 method="GET", timeout=2.0)
                return {s["shard"]: s["replicas"] for s in body.get("shards", [])}
            except PeerError:
                return {}
        if self.registry is not None:
            return self.registry.actors()
        return {}

    def primary_for(self, shard: str) -> str:
        shard = shard.upper()
        topo = self.topology()
        entry = topo.get(shard) or {}
        primary = entry.get("primary") or ""
        if not primary:
            actors = self._actors().get(shard) or []
            if not actors:
                raise AppError("shard_unavailable",
                               f"no database member registered for shard {shard}",
                               status=503, shard=shard)
            return normalize_url(actors[0])
        return normalize_url(primary)

    def invalidate(self) -> None:
        with self._lock:
            self._cached_at = 0.0


class ShardFrontend:
    """A stateless replica: forward a request to the shard's current primary."""

    def __init__(self, registry: Optional[ShardMapRegistry] = None, timeout: float = 8.0,
                 registry_url: str = ""):
        self.registry = registry
        self.timeout = timeout
        self.resolver = PrimaryResolver(registry, registry_url=registry_url)

    def forward(self, shard: str, path: str, payload: Dict[str, Any], *,
                method: str = "POST") -> Dict[str, Any]:
        last: Optional[Exception] = None
        for attempt in (1, 2, 3):
            primary = self.resolver.primary_for(shard)
            try:
                reply = http_json(url_for(primary, path),
                                  payload if method == "POST" else None,
                                  method=method, timeout=self.timeout)
            except PeerError as exc:
                last = exc
                self.resolver.invalidate()
                LOG.warning("frontend: primary %s for shard %s failed (%s), re-resolving",
                            primary, shard, exc)
                continue
            if str(reply.get("error") or "") == "not_primary":
                self.resolver.invalidate()
                LOG.warning("frontend: %s is not primary for shard %s any more, re-resolving",
                            primary, shard)
                last = AppError("not_primary", str(reply.get("message") or "not primary"),
                                status=409, shard=shard)
                continue
            reply.setdefault("served_by", primary)
            return reply
        if method == "POST":
            raise AppError(
                "unknown_outcome",
                f"no primary answered for shard {shard} ({last}); the request may or "
                f"may not have been applied - retry with the same request_id",
                status=503, shard=shard)
        raise AppError("primary_unavailable",
                       f"no primary database member answered for shard {shard}: {last}",
                       status=503, shard=shard)


class FrontendService(JsonService):
    """HTTP face of the stateless replica; the surface the gateway talks to."""

    def __init__(self, host: str, port: int, registry: Optional[ShardMapRegistry] = None,
                 shard: str = "", timeout: float = 8.0, registry_url: str = ""):
        self.registry = registry
        self.shard = shard.upper()
        self.registry_url = registry_url.rstrip("/")
        self.frontend = ShardFrontend(registry, timeout=timeout,
                                      registry_url=registry_url)
        super().__init__(host, port, f"frontend-{self.shard.lower() or 'any'}", self.route)

    def describe(self) -> Dict[str, Any]:
        body = super().describe()
        try:
            primary = self.frontend.resolver.primary_for(self.shard) if self.shard else None
        except Exception:
            primary = None
        body.update({"shard": self.shard, "stateless": True, "primary": primary,
                     "registry_url": self.registry_url})
        return body

    def close(self) -> None:
        super().close()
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

    def _resolve_shard(self, body: Dict[str, Any]) -> str:
        shard = body.get("shard") or self.shard
        if not shard:
            raise AppError("missing_field", "shard is required", status=422)
        return str(shard).upper()

    def route(self, method: str, path: str, body: Dict[str, Any], request_id: str):
        if method == "GET" and path == "/frontend/stats":
            return 200, {"status": "success", "shard": self.shard,
                         "topology": self.frontend.resolver.topology(force=True)}
        shard = self._resolve_shard(body)
        payload = dict(body)
        payload.setdefault("shard", shard)
        reply = self.frontend.forward(shard, path, payload, method=method)
        reply["frontend_instance"] = self.instance_id
        return 200, reply


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Stateless shard application replica")
    parser.add_argument("--host", default=env("FRONTEND_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=env_int("FRONTEND_PORT", 8080))
    parser.add_argument("--registry-db", default=env("REGISTRY_DB_PATH", "data/registry.db"))
    parser.add_argument("--registry-url", default=env("REGISTRY_URL", ""))
    parser.add_argument("--shard", default=env("SHARD", ""))
    parser.add_argument("--timeout", type=float, default=env_float("PEER_TIMEOUT_SECONDS", 12.0))
    args = parser.parse_args(argv)

    registry = None
    if not args.registry_url:
        registry = ShardMapRegistry(args.registry_db)
    service = FrontendService(args.host, args.port, registry, shard=args.shard,
                              timeout=args.timeout, registry_url=args.registry_url)
    run_service(service)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
