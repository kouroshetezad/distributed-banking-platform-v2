"""One-shot cluster bootstrap (Assignment 3).

Kubernetes manifests declare *what* should exist; they cannot easily say "and
now tell the registry which database member is primary", because that is an HTTP
call between services.  This module is that call, wrapped in a tiny Job-friendly
program:

* it waits for the registry service to answer;
* it publishes the shard map (from ``SHARD_RANGES``) if the registry has none;
* it records each shard's database topology (primary + standbys) built from the
  StatefulSet's stable Pod DNS names;
* it registers the stateless application replicas as the shard's actors so the
  gateway has somewhere to route from the very first request.

It is *idempotent*: running it twice, or after a failover has already moved a
primary, does not reset the topology - it only fills in what is missing.  That
matters because the Job may be re-run by an operator and must never undo a
promotion the failover controller legitimately made.
"""

from __future__ import annotations

import argparse
import json
import time
from typing import Any, Dict, List, Optional

from .targets import PeerError, env, http_json, internal_headers, url_for

LOG_PREFIX = "bootstrap"


def _log(message: str, *args: Any) -> None:
    text = message % args if args else message
    print(f"[{LOG_PREFIX}] {time.strftime('%H:%M:%S')} {text}", flush=True)


def shard_db_urls(shard: str, *, namespace: str, port: int = 8080,
                  members: int = 2) -> List[str]:
    """The stable DNS names of a shard's database members, ordinal 0 first."""
    shard_lc = shard.lower()
    return [
        f"http://shard-{shard_lc}-db-{i}.shard-{shard_lc}-db.{namespace}.svc.cluster.local:{port}"
        for i in range(members)
    ]


def wait_for_registry(registry_url: str, timeout: float = 120.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http_json(url_for(registry_url, "/health"), method="GET", timeout=3.0)
            return True
        except PeerError:
            time.sleep(2.0)
    return False


def parse_ranges(spec: str) -> List[List[str]]:
    """Turn ``"A:A0001-A1000,B:A1001-A2000"`` into the API's range list."""
    ranges: List[List[str]] = []
    for item in spec.split(","):
        item = item.strip()
        if not item:
            continue
        owner, _, span = item.partition(":")
        low, _, high = span.partition("-")
        ranges.append([owner.strip().upper(), low.strip().upper(), high.strip().upper()])
    return ranges


def bootstrap(registry_url: str, *, shards: List[str], namespace: str,
              members: int = 2, app_replicas: Optional[List[str]] = None,
              port: int = 8080) -> Dict[str, Any]:
    """Publish the map and the database topology; never clobber a failover."""
    result: Dict[str, Any] = {"shards": {}, "registry_url": registry_url}

    try:
        current = http_json(url_for(registry_url, "/shard-map"), method="GET", timeout=3.0)
    except PeerError as exc:
        if "503" not in str(exc):
            return {"error": f"registry unreachable: {exc}"}
        current = {}
    if not current.get("ranges"):
        ranges = parse_ranges(env("SHARD_RANGES", "A:A0001-A1000,B:A1001-A2000"))
        published = http_json(url_for(registry_url, "/shard-map"),
                              {"ranges": ranges, "note": "bootstrap"}, timeout=10.0,
                              headers=internal_headers())
        result["map"] = published.get("epoch")
        _log("published shard map: %s", ranges)
    else:
        result["map"] = current.get("epoch")
        _log("shard map already present at epoch %s", current.get("epoch"))

    try:
        existing = http_json(url_for(registry_url, "/db-topology"), method="GET",
                             timeout=3.0).get("topology", {})
    except PeerError:
        existing = {}

    for shard in shards:
        shard = shard.upper()
        if existing.get(shard, {}).get("primary"):
            result["shards"][shard] = {"topology": "already set",
                                       "primary": existing[shard]["primary"]}
            _log("shard %s topology already recorded (primary %s); leaving it",
                 shard, existing[shard]["primary"])
            continue
        urls = shard_db_urls(shard, namespace=namespace, port=port, members=members)
        http_json(url_for(registry_url, "/db-topology"),
                  {"shard": shard, "primary": urls[0], "standbys": urls[1:],
                   "epoch": 1}, timeout=10.0, headers=internal_headers())
        result["shards"][shard] = {"primary": urls[0], "standbys": urls[1:]}
        _log("shard %s topology: primary=%s standbys=%s", shard, urls[0], urls[1:])

    mapping: Dict[str, List[str]] = {}
    for spec in (app_replicas or []):
        shard, sep, urls = spec.partition(":")
        if not sep or not shard:
            continue
        parsed = [u.strip() for u in urls.split(",") if u.strip()]
        if parsed:
            mapping[shard.strip().upper()] = parsed
    for shard, urls in mapping.items():
        try:
            http_json(url_for(registry_url, "/shards/register"),
                      {"shard": shard, "replicas": urls}, timeout=10.0,
                      headers=internal_headers())
            _log("registered app replicas for %s: %s", shard, urls)
        except PeerError as exc:
            result.setdefault("actors_error", {})[shard] = str(exc)
            _log("could not register actors for %s: %s", shard, exc)
    if mapping:
        result["actors"] = mapping

    return result


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="Assignment 3 cluster bootstrap")
    parser.add_argument("--registry-url", default=env("REGISTRY_URL", "http://registry:8500"))
    parser.add_argument("--namespace", default=env("NAMESPACE", "bank"))
    parser.add_argument("--shards", default=env("SHARDS", "A,B"))
    parser.add_argument("--members", type=int, default=int(env("DB_MEMBERS", "2")))
    parser.add_argument("--port", type=int, default=int(env("SHARD_PORT", "8080")))
    parser.add_argument("--app-replicas", default=env("APP_REPLICAS", ""),
                        help="A:http://shard-a-app:8080;B:http://shard-b-app:8080")
    parser.add_argument("--wait", type=float, default=120.0)
    args = parser.parse_args(argv)

    registry_url = args.registry_url.rstrip("/")
    if not wait_for_registry(registry_url, timeout=args.wait):
        _log("registry never became reachable at %s", registry_url)
        return 1

    shards = [s.strip().upper() for s in args.shards.split(",") if s.strip()]
    apps = [s.strip() for s in args.app_replicas.split(";") if s.strip()]
    result = bootstrap(registry_url, shards=shards, namespace=args.namespace,
                       members=args.members, app_replicas=apps, port=args.port)
    print(json.dumps(result, indent=2))
    return 0 if "error" not in result else 1


if __name__ == "__main__":
    raise SystemExit(main())
