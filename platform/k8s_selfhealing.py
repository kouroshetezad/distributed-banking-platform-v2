"""Kubernetes-aware replica self-healer (Assignment 3).

Assignment 2's self-healer started replacement *containers* through the Docker
socket.  In Kubernetes that job is the ReplicaSet controller's, so the useful
autonomous behaviour is different and the assignment names it explicitly:
"application availability is distinguished from database availability".

This controller watches each shard's *application* Deployment and:

* counts the ready endpoints behind the shard's Service;
* if fewer than the desired number are ready, scales the Deployment back up
  (which covers a replica that was deleted, or a Node that was drained);
* never touches the database members, so a database failover and an application
  recovery are independent events - a database can be mid-failover while every
  application replica is healthy, and vice versa.

It speaks to the Kubernetes API with the standard library only, using the
in-cluster service-account token and CA that Kubernetes mounts into every Pod.
That keeps the "no third-party dependencies" property while still doing real
cluster operations with the Role granted in ``40-controllers.yaml``.

The class is written so its decisions are pure functions of a *cluster view*
(a dict of deployments, endpoints and replicas).  That lets the tests exercise
the logic against a fake view without a cluster, while the real path performs the
same decisions through the API.
"""

from __future__ import annotations

import json
import os
import ssl
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, List, Optional

try:
    from .http_service import configure_logging

    LOG = configure_logging("bank.k8s.selfhealing")
except Exception:
    import logging

    LOG = logging.getLogger("bank.k8s.selfhealing")

SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"


class K8sClient:
    """A minimal Kubernetes API client using the in-cluster service account."""

    def __init__(self, host: Optional[str] = None, token: Optional[str] = None,
                 ca_path: Optional[str] = None, namespace: str = "bank",
                 timeout: float = 5.0):
        self.host = host or os.environ.get("KUBERNETES_SERVICE_HOST", "")
        port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
        self.base = f"https://{self.host}:{port}"
        self.namespace = namespace
        self.timeout = timeout
        self._token = token
        self._ca = ca_path or os.path.join(SA_DIR, "ca.crt")

    def _read_token(self) -> str:
        if self._token:
            return self._token
        with open(os.path.join(SA_DIR, "token")) as handle:
            self._token = handle.read().strip()
        return self._token

    def _context(self) -> ssl.SSLContext:
        ctx = ssl.create_default_context()
        try:
            ctx.load_verify_locations(self._ca)
        except Exception:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        return ctx

    def request(self, method: str, path: str, payload: Any = None) -> Any:
        url = self.base + path
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(
            url, data=data, method=method,
            headers={"Authorization": f"Bearer {self._read_token()}",
                     "Accept": "application/json",
                     "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout,
                                        context=self._context()) as response:
                raw = response.read()
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", "replace")
            raise RuntimeError(f"k8s API {method} {path} -> HTTP {exc.code}: {detail[:300]}") from exc
        except (urllib.error.URLError, OSError) as exc:
            raise RuntimeError(f"k8s API {method} {path} unreachable: {exc}") from exc
        return json.loads(raw) if raw else None


    def list_deployments(self) -> List[Dict[str, Any]]:
        body = self.request("GET", f"/apis/apps/v1/namespaces/{self.namespace}/deployments")
        return (body or {}).get("items", [])

    def get_deployment(self, name: str) -> Dict[str, Any]:
        return self.request("GET",
                            f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}")

    def scale_deployment(self, name: str, replicas: int) -> Dict[str, Any]:
        return self.request(
            "PATCH",
            f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}/scale",
            {"spec": {"replicas": int(replicas)}})

    def list_endpoints(self) -> List[Dict[str, Any]]:
        body = self.request("GET", f"/api/v1/namespaces/{self.namespace}/endpoints")
        return (body or {}).get("items", [])

    def list_pods(self, label_selector: str = "") -> List[Dict[str, Any]]:
        suffix = f"?labelSelector={label_selector}" if label_selector else ""
        body = self.request("GET", f"/api/v1/namespaces/{self.namespace}/pods{suffix}")
        return (body or {}).get("items", [])


def ready_endpoint_count(endpoints: Dict[str, Any], service_name: str) -> int:
    """Count ready addresses behind a Service, from its Endpoints object."""
    if endpoints.get("metadata", {}).get("name") != service_name:
        return 0
    total = 0
    for subset in endpoints.get("subsets", []) or []:
        total += len(subset.get("addresses", []) or [])
    return total


def decide_scale(deployment: Dict[str, Any], ready: int, desired: int) -> Optional[int]:
    """The pure decision: scale up to ``desired`` if too few are ready.

    Returns the replica count to set, or ``None`` when no change is needed.
    Scaling *down* is deliberately left to the HPA and to operators: this
    controller exists to restore capacity, never to remove it.
    """
    spec_replicas = int(deployment.get("spec", {}).get("replicas", 0) or 0)
    if ready >= desired:
        return None
    if spec_replicas >= desired:
        return None
    return desired


class K8sSelfHealer:
    """Reconciles application replica availability through the Kubernetes API."""

    def __init__(self, client: K8sClient, shards: List[str], desired: int = 2,
                 interval: float = 3.0, on_change: Optional[Callable] = None):
        self.client = client
        self.shards = [s.upper() for s in shards]
        self.desired = int(desired)
        self.interval = float(interval)
        self.on_change = on_change
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.stats = {"sweeps": 0, "scales": 0, "failures": 0}
        self.actions: List[Dict[str, Any]] = []

    def deployment_name(self, shard: str) -> str:
        return f"shard-{shard.lower()}-app"

    def service_name(self, shard: str) -> str:
        return f"shard-{shard.lower()}-app"

    def cluster_view(self) -> Dict[str, Any]:
        """One read of the cluster: deployments and endpoints, keyed by name."""
        deployments = {d["metadata"]["name"]: d for d in self.client.list_deployments()}
        endpoints = {e["metadata"]["name"]: e for e in self.client.list_endpoints()}
        return {"deployments": deployments, "endpoints": endpoints}

    def plan(self, view: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Pure decisions from a cluster view (no API calls)."""
        planned: List[Dict[str, Any]] = []
        for shard in self.shards:
            dep_name = self.deployment_name(shard)
            svc_name = self.service_name(shard)
            deployment = view["deployments"].get(dep_name)
            if deployment is None:
                continue
            ready = ready_endpoint_count(view["endpoints"].get(svc_name, {}), svc_name)
            target = decide_scale(deployment, ready, self.desired)
            if target is not None:
                planned.append({"action": "scale", "shard": shard,
                                "deployment": dep_name, "ready": ready,
                                "desired": self.desired, "to": target})
        return planned

    def reconcile_once(self) -> List[Dict[str, Any]]:
        actions: List[Dict[str, Any]] = []
        try:
            view = self.cluster_view()
            planned = self.plan(view)
        except Exception as exc:
            self.stats["failures"] += 1
            LOG.error("k8s self-healing: could not read the cluster: %s", exc)
            return actions
        for item in planned:
            try:
                self.client.scale_deployment(item["deployment"], item["to"])
                item["at"] = time.time()
                actions.append(item)
                self.stats["scales"] += 1
                LOG.warning("k8s self-healing: shard %s had %d/%d ready; scaled %s to %d",
                            item["shard"], item["ready"], item["desired"],
                            item["deployment"], item["to"])
                if self.on_change:
                    self.on_change(item)
            except Exception as exc:
                self.stats["failures"] += 1
                LOG.error("k8s self-healing: scale of %s failed: %s",
                          item["deployment"], exc)
        self.actions.extend(actions)
        self.stats["sweeps"] += 1
        return actions

    def start(self) -> "K8sSelfHealer":
        if self._thread is None or not self._thread.is_alive():
            self._stop.clear()
            self._thread = threading.Thread(target=self._loop, name="k8s-selfhealing",
                                            daemon=True)
            self._thread.start()
        return self

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.reconcile_once()
            self._stop.wait(self.interval)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None


def build_from_env() -> K8sSelfHealer:
    from .targets import env, env_int, split_csv

    namespace = env("NAMESPACE", "bank")
    shards = split_csv(env("SHARDS", "A,B"))
    client = K8sClient(namespace=namespace)
    return K8sSelfHealer(client, shards, desired=env_int("DESIRED_REPLICAS", 2),
                         interval=float(env("HEAL_INTERVAL", "3.0")))


def main(argv: Optional[List[str]] = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Kubernetes replica self-healer")
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--namespace", default=os.environ.get("NAMESPACE", "bank"))
    args = parser.parse_args(argv)

    healer = build_from_env()
    if args.once:
        print(json.dumps({"actions": healer.reconcile_once(),
                          "stats": healer.stats}, indent=2))
        return 0
    LOG.info("kubernetes self-healer up: shards=%s desired=%d",
             healer.shards, healer.desired)
    healer.start()
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        healer.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
