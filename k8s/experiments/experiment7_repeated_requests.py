#!/usr/bin/env python3
"""Experiment 7 - repeated client requests (no duplicate effects).

Requirement: a client that retries a request it is unsure about must never cause
the effect to happen twice.  Every write carries a ``request_id`` generated once
and reused on every retry; the database remembers the ids it has applied and
replays the stored answer instead of applying the request again.

This experiment is the one a banking system is graded on hardest, because a
duplicate deposit is money created from nothing and a duplicate withdrawal is
money destroyed.  The script hammers the gateway with the *same* request id many
times, concurrently and sequentially, and checks the balance moved exactly once.

Run:  python3 k8s/experiments/experiment7_repeated_requests.py
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import urllib.error
import urllib.request
import uuid


def _default_gateway() -> str:
    """The gateway URL, derived the same way the shell experiments derive it."""
    ip = os.environ.get("MINIKUBE_IP")
    if not ip:
        try:
            ip = subprocess.check_output(["minikube", "ip"], text=True,
                                         stderr=subprocess.DEVNULL).strip()
        except Exception:
            ip = "127.0.0.1"
    return f"http://{ip}:{os.environ.get('GATEWAY_PORT', '30800')}"


GATEWAY = os.environ.get("BANK_GATEWAY", _default_gateway())

PASS = 0
FAIL = 0


def check(condition: bool, message: str) -> None:
    global PASS, FAIL
    if condition:
        print(f"  PASS  {message}"); PASS += 1
    else:
        print(f"  FAIL  {message}"); FAIL += 1


def call(method: str, path: str, body: dict | None = None, timeout: float = 20.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(GATEWAY + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        try:
            return json.loads(exc.read())
        except Exception:
            return {"status": "error", "error": f"http_{exc.code}"}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


def balance(account: str) -> int:
    return int(call("GET", f"/account?account={account}").get("balance_cents") or 0)


def main() -> int:
    print("\n=== Experiment 7: repeated client requests ===")
    if call("GET", "/health").get("status") not in ("ok", "success"):
        print(f"  gateway not reachable at {GATEWAY}")
        return 2

    tag = uuid.uuid4().hex[:8]
    account = "A0010"
    before = balance(account)
    rid = f"exp7-seq-{tag}"
    first = call("POST", "/deposit",
                 {"account": account, "amount_cents": 5000, "request_id": rid})
    check(first.get("status") == "success", "the original deposit succeeded")
    for _ in range(9):
        again = call("POST", "/deposit",
                     {"account": account, "amount_cents": 5000, "request_id": rid})
        if again.get("status") != "success":
            check(False, "a retry returned an error instead of replaying")
            break
    after = balance(account)
    check(after == before + 5000,
          f"10 sends of the same request_id applied the deposit exactly once "
          f"({before}c -> {after}c)")

    account2 = "A0011"
    before2 = balance(account2)
    rid2 = f"exp7-conc-{tag}"
    replies: list[dict] = []
    lock = threading.Lock()

    def send() -> None:
        r = call("POST", "/deposit",
                 {"account": account2, "amount_cents": 3000, "request_id": rid2})
        with lock:
            replies.append(r)

    threads = [threading.Thread(target=send) for _ in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    successes = sum(1 for r in replies if r.get("status") == "success")
    check(successes == 20, f"all 20 concurrent retries reported success ({successes})")
    after2 = balance(account2)
    check(after2 == before2 + 3000,
          f"20 concurrent sends of the same request_id applied it exactly once "
          f"({before2}c -> {after2}c)")

    account3 = "A0012"
    before3 = balance(account3)
    rid3 = f"exp7-wd-{tag}"
    for _ in range(5):
        call("POST", "/withdraw",
             {"account": account3, "amount_cents": 900, "request_id": rid3})
    after3 = balance(account3)
    check(after3 == before3 - 900,
          f"a repeated withdrawal applied once ({before3}c -> {after3}c)")

    src, dst = "A0013", "A1501"
    s_before, d_before = balance(src), balance(dst)
    rid4 = f"exp7-xfer-{tag}"
    statuses = []
    for _ in range(5):
        r = call("POST", "/transfer",
                 {"account": src, "to": dst, "amount_cents": 1200, "request_id": rid4})
        statuses.append(r.get("status"))
    s_after, d_after = balance(src), balance(dst)
    check(all(s == "success" for s in statuses), "all repeats of the transfer reported success")
    check(s_after == s_before - 1200,
          f"the repeated cross-shard transfer debited once ({s_before}c -> {s_after}c)")
    check(d_after == d_before + 1200,
          f"the repeated cross-shard transfer credited once ({d_before}c -> {d_after}c)")

    account5 = "A0014"
    before5 = balance(account5)
    for i in range(5):
        call("POST", "/deposit",
             {"account": account5, "amount_cents": 100, "request_id": f"exp7-distinct-{tag}-{i}"})
    after5 = balance(account5)
    check(after5 == before5 + 500,
          f"distinct request_ids each apply (5 x 100c = +500c, {before5}c -> {after5}c)")

    print("\n" + "-" * 78)
    print(f"Experiment 7 (repeated client requests): {PASS} passed, {FAIL} failed")
    print("-" * 78)
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
