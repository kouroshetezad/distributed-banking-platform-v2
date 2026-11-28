#!/usr/bin/env python3
"""Experiment 3 - concurrent transactions.

Requirement: many clients writing at the same time must not lose an update, must
not overdraw an account, and must conserve money.  This script drives real
concurrent load through the gateway (so through the stateless replicas and the
real database) and checks the invariants afterwards.

It runs from the host against the gateway, so it needs nothing inside the
cluster.  Run it with::

    python3 k8s/experiments/experiment3_concurrent_transactions.py

The gateway URL can be overridden with ``BANK_GATEWAY``.
"""

from __future__ import annotations

import json
import os
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid


def _default_gateway() -> str:
    """The gateway URL, derived the same way the shell experiments derive it.

    Inside a context where MINIKUBE_IP is already exported it is used directly;
    otherwise ``minikube ip`` is asked, so running the script by hand (as the
    assignment's "run it" instructions do) Just Works without the operator
    having to look the IP up.
    """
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
        print(f"  PASS  {message}")
        PASS += 1
    else:
        print(f"  FAIL  {message}")
        FAIL += 1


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


def total_cents() -> int:
    reply = call("GET", "/audit/total")
    return int(reply.get("total_cents") or 0)


def balance_cents(account: str) -> int:
    reply = call("GET", f"/account?account={account}")
    return int(reply.get("balance_cents") or 0)


def main() -> int:
    print("\n=== Experiment 3: concurrent transactions ===")
    if call("GET", "/health").get("status") not in ("ok", "success"):
        print(f"  gateway not reachable at {GATEWAY}")
        return 2

    balance_cents("A0001")

    account = "A0005"
    start = balance_cents(account)
    n_deposits, amount = 40, 137
    errors: list[str] = []

    def deposit(index: int) -> None:
        reply = call("POST", "/deposit",
                     {"account": account, "amount_cents": amount,
                      "request_id": f"exp3-dep-{index}-{uuid.uuid4().hex[:8]}"})
        if reply.get("status") != "success":
            errors.append(str(reply.get("error")))

    threads = [threading.Thread(target=deposit, args=(i,)) for i in range(n_deposits)]
    total_before = total_cents()
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    check(not errors, f"all {n_deposits} concurrent deposits succeeded")
    expected = start + n_deposits * amount
    check(balance_cents(account) == expected,
          f"no lost update: {account} = {balance_cents(account)}c (expected {expected}c)")

    victim = "A0006"
    victim_balance = balance_cents(victim)
    per = max(1, victim_balance // 10)
    attempts = 25

    results: dict[int, str] = {}

    def withdraw(index: int) -> None:
        reply = call("POST", "/withdraw",
                     {"account": victim, "amount_cents": per,
                      "request_id": f"exp3-wd-{index}-{uuid.uuid4().hex[:8]}"})
        results[index] = reply.get("status", "error")

    threads = [threading.Thread(target=withdraw, args=(i,)) for i in range(attempts)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    succeeded = sum(1 for v in results.values() if v == "success")
    affordable = victim_balance // per
    check(succeeded == affordable,
          f"exactly {affordable} of {attempts} concurrent withdrawals succeeded (got {succeeded})")
    check(balance_cents(victim) == victim_balance - succeeded * per,
          f"{victim} never overdrew (balance {balance_cents(victim)}c)")
    check(balance_cents(victim) >= 0, f"{victim} balance is non-negative")

    total_after = total_cents()
    expected_total = total_before + n_deposits * amount - succeeded * per
    check(total_after == expected_total,
          f"money conserved: {total_after}c (expected {expected_total}c)")

    src, dst = "A0007", "A0008"
    t_before = balance_cents(src) + balance_cents(dst)
    tfer_errors: list[str] = []

    def transfer(index: int) -> None:
        reply = call("POST", "/transfer",
                     {"account": src, "to": dst, "amount_cents": 11,
                      "request_id": f"exp3-tf-{index}-{uuid.uuid4().hex[:8]}"})
        if reply.get("status") != "success":
            tfer_errors.append(str(reply.get("error")))

    threads = [threading.Thread(target=transfer, args=(i,)) for i in range(30)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    check(not tfer_errors, "all 30 concurrent transfers succeeded")
    t_after = balance_cents(src) + balance_cents(dst)
    check(t_before == t_after,
          f"transfers conserved the pair's total ({t_before}c -> {t_after}c)")

    print("\n" + "-" * 78)
    print(f"Experiment 3 (concurrent transactions): {PASS} passed, {FAIL} failed")
    print("-" * 78)
    return 0 if FAIL == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
