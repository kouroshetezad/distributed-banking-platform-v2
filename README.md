# Fault-Tolerant Distributed Banking on Kubernetes

Assignment 3: the Assignment 2 banking platform (sharded accounts, a shard-aware
gateway, a 2PC coordinator) deployed on Kubernetes with persistent replicated
databases, self-healing, autoscaling, rolling updates, ConfigMaps/Secrets, and an
enforced NetworkPolicy. All seven required failure experiments are automated and
pass.

Written against the Python standard library alone. One image
(`bank/platform:latest`) runs every role — database member, frontend, gateway,
coordinator, failover controller, self-healer, bootstrap — selected by a `ROLE`
environment variable.

## Quick start

```bash
minikube start --cpus 2 --memory 4096
eval "$(minikube docker-env)"
docker build -t bank/platform:latest .
kubectl apply -f k8s/base/
kubectl wait -n bank --for=condition=Ready pod --all --timeout=180s

NODE="$(minikube ip)"
curl "http://$NODE:30800/account?account=A0001"
curl "http://$NODE:30800/audit/total"
```

## The seven failure experiments

```bash
bash k8s/experiments/run_all.sh          # all seven, in order
bash k8s/experiments/run_all.sh 2 5      # only experiments 2 and 5
bash k8s/experiments/experiment2_primary_db_failure.sh   # one on its own
```

| # | Experiment | Script |
|---|------------|--------|
| 1 | Application Pod failure | `experiment1_app_pod_failure.sh` |
| 2 | Primary database failure | `experiment2_primary_db_failure.sh` |
| 3 | Concurrent transactions | `experiment3_concurrent_transactions.py` |
| 4 | Coordinator interruption | `experiment4_coordinator_interruption.sh` |
| 5 | Autoscaling under load | `experiment5_autoscaling.sh` |
| 6 | Rolling update under load | `experiment6_rolling_update.sh` |
| 7 | Repeated client requests | `experiment7_repeated_requests.py` |

`reset.sh` restarts the workloads (keeping data and topology) or, with `--fresh`,
recreates the namespace from the manifests.

## API

The gateway is a NodePort at `http://$(minikube ip):30800`.

| Method | Path | Body / query |
|--------|------|--------------|
| GET | `/account` | `?account=A0001` |
| POST | `/deposit` | `{account, amount \| amount_cents, request_id}` |
| POST | `/withdraw` | `{account, amount \| amount_cents, request_id}` |
| POST | `/transfer` | `{account, to, amount \| amount_cents, request_id}` |
| GET | `/audit/total` | — |
| GET | `/txn` | `?txn_id=...` |

Accounts are `A0001`–`A2000`: shard A owns `A0001`–`A1000`, shard B owns
`A1001`–`A2000`.

## Layout

```
platform/          the banking platform (all roles)
k8s/base/          Kubernetes manifests
k8s/experiments/   the seven required failure experiments
tests/             Assignment 2 graded suite (27 tests)
REPORT.md          the technical report
docs/              operator notes
```

## Tests

```bash
python3 -m tests.run_tests        # Assignment 2 suite: 27 tests, covers sharding/2PC/migration/self-healing
python3 -m tests.run_tests hw3    # Assignment 3 suite: 6 tests, covers the failover guards
python3 -m tests.run_tests --list # list all groups and tests
```
