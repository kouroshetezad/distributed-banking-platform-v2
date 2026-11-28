# One image serves every role in the platform, because every role is the same
# program: a standard-library service that reads its configuration from the
# environment.  docker/run.sh chooses the role from the ROLE variable: shard
# (a database member: primary or standby), frontend (a stateless application
# replica), gateway, coordinator, shardmap (the registry), selfhealer,
# k8s-selfhealer, failover, or the one-shot bootstrap.
#
# The source is *copied into the image at build time*, so a code change needs a
# rebuild (`docker build -t bank/platform:latest .` and, for Kubernetes,
# `minikube image load bank/platform:latest`).
#
# The base image is python:3.13-slim and nothing is installed beyond the standard
# library, matching the assignment's "no external dependencies" policy.
FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WORKDIR=/app

WORKDIR /app

# The whole platform is source; copy it in.  A .dockerignore keeps caches and
# data out of the image.
COPY platform /app/platform
COPY tests /app/tests
COPY requirements.txt /app/requirements.txt

# Data lives on a mounted volume so a replacement replica shares the shard
# database with the replicas it replaces.
RUN mkdir -p /data
VOLUME ["/data"]

# run.sh chooses the role at start-up from the environment.
COPY docker/run.sh /usr/local/bin/run
RUN chmod +x /usr/local/bin/run

ENTRYPOINT ["/usr/local/bin/run"]
