# Lightweight: PostgreSQL + Linux pg-ha binary
# PG version is determined by the base image tag (e.g. postgres:18, postgres:16).
# RUST_TARGET is passed by Makefile / docker compose (Mac Intel / Mac ARM / Linux amd64).
ARG PG_VERSION=18
FROM postgres:${PG_VERSION}

ARG RUST_TARGET=x86_64-unknown-linux-gnu
# tini runs as PID 1 and reaps orphaned processes. When the postmaster is killed
# (SIGKILL, OOM), its children are re-parented to PID 1; without a reaper they stay
# defunct, `kill -0` on the old postmaster.pid PID still succeeds, and the node can
# neither restart PostgreSQL nor run pg_rewind.
RUN apt-get update \
    && apt-get install -y --no-install-recommends tini \
    && rm -rf /var/lib/apt/lists/*
COPY target/${RUST_TARGET}/release/pg-ha /usr/local/bin/pg-ha
COPY target/${RUST_TARGET}/release/pg-ha-ctl /usr/local/bin/pg-ha-ctl
COPY docker/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh /usr/local/bin/pg-ha /usr/local/bin/pg-ha-ctl

EXPOSE 5432 8008 2380 6432 6433
ENTRYPOINT ["/usr/bin/tini", "--", "/entrypoint.sh"]
