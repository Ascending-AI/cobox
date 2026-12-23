# Declarative Starter (Zero-Adapter `cobox.yaml`)

When a repository does not need recipe-driven fixtures or custom ingestion, cobox runs it directly from a short declarative `cobox.yaml` with **no adapter script** ([app contract](../../docs/app-contract.md#declarative-runtime-shorthand-schema-1)).

## What ships here

- [cobox.yaml](cobox.yaml): declarative `runtime: host` manifest declaring one persistent volume (`data`) and one supervised process (`web`) with an HTTP readiness probe on `/healthz`.
- [server.py](server.py): minimal Python server reading `LISTEN_HOST` (default `127.0.0.1`), `LISTEN_PORT` (falling back to `$COBOX_PORT_HTTP`, default `8080`), and `$COBOX_VOLUME_DATA`, serving `/`, `/healthz`, and `/notes`, and exiting `0` on `SIGTERM`.
- [Dockerfile](Dockerfile): minimal container build file for the `runtime: container` variant below.

Verify it locally without starting a daemon:

```sh
cobox app verify examples/declarative-starter
```

cobox allocates a deterministic loopback port from `[ports].shorthand_min..shorthand_max`, reserves it atomically before start, stamps ownership on the deployment volume, supervises the process group, and enables `discover` and `recover` automatically.

## Initialize a standalone sample repo

To register and deploy this starter from [Getting started](../../README.md#getting-started), copy it into a standalone Git repository with `cobox.yaml` at its root:

```sh
cp -r examples/declarative-starter /tmp/declarative-starter
cd /tmp/declarative-starter
git init && git add . && git -c user.name=demo -c user.email=demo@example.com commit -m init
cobox app add /tmp/declarative-starter && cobox app verify declarative-starter
```

Then restart `cobox.service` (operator only on a shared host) and deploy with `cobox deploy --rev HEAD --instance my-branch --fork --source /tmp/declarative-starter --owner "$USER" --ttl 2h`.

## Container equivalent (`runtime: container`)

To run a containerized stack with private per-stack bridge networking and `cobox pause`/`cobox resume` support—still with zero adapter script—switch `processes:` to `services:`, give each volume a container `mount:`, and set `LISTEN_HOST: "0.0.0.0"` / `LISTEN_PORT: "8080"` so Docker's loopback host publish (`127.0.0.1:<reserved>:8080`) reaches `server.py` inside the container namespace:

```yaml
# schema: 1
# app: declarative-starter
# runtime: container
# volumes:
#   data:
#     mount: /data
# services:
#   web:
#     build:
#       context: .
#       dockerfile: Dockerfile
#     command: [python3, server.py]
#     env:
#       APP_MODE: dev
#       LISTEN_HOST: "0.0.0.0"
#       LISTEN_PORT: "8080"
#     ports:
#       http: 8080
#     volumes: [data]
#     tmpfs: [/tmp]
#     ready:
#       http: /healthz
#       port: http
```

Always cover any `VOLUME` declared by a base image in `volumes:` or `tmpfs:`, and handle `SIGTERM` cleanly (cobox passes `--init` and `--restart=no` automatically).

## When to graduate to a custom adapter

Declarative shorthand refuses `capabilities: [fixtures]` because recipe-driven fixtures require app-defined input digests and verification hooks. Move to [search-lab](../search-lab/README.md) when your repository needs:

- Explicit `cobox fixture build` and instant fixture cloning across deployments,
- Corpus drift detection (`inputs_changed`) via `fixture inputs`,
- Shared PostgreSQL or Qdrant store bindings, or Kubernetes workloads.
