# ETL Orchestration — Argo Workflows Demo

A demonstration of orchestrating the [`etl-pipeline-docker-postgres`](https://github.com/SelimFarci/etl-pipeline-docker-postgres)
pipeline with **Argo Workflows** on Kubernetes, instead of running it as a
single `docker-compose` job.

This project is intentionally scoped as a **local demo on Minikube**, not a
production cluster deployment. The goal is to demonstrate a real,
understood grasp of DAG-based orchestration, scheduling, and Kubernetes
fundamentals — not to claim production Kubernetes operations experience I
don't have.

> **Honesty note**: the diagrams below illustrate the *design* of this
> project — what the YAML manifests define and how they relate to each
> other. They are not screenshots of an actual cluster run. This project's
> manifests have been syntax-validated but not yet executed end-to-end
> against a live Kubernetes cluster (see [Honest limitations](#honest-limitations)).

## Why orchestrate with Argo instead of docker-compose?

`docker-compose up` runs the ETL pipeline once, as a single opaque step.
Argo Workflows breaks it into an explicit **DAG** with independent,
retryable steps:

![Argo Workflow DAG](images/workflow_dag.png)

This makes each stage individually retryable (e.g. re-run `load` without
regenerating data), observable (per-step logs and status in the Argo UI),
and schedulable (via `CronWorkflow`, see below) — the kind of orchestration
layer a real DataOps pipeline needs once it moves beyond a single manual run.

## How the workflow is defined

### `workflows/etl-workflow.yaml`

Defines a `Workflow` resource with a single `dag` template (`etl-dag`)
containing four tasks, each pointing to its own container template:

- **`generate-data`** — runs `generate_source_data.py` from the ETL image,
  writing the raw CSV into a shared `emptyDir` volume (`shared-data`) so
  later steps in the same workflow run can read it.
- **`extract-transform`** — runs `etl_pipeline.py` with `ETL_SKIP_DB=true`,
  so this step only needs the shared volume, not database credentials. This
  matters: if the transform logic has a bug, you can fix and re-run just
  this step without ever touching Postgres.
- **`load`** — runs the same `etl_pipeline.py` script, this time with
  `PGHOST`, `PGDATABASE`, `PGUSER` set as plain parameters and `PGPASSWORD`
  injected from a Kubernetes `Secret` via `secretKeyRef` (never hardcoded
  in the workflow spec).
- **`verify`** — runs `verify_load.py`, using the same DB parameters, to
  print row counts and sanity-check the load.

Task ordering is expressed with `dependencies: [<task-name>]` on each task,
which is what makes this a genuine DAG rather than a fixed linear script —
if the pipeline grew (e.g. validating several source files before a single
combined load), independent branches could run in parallel automatically.

### `workflows/etl-cronworkflow.yaml`

The exact same four templates, wrapped in a `CronWorkflow` instead of a
plain `Workflow`, with:

- `schedule: "0 3 * * *"` and `timezone: "Europe/Zurich"` — runs daily at
  03:00.
- `concurrencyPolicy: "Forbid"` — if a run from the previous day is somehow
  still in progress, the next scheduled trigger is skipped rather than
  starting a second overlapping load.
- `successfulJobsHistoryLimit` / `failedJobsHistoryLimit` — keeps a bounded
  history of past runs for later inspection instead of accumulating them
  forever.

![CronWorkflow schedule](images/cron_schedule.png)

## Cluster architecture (Minikube)

![Kubernetes architecture](images/k8s_architecture.png)

- **`argo` namespace** — hosts the Argo Workflow Controller, the
  `argo-workflow` ServiceAccount (bound to a narrowly-scoped `Role` defined
  in `manifests/rbac.yaml` — it can only manage pods and workflow resources
  in this namespace, not cluster-admin), and the pods spawned for each
  workflow run.
- **`default` namespace** — hosts PostgreSQL itself: a `Deployment` running
  `postgres:16-alpine`, backed by a `PersistentVolumeClaim` so data survives
  pod restarts, exposed via a `Service` on port 5432, with its schema
  auto-initialized from a `ConfigMap` built from the companion ETL
  project's `init_schema.sql` (see setup steps below), and its password
  stored in a `Secret` rather than plain YAML.

## Project structure

```
etl-orchestration-argo-demo/
├── workflows/
│   ├── etl-workflow.yaml        # On-demand DAG: generate -> transform -> load -> verify
│   └── etl-cronworkflow.yaml    # Same DAG, scheduled daily at 03:00 (Europe/Zurich)
├── manifests/
│   ├── postgres.yaml            # In-cluster PostgreSQL (Secret, PVC, Deployment, Service)
│   └── rbac.yaml                # Minimal ServiceAccount/Role/RoleBinding for the workflow
├── images/                      # Architecture diagrams (see below)
└── README.md
```

## Prerequisites (to actually run this — not yet verified end-to-end)

This demo has **not been run against a live cluster** in the environment
where it was written (no Kubernetes/Minikube available there). The YAML
syntax has been validated, but running it end-to-end requires:

- [Minikube](https://minikube.sigs.k8s.io/) (or any local Kubernetes cluster)
- [Argo Workflows](https://argo-workflows.readthedocs.io/en/latest/quick-start/) installed in the `argo` namespace
- The [Argo CLI](https://github.com/argoproj/argo-workflows/releases) (`argo` command)
- The ETL image built and loaded into the cluster (see below)

## Setup steps

### 1. Start Minikube and install Argo Workflows

```bash
minikube start
kubectl create namespace argo
kubectl apply -n argo -f https://github.com/argoproj/argo-workflows/releases/latest/download/install.yaml
```

### 2. Build the ETL image from the companion project and load it into Minikube

```bash
cd ../etl-pipeline-docker-postgres
docker build -t sales-etl:latest .
minikube image load sales-etl:latest
```

### 3. Create the schema ConfigMap from the companion project's SQL file

```bash
kubectl create configmap postgres-init-schema \
  --from-file=init_schema.sql=../etl-pipeline-docker-postgres/sql/init_schema.sql \
  -n default
```

### 4. Deploy PostgreSQL and RBAC

```bash
kubectl apply -f manifests/rbac.yaml
kubectl apply -f manifests/postgres.yaml
kubectl wait --for=condition=ready pod -l app=postgres --timeout=90s
```

### 5. Submit the workflow

```bash
argo submit workflows/etl-workflow.yaml -n argo --watch
```

### 6. Or schedule it to run daily

```bash
argo cron create workflows/etl-cronworkflow.yaml -n argo
argo cron list -n argo
```

## Design choices

- **DAG, not a linear Steps template**: using `dag` makes dependencies
  explicit and would allow parallelizing independent steps if the pipeline
  grew (e.g. validating multiple source files concurrently before a single
  load step).
- **`ETL_SKIP_DB=true` on the transform step**: keeps `extract-transform`
  fast and independently retryable without touching the database; only
  `load` and `verify` need database credentials.
- **Secret for the DB password**: never inlined in the workflow parameters,
  referenced via `secretKeyRef` instead.
- **`concurrencyPolicy: Forbid`** on the CronWorkflow: prevents overlapping
  runs if a previous day's load is still in progress.
- **Narrow RBAC**: the workflow's ServiceAccount can only manage pods and
  workflow resources in the `argo` namespace — not a cluster-admin binding.

## Honest limitations

- **Not tested against a live cluster** in the environment this was
  authored in. Treat this as a well-formed starting point to run and debug
  locally with Minikube, not a "known-working" deployment. Expect to fix a
  few things on first real run (Argo installation quirks, image loading,
  RBAC permissions) — that's normal for a first Kubernetes deployment of
  any project.
- Single-replica Postgres with no backup/replication strategy — fine for a
  local demo, not representative of a production data warehouse setup.
- No image registry integration: assumes the image is loaded directly into
  Minikube (`minikube image load`) rather than pulled from a registry, which
  would be the real setup in a cloud cluster (e.g. GCP Artifact Registry).
