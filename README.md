# ETL Orchestration — Argo Workflows Demo

A demonstration of orchestrating the [`etl-pipeline-docker-postgres`](https://github.com/SelimFarci/etl-pipeline-docker-postgres)
pipeline with **Argo Workflows** on Kubernetes, instead of running it as a
single `docker-compose` job.

This project is intentionally scoped as a **local demo on Minikube**, not a
production cluster deployment. The goal is to demonstrate a real,
understood grasp of DAG-based orchestration, scheduling, and Kubernetes
fundamentals — not to claim production Kubernetes operations experience I
don't have.

## Why orchestrate with Argo instead of docker-compose?

`docker-compose up` runs the ETL pipeline once, as a single opaque step.
Argo Workflows breaks it into an explicit **DAG** with independent,
retryable steps:

```
generate-data ──> extract-transform ──> load ──> verify
```

This makes each stage individually retryable (e.g. re-run `load` without
regenerating data), observable (per-step logs and status in the Argo UI),
and schedulable (via `CronWorkflow`, see below) — the kind of orchestration
layer a real DataOps pipeline needs once it moves beyond a single manual run.

## Project structure

```
etl-orchestration-argo-demo/
├── workflows/
│   ├── etl-workflow.yaml        # On-demand DAG: generate -> transform -> load -> verify
│   └── etl-cronworkflow.yaml    # Same DAG, scheduled daily at 03:00 (Europe/Zurich)
├── manifests/
│   ├── postgres.yaml            # In-cluster PostgreSQL (Secret, PVC, Deployment, Service)
│   └── rbac.yaml                # Minimal ServiceAccount/Role/RoleBinding for the workflow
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

- Not tested against a live cluster in the environment this was authored in.
  Treat this as a well-formed starting point to run and debug locally with
  Minikube, not a "known-working" deployment.
- Single-replica Postgres with no backup/replication strategy — fine for a
  local demo, not representative of a production data warehouse setup.
- No image registry integration: assumes the image is loaded directly into
  Minikube (`minikube image load`) rather than pulled from a registry, which
  would be the real setup in a cloud cluster (e.g. GCP Artifact Registry).
