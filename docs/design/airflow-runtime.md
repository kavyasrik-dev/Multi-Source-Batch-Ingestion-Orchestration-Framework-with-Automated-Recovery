# Airflow local runtime

Airflow is an isolated local-demo runtime. It uses the pinned
`batch-ingestion/airflow:3.4.0` image, Airflow 3.4.0, Docker provider 4.6.1, Python 3.12,
`LocalExecutor`, and a dedicated PostgreSQL 17 metadata service. Dagster is not installed in this
image; its dependencies remain in the separately built `batch-ingestion/dagster:1.0.0` image.

Airflow 3 requires the API server, scheduler, and DAG processor. All three run as separate Compose
services and expose health checks. The API binds only to `127.0.0.1`, task logs and the generated
local login password use named volumes, DAGs and application code are read-only mounts, and example
DAGs are disabled. The scheduler is limited to the configured local parallelism.

## Local configuration

Copy `.env.example` to the ignored `.env` and replace every placeholder. Generate secrets locally;
do not commit their output:

```powershell
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

Use those outputs for `AIRFLOW_FERNET_KEY` and `AIRFLOW_JWT_SECRET`. The Airflow database password
must be URL-safe because it is interpolated into the local SQLAlchemy URL. On Linux set
`AIRFLOW_UID` to `id -u` and `DOCKER_GID` to the group owning `/var/run/docker.sock`; Docker Desktop
users normally use the documented local defaults. The Docker socket is mounted only into the
scheduler so `DockerOperator` can start the isolated Dagster container. This is a trusted,
single-user development configuration, not a production security boundary.

The application PostgreSQL password is also used in the runtime-only Dagster container URL, so it
must be URL-safe or percent-encoded in `.env`.

## Initialize and run

```powershell
make airflow-init
make airflow-up
make airflow-verify
```

Equivalent Compose operations use `--env-file .env -f infrastructure/docker/compose.yaml
--profile airflow`. Initialization runs `airflow db migrate` once against the dedicated database.
It is safe to rerun after upgrades. `airflow-up` builds both isolated images, starts the API server,
scheduler and DAG processor, ensures the foundational PostgreSQL/MinIO stack is running, and waits
for health checks. Open `http://127.0.0.1:8080` unless `AIRFLOW_API_PORT` overrides it.

Airflow 3's local-only Simple Auth Manager generates the configured admin user's password on the
first API-server start and persists it in `airflow-config`. Read it locally with:

```powershell
docker compose --env-file .env -f infrastructure/docker/compose.yaml --profile airflow `
  exec airflow-api-server `
  cat /opt/airflow/config/simple_auth_manager_passwords.json.generated
```

Never publish that file or reuse this login outside local development. Use `make airflow-logs` for
component logs and `make airflow-stop` to stop Airflow while preserving its database, logs, and
login volume. The existing `make compose-down` stops the complete local stack without deleting
named volumes.

## DAGs and Dagster handoff

`runtime_smoke` is an unscheduled TaskFlow DAG used by `make airflow-verify`. Verification checks
the public health API, scheduler and DAG-processor heartbeats, zero import errors, discovery of both
planned DAGs, and an isolated smoke execution.

`dagster_bounded_batch` is also unscheduled. A manual trigger accepts an `orders` dataset and one
canonical UUID. Its Docker task starts `batch-ingestion/dagster:1.0.0` on the Compose network and
passes only `--dataset` and `--batch-id` to the Dagster CLI. PostgreSQL/MinIO credentials and the
validation-rule list resolve at task runtime from environment-backed Airflow Variables; they are
not stored in the DAG. Dagster performs its own strict CLI validation, blocking checks, and safe
curated publication.

The Airflow quick-start shape and Simple Auth Manager are intended only for learning and local
testing. Production deployment requires a production auth manager, secret backend, hardened task
isolation, and a deployment model supported for that environment.
