# Multi-Source Batch Ingestion Framework

Day 19 adds structured Airflow lifecycle events, traceable rejected-row evidence, redacted JSON
logs and audited operator remediation. It builds on durable checkpoints, classified retries,
restart-safe MinIO handoffs and manifest-last reconciled publication.
No CI/CD is configured. See [local infrastructure](docs/design/local-infrastructure.md)
for setup, service endpoints and the outstanding live Docker verification.
See [metadata model](docs/design/metadata-model.md) for schema design, migrations,
transaction semantics and opt-in PostgreSQL integration tests.
See [canonical orders contract](docs/design/canonical-orders-contract.md) for field
types, conversion rules, partitioning, file sizing and schema compatibility.
See [MinIO manifests](docs/design/minio-manifests.md) for zone naming, retries,
checksum verification and PostgreSQL manifest registration.
See [source adapters](docs/design/source-adapters.md) for discovery, file identity,
CSV validation and stable bounded batch IDs.
See [HTTP/JSON adapter](docs/design/http-json-adapter.md) for cursor pagination, raw
response persistence, bounded retries, response validation and secret-free audit metadata.
See [PostgreSQL source adapter](docs/design/postgres-source-adapter.md) for deterministic
incremental windows, late-row overlap and safe watermark advancement.
See [source registry](docs/design/source-registry.md) for configuration precedence,
per-source limits, logical batch identity and duplicate registration behavior.
See [normalization pipeline](docs/design/normalization-pipeline.md) for source mappings,
conversion rules, rejected rows, staging Parquet and deterministic retry behavior.
See [data quality](docs/design/data-quality.md) for reusable rules, warning/blocking
thresholds, PostgreSQL summaries, rejected evidence and publication gating.
See [Dagster batch assets](docs/design/dagster-assets.md) for the isolated runtime,
asset graph, blocking checks, shared resources and bounded Airflow-facing CLI.
See [safe publication](docs/design/safe-publication.md) for count reconciliation,
temporary outputs, final manifests, compensation and atomic metadata transitions.
See [Airflow local runtime](docs/design/airflow-runtime.md) for isolated images, initialization,
local login, health verification, mounted DAGs and the bounded Dagster handoff.
See [main batch ingestion DAG](docs/design/main-batch-dag.md) for the scheduled stage graph, pools,
small-XCom contract, runtime configuration and end-to-end reconciliation procedure.
See [failure policy](docs/design/failure-policy.md) for error categories, retry bounds, attempt
persistence, terminal outcomes and failure-injection verification.
See [restart-safe recovery](docs/design/restart-safe-recovery.md) for durable boundaries, replay
modes, output verification and interruption behavior.
See [failure events and dead letters](docs/design/failure-events-dead-letter.md) for callback audit
events, trace identifiers, rejected-object layout, redaction and operator remediation.

## Prerequisites and setup

- CPython **3.12.x** with pip and venv; other Python minor versions are not supported.
- Git and GNU Make. On Windows, use PowerShell for setup and install GNU Make or use
  the Python command equivalents below. WSL is also suitable for a separate Linux setup.
- Docker Engine/Desktop with Linux containers and Compose v2 for local infrastructure.

Create an environment from the repository root on Windows:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev]"
Copy-Item .env.example .env  # Only if no local .env already exists.
```

On Linux/macOS:

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[dev]'
cp -n .env.example .env
```

Replace every environment placeholder locally before future services use it. The template
contains no working credentials. `.env` and `.env.*` are ignored except `.env.example`.
Never commit secrets or real source data. Environment files are not loaded automatically.

## Dependencies and supported runtime

`pyproject.toml` is the source of package metadata and exact direct dependency pins:
Requests 2.32.5 for future HTTP ingestion, Psycopg binary 3.2.10 for PostgreSQL,
MinIO 7.2.18 for object storage, PyArrow 26.0.1 for canonical Parquet files,
Ruff 0.14.4 and pytest 8.4.2 for development,
and setuptools 80.9.0 for builds. Transitive dependencies are resolved by pip;
these direct pins are not a fully locked dependency graph.

Airflow and Dagster are deliberately not installed in the shared environment.
Dagster has its own compatible pin and environment under `orchestration/dagster`;
the future Airflow service must define its own pins and constraints.
When updating a pin, resolve and validate it on Python 3.12 before committing the change.

## Local commands

Run from the repository root with the virtual environment active:

| Make target | Python equivalent / purpose |
| --- | --- |
| `make install-dev` | `python -m pip install -e ".[dev]"` |
| `make lint` | `python -m ruff check .` then `python -m ruff format --check .` |
| `make format` | `python -m ruff format .` |
| `make test-unit` | `python -m pytest tests/unit` |
| `make test-dagster` | Run isolated Dagster tests with `DAGSTER_PYTHON` |
| `make test-metadata` | PostgreSQL integration tests with `TEST_DATABASE_URL` |
| `make test-storage` | MinIO integration tests with `TEST_MINIO_*` variables |

Ruff uses Python 3.12 syntax, 100-character lines, four-space indentation, double
quotes, LF line endings and sorted imports. Lint checks do not modify files.

Tests use `test_*.py`, `test_*` functions and `Test*` classes. Place isolated tests
in `tests/unit`, service tests in `tests/integration`, failure/retry tests in
`tests/recovery`, and synthetic fixtures in `tests/fixtures`. Registered markers
are `unit`, `integration` and `recovery`; apply them explicitly when useful.
Unit tests must not require network access, databases or object storage. Share test
fixtures through `conftest.py` when needed. Unknown markers/configuration and warnings
fail validation. pytest exit code **5** means no tests were collected, not a passing suite.
Unit tests cover MinIO operations, retry/error handling, manifests and contracts.
Metadata unit checks validate migration assets; database integration tests cover
constraints, rollback, CRUD and concurrent workers with `TEST_DATABASE_URL` set.

`make compose-up` validates and builds `infrastructure/docker/compose.yaml`, waits
for health, and ensures all four MinIO buckets exist. `make compose-verify` checks
health and persistence across restart. `make compose-logs` follows logs, and
`make compose-down` stops the stack without deleting named volumes. Credentials
come from the ignored root `.env`; override `ENV_FILE` or `COMPOSE_FILE` as needed.

## Package layout and naming

| Directory | Responsibility |
| --- | --- |
| `app/ingestion` | Batch ingestion coordination |
| `app/connectors` | Source and destination adapters |
| `app/transformation` | Record transformations |
| `app/validation` | Data and schema validation |
| `app/recovery` | Retry and checkpoint behavior |
| `app/publication` | Reconciled manifest-last curated publication |
| `app/common` | Small shared utilities |
| `orchestration/airflow/dags` | Airflow smoke and bounded Dagster handoff DAGs |
| `infrastructure/airflow` | Pinned isolated Airflow runtime image |
| `orchestration/dagster/{assets,jobs,resources}` | Isolated Dagster batch graph |
| `infrastructure/{docker,postgres,minio}` | Future local service definitions |
| `monitoring/{prometheus,grafana}` | Future observability configuration |
| `tests/{unit,integration,recovery,fixtures}` | Tests and synthetic fixtures |
| `docs/{architecture,design}` | Architecture and design decisions |
| `scripts` | Developer and operational helpers |

The distribution name uses hyphens; Python imports use `app` (for example,
`app.connectors`). The current empty directories are reserved namespace packages;
setuptools discovers only `app` and its children, excluding tests and orchestrators.
Remove a directory's `.gitkeep` when its first real file is added.

Use `snake_case` for Python modules, functions, variables and test names;
`PascalCase` for classes; and `UPPER_SNAKE_CASE` for constants and environment
variables. Use descriptive domain names, type annotations on new public functions,
and concise docstrings for public behavior. Keep connectors independent of
orchestration frameworks and keep credentials out of source code and logs.
