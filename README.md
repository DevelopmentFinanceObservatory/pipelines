# dfo-pipelines

Data pipelines for the [Development Finance Observatory](https://developmentfinance.org). Each pipeline downloads a source's data from its publisher, standardises its countries, codes and units, and ingests it into the DFO's knowledge graph, which is built on [Data Commons](https://datacommons.org/).

## Installation

This project uses [uv](https://docs.astral.sh/uv/) for dependency management. Install uv first, and `uv sync` installs the Python version the project needs along with its dependencies. `dbt deps` then installs the dbt packages the models use.

```bash
uv sync
uv run dbt deps --project-dir dbt --profiles-dir dbt
```

## Configuration

Copy the example environment file, [`.env.example`](.env.example), and fill in the values.

```bash
cp .env.example .env
```

`DFO_ENVIRONMENT` selects where landing downloads and exports are written and which warehouse Dagster and dbt use: `local` uses `data/landing` and `data/exports` and the DuckDB database at `DUCKDB_PATH`, and `dev` uses the stores `LANDING_STORE_URI` and `EXPORT_STORE_URI` name, such as the dev project's GCS landing and export buckets, and the BigQuery project `BIGQUERY_PROJECT_ID` names. Definitions and dbt fail to load when it is unset or not one of these. After changing it, delete `dbt/target` and `src/dfo_pipelines/defs/.local_defs_state`, since Dagster reuses a cached dbt manifest parsed for the other environment. The tests set it to `local` themselves.

## Project structure

- `src/dfo_pipelines/`: Python package
  - `definitions.py`: Dagster entry point and resource bindings
  - `defs/`: Dagster definitions, one folder per pipeline
  - `orchestration/`: Dagster code shared across pipelines
  - `resources/`: Dagster resources, one module per external system the pipelines use
  - `extraction/`: Dagster-free code for the sources
  - `data_commons/`: Data Commons export bundles and MCF
- `dbt/`: dbt models, from staging (`stg_`) through intermediate (`int_`) to the Data Commons schema (`dc_`)
- `docs/`: how each source is transformed, one directory per dataset
- `tests/`: Python tests
- `data/`: downloads as sources delivered them (`landing/`), exported bundles (`exports/`) and, by default, the DuckDB database (`dfo.duckdb`)

## Running Dagster

This project uses [Dagster](https://docs.dagster.io/) for pipeline orchestration. Start the Dagster UI, then open http://localhost:3000.

```bash
uv run dg dev
```

### Automation

Each source is observed on a schedule, and the eager assets downstream of it rerun when it publishes new data. The shared conditions are in `src/dfo_pipelines/orchestration/automation.py`, which also explains why an asset waits while a blocking check on one of its parents has failed.

Automation runs through one sensor, `automation_condition_sensor`. On a new local instance it starts stopped, because `.env.example` sets `AUTOMATION_SENSOR_DEFAULT_STATUS=STOPPED`. It also starts stopped in a Dagster+ branch deployment, where a running sensor would ingest every new export into the graph named by the deployment's variables, unless `AUTOMATION_SENSOR_DEFAULT_STATUS` says otherwise. Materialize what you need by hand, or start the sensor under Automation in the Dagster UI to run every pipeline. Its state is kept in `DAGSTER_HOME`, so it stays as you left it across `dg dev` restarts.

On a fresh environment, materialize the dbt seeds, and any other asset with no parents, once by hand. `eager()` never builds an asset with no parents, so nothing downstream of them automates until they exist.

### Ingestion

Each `*_dc_ingestion` asset runs after its pipeline's `*_dc_export` asset materializes, so an export that fails or is held by a failed blocking check loads nothing into the graph. The asset first waits up to six hours for any ACTIVE or QUEUED execution of the ingestion workflow to finish, and fails without uploading if one does not. It then syncs the bundle into the import's folder in the ingestion bucket, starts the workflow, and waits up to six hours more for the workflow to finish. The materialization fails if the workflow fails, is cancelled, or runs past that limit, so a successful materialization means the graph holds the release.

Every ingestion rewrites the shared graph, so all ingestion assets use the `dc_ingestion` pool and run one at a time. Dagster leaves pools unlimited by default, so an ingestion fails before uploading anything unless the instance sets the `dc_ingestion` limit to 1. `.dagster_home/dagster.yaml` sets one slot for the local instance. Each Dagster+ deployment needs a limit of 1 on `dc_ingestion`, with op granularity, in its concurrency settings.

The identity that starts the ingestion workflow also needs `roles/workflows.viewer`. Each `*_dc_ingestion` asset reads the workflow's definition before it uploads the bundle, and stops if the workflow comes from a Data Commons Platform stack the installed dcp-tools can't start.

## Running dbt

The dbt models can also be built without Dagster. Run this from the repository root:

```bash
uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt
```

## Development

### Testing

```bash
# Python tests
uv run pytest

# Dagster definitions load cleanly
uv run dg check defs
```

CI builds the dbt models on empty source tables, so it checks only that the SQL runs. Before a release from `dev` to `main`, run every pipeline the release changes with `DFO_ENVIRONMENT=dev`, on the commit being released, and check that every blocking check passes.

### Code quality

```bash
# Lint Python
uv run ruff check .

# Format Python
uv run ruff format .

# Type check
uv run ty check

# Lint SQL
uv run --env-file .env sqlfluff lint dbt/models
```

### Pre-commit hooks

The hooks in `.pre-commit-config.yaml` are the checks CI's lint job runs, on every file. The sqlfluff hook needs `dbt deps` and a `.env` that sets `DUCKDB_PATH`, as above. To run the checks on each commit, install the hooks:

```bash
uv run pre-commit install
```

To run them on every file:

```bash
uv run pre-commit run --all-files
```

## License

The code in this repository is licensed under the MIT License ([LICENSE](LICENSE)). The data the pipelines download and publish stays under each publisher's terms, recorded in every dataset's provenance.
