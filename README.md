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

`DFO_ENVIRONMENT` selects where landing downloads and exports are written and which warehouse Dagster and dbt use: `local` uses `data/landing` and `data/exports` and the DuckDB database at `DUCKDB_PATH`, and `dev` and `prod` use the stores `LANDING_STORE_URI` and `EXPORT_STORE_URI` name, such as their project's GCS landing and export buckets, and the BigQuery project `BIGQUERY_PROJECT_ID` names. Definitions and dbt fail to load when it is unset or not one of these. After changing it, delete `dbt/target` and `src/dfo_pipelines/defs/.local_defs_state`, since Dagster reuses a cached dbt manifest parsed for the other environment. The tests set it to `local` themselves.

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

Automation runs through one sensor, `automation_condition_sensor`. On a new local instance it starts stopped, because `.env.example` sets `AUTOMATION_SENSOR_DEFAULT_STATUS=STOPPED`. Materialize what you need by hand, or start the sensor under Automation in the Dagster UI to run every pipeline. Its state is kept in `DAGSTER_HOME`, so it stays as you left it across `dg dev` restarts.

On a fresh environment, materialize the dbt seeds, and any other asset with no parents, once by hand. `eager()` never builds an asset with no parents, so nothing downstream of them automates until they exist.

Each observation of an OECD bulk file is compared with the one before it, so the five sources that read these files use the `oecd_observation` pool and are observed one at a time. Dagster leaves pools unlimited by default, so these observations fail unless the instance sets the `oecd_observation` limit to 1. `.dagster_home/dagster.yaml` sets one slot for the local instance, where a run killed during an observation keeps the slot until it is freed in the concurrency settings of the Dagster UI. Every Dagster+ deployment needs a limit of 1 on `oecd_observation` in its concurrency settings.

### Ingestion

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

# Audit the GitHub workflows
uv run zizmor --offline .github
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

## Deploying

A push to `main` triggers the deploy workflow, which deploys to Dagster+ Serverless. The deploy fails if the code location doesn't load.

### Rotating the service account key

```bash
gcloud iam service-accounts keys create ~/dfo-pipelines-prod-key.json \
  --iam-account=dfo-pipelines@prod-fin-observatory.iam.gserviceaccount.com
PIPELINES_SERVICE_ACCOUNT_KEY_BASE64="$(base64 -i ~/dfo-pipelines-prod-key.json)" \
  uv run dg plus create env PIPELINES_SERVICE_ACCOUNT_KEY_BASE64 --from-local-env --scope full
rm ~/dfo-pipelines-prod-key.json
```

Then trigger the deploy workflow. Once a run has succeeded on the new key, disable and delete the old one.

## License

The code in this repository is licensed under the MIT License ([LICENSE](LICENSE)). The data the pipelines download and publish stays under each publisher's terms, recorded in every dataset's provenance.
