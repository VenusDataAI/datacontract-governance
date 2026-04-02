# DataContract-Driven Lakehouse Governance Framework

A production-ready Python framework for enforcing data quality and governance
across a medallion lakehouse architecture (Bronze -> Silver -> Gold) using
machine-readable data contracts.

## Features

- **YAML Data Contracts** -- define schema, quality rules, SLAs, and ownership per layer
- **Automated Validation** -- schema and quality checks run before every pipeline write
- **Medallion Pipelines** -- deduplication, type casting, metadata enrichment
- **Lineage Tracking** -- every pipeline run recorded in SQLite with DAG querying
- **Slack Alerting** -- instant notifications on contract breaches with row samples
- **CI/CD Ready** -- GitHub Actions and Azure DevOps pipelines included
- **No Spark Required** -- runs locally with pandas + pyarrow

## Quickstart

```bash
# 1. Install dependencies
pip install -e ".[dev]"

# 2. Run the full test suite
pytest tests/ -v

# 3. Run end-to-end (requires bronze data in data/bronze/)
python -m pipelines.bronze_to_silver
python -m pipelines.silver_to_gold
```

## Project Structure

```
datacontract-governance/
+-- contracts/          # YAML data contracts per layer
|   +-- bronze/         # Raw ingestion contracts
|   +-- silver/         # Cleansed data contracts
|   +-- gold/           # Aggregated reporting contracts
+-- validators/         # Schema + quality validators
+-- pipelines/          # Bronze->Silver, Silver->Gold ETL
+-- lineage/            # SQLite-backed lineage tracker
+-- alerts/             # Slack breach notifier
+-- tests/              # Full pytest suite (>=80% coverage)
+-- ci/                 # Azure DevOps pipeline YAML
+-- docs/               # Architecture diagrams
+-- .github/workflows/  # GitHub Actions CI
```

## Contract Spec Reference

Each contract YAML follows this structure:

```yaml
dataContractSpecification: "0.9.3"
id: "orders_bronze_v1"

info:
  title: "Orders Bronze"
  version: "1.0.0"
  owner: "data-engineering@company.com"

schema:
  - name: "order_id"
    type: "string"       # string, integer, long, double, float, boolean, timestamp, date
    required: true       # triggers not-null schema check
    unique: true
    description: "..."

quality:
  rules:
    - name: "order_id_not_null"
      column: "order_id"
      type: "not_null"           # not_null | unique | accepted_values | min | max | regex
      severity: "error"          # error (blocks pipeline) | warning (logged only)
    - name: "status_values"
      column: "status"
      type: "accepted_values"
      severity: "error"
      config:
        values: ["PENDING", "CONFIRMED", "SHIPPED"]
    - name: "amount_min"
      column: "total_amount"
      type: "min"
      severity: "warning"
      config:
        value: 0.0

sla:
  freshness_hours: 4
  max_row_count_drift_pct: 20
  completeness_pct: 95

composite_key:
  - "order_id"

metadata:
  layer: "bronze"
  source_system: "orders-api"
  tags: ["orders", "raw"]
```

### Quality Rule Types

| Rule Type | Config Key | Description |
|---|---|---|
| `not_null` | -- | Column must not contain nulls |
| `unique` | -- | Column values must be unique |
| `accepted_values` | `values: [...]` | Values must be in the allowed set |
| `min` | `value: <number>` | Numeric values must be >= min |
| `max` | `value: <number>` | Numeric values must be <= max |
| `regex` | `pattern: "..."` | String values must match the regex |

### Severity Levels

- **`error`** -- Hard failure: pipeline aborts, breach notifier fires, lineage records `failed`
- **`warning`** -- Soft failure: logged and reported, pipeline continues

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `BRONZE_PATH` | `data/bronze` | Bronze parquet directory |
| `SILVER_PATH` | `data/silver` | Silver parquet directory |
| `GOLD_PATH` | `data/gold` | Gold parquet directory |
| `CONTRACTS_PATH` | `contracts` | Contracts root directory |
| `LINEAGE_DB_PATH` | `lineage.db` | SQLite lineage database path |
| `SLACK_WEBHOOK_URL` | *(empty)* | Slack incoming webhook URL |
| `ALERTS_ENABLED` | `true` | Enable/disable breach notifications |
| `LOG_LEVEL` | `INFO` | Python logging level |

## Running Pipelines

```python
from pipelines.bronze_to_silver import run as bronze_to_silver
from pipelines.silver_to_gold import run as silver_to_gold
from lineage.lineage_tracker import LineageTracker

tracker = LineageTracker()

# Bronze -> Silver
silver_df = bronze_to_silver(lineage_tracker=tracker)

# Silver -> Gold
gold_df = silver_to_gold(lineage_tracker=tracker)

# Inspect lineage DAG
graph = tracker.get_lineage_graph()
print(graph)
```

## Using the Validator Directly

```python
from validators.contract_validator import ContractValidator, ContractBreachError

validator = ContractValidator("contracts/silver/orders_silver.yaml")

try:
    report = validator.validate(my_dataframe)
    print(f"Passed: {report.passed}, Warnings: {report.warnings}")
except ContractBreachError as e:
    print(f"Contract breached: {e.failed_rules}")
```

## CI Integration

### GitHub Actions

The workflow at `.github/workflows/quality_gate.yml` triggers on PRs to `main`/`develop`:

1. Runs `pytest` with `--cov-fail-under=80`
2. Validates all YAML contracts in `contracts/`
3. Publishes test results and coverage

### Azure DevOps

The pipeline at `ci/azure-pipelines.yml` runs the same steps, publishing
results to the Azure DevOps test tab.

## Architecture

See [docs/architecture.md](docs/architecture.md) for the full Mermaid diagram
and component descriptions.

## License

MIT
