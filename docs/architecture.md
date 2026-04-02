# DataContract-Driven Lakehouse Governance -- Architecture

## Overview

This framework enforces data quality and governance across a medallion lakehouse
architecture (Bronze -> Silver -> Gold) using machine-readable data contracts.
Every pipeline run validates its output against the contract before writing data.

## System Architecture

```mermaid
flowchart TD
    subgraph Sources["Data Sources"]
        API["Orders API"]
        DB["Operational DB"]
        S3["Object Storage (S3/ADLS)"]
    end

    subgraph Bronze["Bronze Layer (raw/parquet)"]
        B_PAR["orders_bronze.parquet"]
        B_CON["orders_bronze.yaml\n(DataContract)"]
    end

    subgraph Silver["Silver Layer (cleansed/parquet)"]
        S_PAR["orders_silver.parquet"]
        S_CON["orders_silver.yaml\n(DataContract)"]
    end

    subgraph Gold["Gold Layer (aggregated/parquet)"]
        G_PAR["orders_gold.parquet"]
        G_CON["orders_gold.yaml\n(DataContract)"]
    end

    subgraph Pipelines["Pipelines"]
        B2S["bronze_to_silver.py\n- Dedup by composite key\n- Type casting\n- Null handling\n- Add _row_hash, _source_file"]
        S2G["silver_to_gold.py\n- Business aggregations\n- region x date x status grain"]
    end

    subgraph Validators["Validators"]
        CV["ContractValidator"]
        SV["SchemaValidator"]
        QV["QualityValidator"]
    end

    subgraph Governance["Governance"]
        LT["LineageTracker\n(SQLite lineage.db)"]
        ALT["ContractBreachNotifier\n(Slack webhook)"]
    end

    subgraph CI["CI/CD"]
        GHA["GitHub Actions\nquality_gate.yml"]
        ADO["Azure DevOps\nazure-pipelines.yml"]
    end

    API --> B_PAR
    DB --> B_PAR
    S3 --> B_PAR

    B_PAR --> B2S
    B_CON -.->|validates output| B2S
    B2S --> S_PAR
    S_CON -.->|validates output| B2S

    S_PAR --> S2G
    S_CON -.->|source contract| S2G
    S2G --> G_PAR
    G_CON -.->|validates output| S2G

    B2S --> CV
    S2G --> CV
    CV --> SV
    CV --> QV

    CV -->|on breach| ALT
    B2S --> LT
    S2G --> LT

    GHA -->|on PR| Validators
    ADO -->|on commit| Validators
```

## Component Details

### Data Contracts (YAML)

Each contract is a YAML file following the [datacontract.com](https://datacontract.com) spec format. Contracts define:

| Field | Description |
|---|---|
| `schema` | Column names, types, nullability, descriptions |
| `quality.rules` | Named quality rules with severity (error/warning) |
| `sla` | Freshness hours, row count drift %, completeness % |
| `composite_key` | Columns used for deduplication |
| `metadata` | Layer, owner, source system, tags |

### Validators

```
ContractValidator
+-- loads YAML contract -> DataContract (Pydantic v2 model)
+-- SchemaValidator -> checks columns, types, nullability
+-- QualityValidator -> evaluates all quality rules
    +-- returns QualityReport (passed, failed, warnings, per-rule details)
```

On error-severity failures, `ContractBreachError` is raised with full context
(contract_id, layer, failed rules, offending row sample).

### Pipelines

**Bronze -> Silver** (`bronze_to_silver.py`):
1. Read all `.parquet` files from `data/bronze/`
2. Add `_source_file` metadata column
3. Drop rows with null composite key values
4. Deduplicate by composite key (keep last)
5. Cast types: dates -> timestamp, amounts -> float
6. Compute `_row_hash` (MD5 of non-metadata columns)
7. Validate against silver contract -> abort on breach
8. Write to `data/silver/`

**Silver -> Gold** (`silver_to_gold.py`):
1. Read silver parquet
2. Aggregate by `region x order_date (day) x status`
3. Compute: order_count, total_revenue, avg_order_value, unique_customers
4. Validate against gold contract -> abort on breach
5. Write to `data/gold/`

### Lineage Tracker

Persists to `lineage.db` (SQLite). Schema:

```sql
lineage_runs (
    id, run_id, source_table, target_table,
    timestamp, rows_in, rows_out,
    contract_version, validation_status, source_files
)
```

Exposes `get_lineage_graph()` -> DAG dict with nodes and edges.

### Contract Breach Notifier

Sends a Slack Block Kit message containing:
- Contract name and layer
- Timestamp
- List of failed rules (up to 10)
- First 3 offending rows as JSON

Requires `SLACK_WEBHOOK_URL` env variable.

## Configuration

All paths and settings are driven by environment variables:

| Variable | Default | Description |
|---|---|---|
| `BRONZE_PATH` | `data/bronze` | Bronze parquet directory |
| `SILVER_PATH` | `data/silver` | Silver parquet directory |
| `GOLD_PATH` | `data/gold` | Gold parquet directory |
| `CONTRACTS_PATH` | `contracts` | Contracts root directory |
| `LINEAGE_DB_PATH` | `lineage.db` | SQLite lineage DB path |
| `SLACK_WEBHOOK_URL` | `` | Slack webhook for alerts |
| `ALERTS_ENABLED` | `true` | Toggle alerting on/off |
| `LOG_LEVEL` | `INFO` | Python logging level |

## Data Flow

```
Source -> [bronze/*.parquet] -> bronze_to_silver.py -> [silver/*.parquet] -> silver_to_gold.py -> [gold/*.parquet]
                                     |                                          |
                               ContractValidator                          ContractValidator
                                     |                                          |
                               LineageTracker <-------------------------------- LineageTracker
                                     |
                           ContractBreachNotifier (Slack)
```
