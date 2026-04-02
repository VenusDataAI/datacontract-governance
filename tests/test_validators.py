"""Tests for contract, schema, and quality validators."""

from __future__ import annotations

import pytest
import pandas as pd
from pathlib import Path

from validators.contract_validator import ContractValidator, ContractBreachError
from validators.schema_validator import SchemaValidator
from validators.quality_validator import QualityValidator, QualityReport


# --- Fixtures ----------------------------------------------------------------

@pytest.fixture
def bronze_contract_path() -> Path:
    return Path("contracts/bronze/orders_bronze.yaml")


@pytest.fixture
def silver_contract_path() -> Path:
    return Path("contracts/silver/orders_silver.yaml")


@pytest.fixture
def gold_contract_path() -> Path:
    return Path("contracts/gold/orders_gold.yaml")


@pytest.fixture
def valid_bronze_df() -> pd.DataFrame:
    return pd.DataFrame({
        "order_id": ["ORD001", "ORD002", "ORD003"],
        "customer_id": ["CUST1", "CUST2", "CUST3"],
        "order_date": ["2024-01-01", "2024-01-02", "2024-01-03"],
        "status": ["PENDING", "CONFIRMED", "SHIPPED"],
        "total_amount": ["100.0", "200.0", "300.0"],
        "product_ids": ["P1,P2", "P3", "P4,P5,P6"],
        "region": ["US", "EU", "APAC"],
    })


@pytest.fixture
def valid_silver_df() -> pd.DataFrame:
    return pd.DataFrame({
        "order_id": ["ORD001", "ORD002", "ORD003"],
        "customer_id": ["CUST1", "CUST2", "CUST3"],
        "order_date": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
        "status": ["PENDING", "CONFIRMED", "SHIPPED"],
        "total_amount": [100.0, 200.0, 300.0],
        "product_ids": ["P1,P2", "P3", "P4,P5"],
        "region": ["US", "EU", "APAC"],
        "_ingested_at": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
        "_source_file": ["file1.parquet", "file2.parquet", "file3.parquet"],
        "_row_hash": ["abc123", "def456", "ghi789"],
        "_processed_at": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
    })


@pytest.fixture
def valid_gold_df() -> pd.DataFrame:
    return pd.DataFrame({
        "region": ["US", "EU", "APAC"],
        "order_date": ["2024-01-01", "2024-01-01", "2024-01-01"],
        "status": ["PENDING", "CONFIRMED", "SHIPPED"],
        "order_count": [10, 20, 15],
        "total_revenue": [1000.0, 2000.0, 1500.0],
        "avg_order_value": [100.0, 100.0, 100.0],
        "unique_customers": [8, 18, 12],
        "_aggregated_at": pd.to_datetime(["2024-01-01", "2024-01-01", "2024-01-01"]),
    })


# --- SchemaValidator Tests ---------------------------------------------------

class TestSchemaValidator:
    def test_valid_schema_passes(self, valid_bronze_df):
        schema_def = [
            {"name": "order_id", "type": "string", "required": True},
            {"name": "customer_id", "type": "string", "required": True},
            {"name": "order_date", "type": "string", "required": True},
            {"name": "status", "type": "string", "required": True},
        ]
        validator = SchemaValidator(schema_def)
        errors = validator.validate(valid_bronze_df)
        assert errors == []

    def test_missing_required_column(self, valid_bronze_df):
        schema_def = [
            {"name": "order_id", "type": "string", "required": True},
            {"name": "missing_column", "type": "string", "required": True},
        ]
        validator = SchemaValidator(schema_def)
        errors = validator.validate(valid_bronze_df)
        assert len(errors) == 1
        assert "missing_column" in errors[0]

    def test_missing_optional_column_is_ok(self, valid_bronze_df):
        schema_def = [
            {"name": "order_id", "type": "string", "required": True},
            {"name": "nonexistent_optional", "type": "string", "required": False},
        ]
        validator = SchemaValidator(schema_def)
        errors = validator.validate(valid_bronze_df)
        assert errors == []

    def test_null_in_required_column(self):
        df = pd.DataFrame({
            "order_id": ["ORD001", None, "ORD003"],
            "customer_id": ["C1", "C2", "C3"],
        })
        schema_def = [
            {"name": "order_id", "type": "string", "required": True},
            {"name": "customer_id", "type": "string", "required": True},
        ]
        validator = SchemaValidator(schema_def)
        errors = validator.validate(df)
        assert any("order_id" in e for e in errors)


# --- QualityValidator Tests --------------------------------------------------

class TestQualityValidator:
    def test_not_null_rule_passes(self):
        df = pd.DataFrame({"col": ["a", "b", "c"]})
        rules = [{"name": "col_not_null", "column": "col", "type": "not_null", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1
        assert report.failed == 0

    def test_not_null_rule_fails(self):
        df = pd.DataFrame({"col": ["a", None, "c"]})
        rules = [{"name": "col_not_null", "column": "col", "type": "not_null", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.failed == 1
        assert report.rule_results[0].failing_row_count == 1

    def test_unique_rule_passes(self):
        df = pd.DataFrame({"col": ["a", "b", "c"]})
        rules = [{"name": "col_unique", "column": "col", "type": "unique", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1

    def test_unique_rule_fails(self):
        df = pd.DataFrame({"col": ["a", "a", "c"]})
        rules = [{"name": "col_unique", "column": "col", "type": "unique", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.failed == 1

    def test_accepted_values_passes(self):
        df = pd.DataFrame({"status": ["PENDING", "CONFIRMED", "SHIPPED"]})
        rules = [{
            "name": "status_vals",
            "column": "status",
            "type": "accepted_values",
            "severity": "error",
            "config": {"values": ["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED"]},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1

    def test_accepted_values_fails(self):
        df = pd.DataFrame({"status": ["PENDING", "BOGUS", "SHIPPED"]})
        rules = [{
            "name": "status_vals",
            "column": "status",
            "type": "accepted_values",
            "severity": "error",
            "config": {"values": ["PENDING", "CONFIRMED", "SHIPPED"]},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.failed == 1

    def test_min_rule_passes(self):
        df = pd.DataFrame({"amount": [10.0, 20.0, 30.0]})
        rules = [{
            "name": "amount_min",
            "column": "amount",
            "type": "min",
            "severity": "warning",
            "config": {"value": 0.0},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1

    def test_min_rule_fails(self):
        df = pd.DataFrame({"amount": [-5.0, 20.0, 30.0]})
        rules = [{
            "name": "amount_min",
            "column": "amount",
            "type": "min",
            "severity": "warning",
            "config": {"value": 0.0},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.warnings == 1

    def test_max_rule_passes(self):
        df = pd.DataFrame({"amount": [10.0, 20.0, 30.0]})
        rules = [{
            "name": "amount_max",
            "column": "amount",
            "type": "max",
            "severity": "warning",
            "config": {"value": 100.0},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1

    def test_max_rule_fails(self):
        df = pd.DataFrame({"amount": [10.0, 200.0, 30.0]})
        rules = [{
            "name": "amount_max",
            "column": "amount",
            "type": "max",
            "severity": "warning",
            "config": {"value": 100.0},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.warnings == 1

    def test_regex_rule_passes(self):
        df = pd.DataFrame({"code": ["US", "EU", "APAC"]})
        rules = [{
            "name": "code_regex",
            "column": "code",
            "type": "regex",
            "severity": "error",
            "config": {"pattern": r"^[A-Z]+$"},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.passed == 1

    def test_regex_rule_fails(self):
        df = pd.DataFrame({"code": ["US", "eu123", "APAC"]})
        rules = [{
            "name": "code_regex",
            "column": "code",
            "type": "regex",
            "severity": "error",
            "config": {"pattern": r"^[A-Z]+$"},
        }]
        report = QualityValidator(rules).validate(df)
        assert report.failed == 1

    def test_missing_column_returns_failure(self):
        df = pd.DataFrame({"other_col": [1, 2, 3]})
        rules = [{"name": "col_not_null", "column": "nonexistent", "type": "not_null", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.failed == 1

    def test_quality_report_is_clean_when_no_errors(self):
        df = pd.DataFrame({"col": ["a", "b"]})
        rules = [{"name": "col_not_null", "column": "col", "type": "not_null", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.is_clean is True

    def test_quality_report_not_clean_on_error(self):
        df = pd.DataFrame({"col": ["a", None]})
        rules = [{"name": "col_not_null", "column": "col", "type": "not_null", "severity": "error"}]
        report = QualityValidator(rules).validate(df)
        assert report.is_clean is False


# --- ContractValidator Tests -------------------------------------------------

class TestContractValidator:
    def test_loads_bronze_contract(self, bronze_contract_path):
        v = ContractValidator(bronze_contract_path)
        assert v.contract.id == "orders_bronze_v1"
        assert v.contract.metadata.layer == "bronze"

    def test_loads_silver_contract(self, silver_contract_path):
        v = ContractValidator(silver_contract_path)
        assert v.contract.id == "orders_silver_v1"

    def test_loads_gold_contract(self, gold_contract_path):
        v = ContractValidator(gold_contract_path)
        assert v.contract.id == "orders_gold_v1"

    def test_valid_bronze_df_passes(self, bronze_contract_path, valid_bronze_df):
        v = ContractValidator(bronze_contract_path)
        report = v.validate(valid_bronze_df, raise_on_error=False)
        assert report.is_clean

    def test_missing_required_column_raises(self, bronze_contract_path):
        df = pd.DataFrame({"order_id": ["ORD001"]})  # missing customer_id, etc.
        v = ContractValidator(bronze_contract_path)
        with pytest.raises(ContractBreachError):
            v.validate(df, raise_on_error=True)

    def test_contract_breach_error_has_context(self, silver_contract_path, valid_silver_df):
        # Make invalid status
        df = valid_silver_df.copy()
        df["status"] = "INVALID_STATUS"
        v = ContractValidator(silver_contract_path)
        with pytest.raises(ContractBreachError) as exc_info:
            v.validate(df, raise_on_error=True)
        err = exc_info.value
        assert err.contract_id == "orders_silver_v1"
        assert err.layer == "silver"
        assert len(err.failed_rules) > 0

    def test_no_raise_on_error_false(self, silver_contract_path, valid_silver_df):
        df = valid_silver_df.copy()
        df["status"] = "INVALID"
        v = ContractValidator(silver_contract_path)
        report = v.validate(df, raise_on_error=False)
        assert report.failed > 0

    def test_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            ContractValidator("contracts/nonexistent/fake.yaml")
