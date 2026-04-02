"""Tests for bronze-to-silver and silver-to-gold pipelines."""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pytest

from validators.contract_validator import ContractBreachError


@pytest.fixture
def temp_data_dir(tmp_path):
    """Create a temp directory with bronze/silver/gold subdirs."""
    (tmp_path / "bronze").mkdir()
    (tmp_path / "silver").mkdir()
    (tmp_path / "gold").mkdir()
    return tmp_path


@pytest.fixture
def bronze_parquet(temp_data_dir) -> Path:
    """Write a valid bronze parquet into the temp bronze dir."""
    df = pd.DataFrame({
        "order_id": ["ORD001", "ORD002", "ORD003", "ORD002"],  # ORD002 is a dupe
        "customer_id": ["CUST1", "CUST2", "CUST3", "CUST2"],
        "order_date": ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-02"],
        "status": ["PENDING", "CONFIRMED", "SHIPPED", "CONFIRMED"],
        "total_amount": ["100.0", "200.0", "300.0", "200.0"],
        "product_ids": ["P1", "P2", "P3", "P2"],
        "region": ["US", "EU", "APAC", "EU"],
    })
    path = temp_data_dir / "bronze" / "orders_test.parquet"
    df.to_parquet(path, index=False)
    return path


@pytest.fixture(autouse=True)
def set_env_vars(temp_data_dir, monkeypatch):
    monkeypatch.setenv("BRONZE_PATH", str(temp_data_dir / "bronze"))
    monkeypatch.setenv("SILVER_PATH", str(temp_data_dir / "silver"))
    monkeypatch.setenv("GOLD_PATH", str(temp_data_dir / "gold"))
    monkeypatch.setenv("CONTRACTS_PATH", "contracts")
    monkeypatch.setenv("LINEAGE_DB_PATH", str(temp_data_dir / "lineage.db"))


class TestBronzeToSilver:
    def test_pipeline_runs_successfully(self, bronze_parquet):
        """Pipeline should run without errors on valid data."""
        import pipelines.bronze_to_silver as b2s
        result = b2s.run()
        assert isinstance(result, pd.DataFrame)
        assert len(result) > 0

    def test_deduplication_removes_duplicate_rows(self, bronze_parquet):
        """Pipeline must deduplicate by composite key (order_id)."""
        import pipelines.bronze_to_silver as b2s
        result = b2s.run()
        # ORD002 was duplicated -> should appear only once
        assert result["order_id"].duplicated().sum() == 0
        assert len(result) == 3

    def test_metadata_columns_added(self, bronze_parquet):
        """Pipeline must add _row_hash, _source_file, _processed_at."""
        import pipelines.bronze_to_silver as b2s
        result = b2s.run()
        for col in ["_row_hash", "_source_file", "_processed_at"]:
            assert col in result.columns, f"Missing metadata column: {col}"

    def test_type_casting_applied(self, bronze_parquet):
        """total_amount should be numeric after casting."""
        import pipelines.bronze_to_silver as b2s
        result = b2s.run()
        assert pd.api.types.is_float_dtype(result["total_amount"])

    def test_no_bronze_files_raises(self, temp_data_dir):
        """No bronze parquet -> FileNotFoundError."""
        import pipelines.bronze_to_silver as b2s
        with pytest.raises(FileNotFoundError):
            b2s.run()

    def test_row_hash_column_unique(self, bronze_parquet):
        """_row_hash must be unique after dedup."""
        import pipelines.bronze_to_silver as b2s
        result = b2s.run()
        assert result["_row_hash"].nunique() == len(result)


class TestSilverToGold:
    def _write_silver(self, temp_data_dir) -> Path:
        """Write a valid silver parquet for gold pipeline tests."""
        df = pd.DataFrame({
            "order_id": ["ORD001", "ORD002", "ORD003"],
            "customer_id": ["CUST1", "CUST2", "CUST3"],
            "order_date": pd.to_datetime(["2024-01-01", "2024-01-01", "2024-01-02"]),
            "status": ["PENDING", "CONFIRMED", "SHIPPED"],
            "total_amount": [100.0, 200.0, 300.0],
            "product_ids": ["P1", "P2", "P3"],
            "region": ["US", "EU", "US"],
            "_ingested_at": pd.to_datetime(["2024-01-01", "2024-01-01", "2024-01-02"]),
            "_source_file": ["f1.parquet", "f2.parquet", "f3.parquet"],
            "_row_hash": ["h1", "h2", "h3"],
            "_processed_at": pd.to_datetime(["2024-01-01", "2024-01-01", "2024-01-02"]),
        })
        path = temp_data_dir / "silver" / "orders_silver.parquet"
        df.to_parquet(path, index=False)
        return path

    def test_pipeline_runs_successfully(self, temp_data_dir):
        import pipelines.silver_to_gold as s2g
        self._write_silver(temp_data_dir)
        result = s2g.run()
        assert isinstance(result, pd.DataFrame)
        assert len(result) > 0

    def test_aggregation_columns_present(self, temp_data_dir):
        import pipelines.silver_to_gold as s2g
        self._write_silver(temp_data_dir)
        result = s2g.run()
        for col in ["region", "order_date", "status", "order_count", "total_revenue", "avg_order_value"]:
            assert col in result.columns

    def test_aggregation_row_counts(self, temp_data_dir):
        import pipelines.silver_to_gold as s2g
        self._write_silver(temp_data_dir)
        result = s2g.run()
        # 3 orders: US/2024-01-01/PENDING, EU/2024-01-01/CONFIRMED, US/2024-01-02/SHIPPED
        assert len(result) == 3

    def test_silver_not_found_raises(self, temp_data_dir):
        import pipelines.silver_to_gold as s2g
        with pytest.raises(FileNotFoundError):
            s2g.run()
