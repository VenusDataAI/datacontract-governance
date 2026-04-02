"""Tests for lineage tracker and breach notifier."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from lineage.lineage_tracker import LineageTracker
from alerts.contract_breach_notifier import ContractBreachNotifier


# --- LineageTracker Tests ----------------------------------------------------

class TestLineageTracker:
    @pytest.fixture
    def tracker(self, tmp_path):
        return LineageTracker(db_path=tmp_path / "lineage.db")

    def test_record_creates_entry(self, tracker):
        run_id = tracker.record(
            source_table="orders_bronze",
            target_table="orders_silver",
            rows_in=100,
            rows_out=98,
            contract_version="1.0.0",
            validation_status="passed",
        )
        assert run_id is not None
        runs = tracker.get_all_runs()
        assert len(runs) == 1
        assert runs[0]["source_table"] == "orders_bronze"
        assert runs[0]["target_table"] == "orders_silver"

    def test_record_stores_all_fields(self, tracker):
        tracker.record(
            source_table="src",
            target_table="tgt",
            rows_in=50,
            rows_out=45,
            contract_version="2.0.0",
            validation_status="failed",
            source_files=["file1.parquet", "file2.parquet"],
        )
        runs = tracker.get_all_runs()
        assert runs[0]["rows_in"] == 50
        assert runs[0]["rows_out"] == 45
        assert runs[0]["contract_version"] == "2.0.0"
        assert runs[0]["validation_status"] == "failed"
        files = json.loads(runs[0]["source_files"])
        assert "file1.parquet" in files

    def test_get_runs_for_table(self, tracker):
        tracker.record("bronze", "silver", 100, 100, "1.0", "passed")
        tracker.record("silver", "gold", 100, 10, "1.0", "passed")
        tracker.record("bronze", "silver", 50, 50, "1.0", "passed")

        silver_runs = tracker.get_runs_for_table("silver")
        assert len(silver_runs) == 3  # silver is src or tgt in all 3

        bronze_runs = tracker.get_runs_for_table("bronze")
        assert len(bronze_runs) == 2

    def test_lineage_graph_nodes_and_edges(self, tracker):
        tracker.record("bronze", "silver", 100, 95, "1.0", "passed")
        tracker.record("silver", "gold", 95, 10, "1.0", "passed")

        graph = tracker.get_lineage_graph()
        assert "bronze" in graph["nodes"]
        assert "silver" in graph["nodes"]
        assert "gold" in graph["nodes"]
        assert len(graph["edges"]) == 2

    def test_lineage_graph_aggregates_runs(self, tracker):
        tracker.record("bronze", "silver", 100, 95, "1.0", "passed")
        tracker.record("bronze", "silver", 200, 190, "1.0", "passed")

        graph = tracker.get_lineage_graph()
        edge = graph["edges"][0]
        assert edge["run_count"] == 2
        assert edge["total_rows_in"] == 300

    def test_db_persists_across_instances(self, tmp_path):
        path = tmp_path / "lineage.db"
        t1 = LineageTracker(db_path=path)
        t1.record("A", "B", 10, 10, "1.0", "passed")

        t2 = LineageTracker(db_path=path)
        runs = t2.get_all_runs()
        assert len(runs) == 1


# --- ContractBreachNotifier Tests --------------------------------------------

class TestContractBreachNotifier:
    def test_sends_slack_on_breach(self, requests_mock):
        """Notifier should POST to Slack webhook with correct payload."""
        webhook_url = "https://hooks.slack.com/test/webhook"
        requests_mock.post(webhook_url, text="ok")

        notifier = ContractBreachNotifier(webhook_url=webhook_url, enabled=True)
        result = notifier.notify(
            contract_name="orders_silver_v1",
            layer="silver",
            failed_rules=[
                {
                    "rule_name": "status_accepted_values",
                    "column": "status",
                    "type": "accepted_values",
                    "message": "Bad value found",
                    "severity": "error",
                    "failing_row_count": 3,
                }
            ],
            offending_sample=[
                {"order_id": "ORD001", "status": "BAD_STATUS"},
            ],
        )
        assert result is True
        assert requests_mock.called

    def test_payload_contains_contract_name(self, requests_mock):
        webhook_url = "https://hooks.slack.com/test/webhook2"
        requests_mock.post(webhook_url, text="ok")

        notifier = ContractBreachNotifier(webhook_url=webhook_url, enabled=True)
        notifier.notify(
            contract_name="orders_gold_v1",
            layer="gold",
            failed_rules=[{"rule_name": "r", "column": "c", "type": "t", "message": "m"}],
        )
        request_body = json.loads(requests_mock.last_request.text)
        payload_str = json.dumps(request_body)
        assert "orders_gold_v1" in payload_str

    def test_no_webhook_returns_false(self):
        """Notifier with no webhook URL should return False gracefully."""
        notifier = ContractBreachNotifier(webhook_url="", enabled=True)
        result = notifier.notify("contract", "silver", [])
        assert result is False

    def test_disabled_returns_false(self):
        notifier = ContractBreachNotifier(
            webhook_url="https://hooks.slack.com/test", enabled=False
        )
        result = notifier.notify("contract", "silver", [])
        assert result is False

    def test_slack_request_error_returns_false(self, requests_mock):
        webhook_url = "https://hooks.slack.com/test/fail"
        requests_mock.post(webhook_url, exc=Exception("Connection error"))

        notifier = ContractBreachNotifier(webhook_url=webhook_url, enabled=True)
        result = notifier.notify("contract", "silver", [])
        assert result is False

    def test_offending_sample_in_payload(self, requests_mock):
        webhook_url = "https://hooks.slack.com/test/sample"
        requests_mock.post(webhook_url, text="ok")

        sample = [{"order_id": "BAD1", "status": "NOPE"}]
        notifier = ContractBreachNotifier(webhook_url=webhook_url, enabled=True)
        notifier.notify(
            "contract",
            "silver",
            [{"rule_name": "r", "column": "c", "type": "t", "message": "m"}],
            offending_sample=sample,
        )
        request_body = json.loads(requests_mock.last_request.text)
        payload_str = json.dumps(request_body)
        assert "BAD1" in payload_str
