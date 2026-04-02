"""
Lineage tracker: records pipeline runs to a local SQLite database.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_DEFAULT_DB = Path(os.environ.get("LINEAGE_DB_PATH", "lineage.db"))

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS lineage_runs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL,
    source_table  TEXT NOT NULL,
    target_table  TEXT NOT NULL,
    timestamp     TEXT NOT NULL,
    rows_in       INTEGER NOT NULL,
    rows_out      INTEGER NOT NULL,
    contract_version TEXT NOT NULL,
    validation_status TEXT NOT NULL,
    source_files  TEXT NOT NULL
);
"""


class LineageTracker:
    """
    Records and queries pipeline lineage stored in a local SQLite database.

    Each pipeline run is recorded as a row in the `lineage_runs` table.
    """

    def __init__(self, db_path: str | Path | None = None) -> None:
        """
        Args:
            db_path: Path to the SQLite database file. Defaults to LINEAGE_DB_PATH
                     env variable or 'lineage.db'.
        """
        self.db_path = Path(db_path) if db_path else _DEFAULT_DB
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self) -> None:
        """Create the lineage table if it does not exist."""
        with self._connect() as conn:
            conn.executescript(_SCHEMA_SQL)
        logger.debug("Lineage DB initialized at: %s", self.db_path)

    def record(
        self,
        source_table: str,
        target_table: str,
        rows_in: int,
        rows_out: int,
        contract_version: str,
        validation_status: str,
        source_files: list[str] | None = None,
        run_id: str | None = None,
    ) -> str:
        """
        Record a pipeline run to the lineage database.

        Args:
            source_table: Name of the source data table/layer.
            target_table: Name of the target data table/layer.
            rows_in: Number of rows ingested from source.
            rows_out: Number of rows written to target.
            contract_version: Version of the contract used for validation.
            validation_status: 'passed' or 'failed'.
            source_files: List of source file paths processed.
            run_id: Optional custom run identifier; auto-generated if None.

        Returns:
            The run_id for this lineage record.
        """
        import uuid

        run_id = run_id or str(uuid.uuid4())
        timestamp = datetime.now(timezone.utc).isoformat()
        files_json = json.dumps(source_files or [])

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO lineage_runs
                    (run_id, source_table, target_table, timestamp,
                     rows_in, rows_out, contract_version, validation_status, source_files)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    source_table,
                    target_table,
                    timestamp,
                    rows_in,
                    rows_out,
                    contract_version,
                    validation_status,
                    files_json,
                ),
            )

        logger.info(
            "Lineage recorded: %s -> %s | rows %d->%d | status=%s | run_id=%s",
            source_table,
            target_table,
            rows_in,
            rows_out,
            validation_status,
            run_id,
        )
        return run_id

    def get_all_runs(self) -> list[dict[str, Any]]:
        """Return all recorded lineage runs as a list of dicts."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM lineage_runs ORDER BY timestamp DESC"
            ).fetchall()
        return [dict(row) for row in rows]

    def get_runs_for_table(self, table_name: str) -> list[dict[str, Any]]:
        """Return all runs where source_table or target_table matches."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM lineage_runs
                WHERE source_table = ? OR target_table = ?
                ORDER BY timestamp DESC
                """,
                (table_name, table_name),
            ).fetchall()
        return [dict(row) for row in rows]

    def get_lineage_graph(self) -> dict[str, Any]:
        """
        Build a DAG representation of the pipeline lineage.

        Returns:
            A dict with 'nodes' (table names) and 'edges' (source->target links
            with aggregated stats).
        """
        runs = self.get_all_runs()
        nodes: set[str] = set()
        edges: dict[tuple[str, str], dict[str, Any]] = {}

        for run in runs:
            src = run["source_table"]
            tgt = run["target_table"]
            nodes.add(src)
            nodes.add(tgt)

            key = (src, tgt)
            if key not in edges:
                edges[key] = {
                    "source": src,
                    "target": tgt,
                    "run_count": 0,
                    "last_run": run["timestamp"],
                    "last_status": run["validation_status"],
                    "total_rows_in": 0,
                    "total_rows_out": 0,
                }
            edges[key]["run_count"] += 1
            edges[key]["total_rows_in"] += run["rows_in"]
            edges[key]["total_rows_out"] += run["rows_out"]
            # Keep the most recent timestamp
            if run["timestamp"] > edges[key]["last_run"]:
                edges[key]["last_run"] = run["timestamp"]
                edges[key]["last_status"] = run["validation_status"]

        return {
            "nodes": sorted(nodes),
            "edges": list(edges.values()),
        }
