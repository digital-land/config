"""Tests for .github/scripts/retire_erroring_endpoints.py and its workflow."""

import csv
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(ROOT / ".github/scripts"))

from retire_erroring_endpoints import (  # noqa: E402
    RetireError,
    check_data_freshness,
    check_retired,
    check_rows,
    commit_label_for,
    restore_crlf,
    snapshot,
)

ENDPOINT_FIELDS = ["endpoint", "endpoint-url", "parameters", "plugin", "entry-date", "start-date", "end-date"]
SOURCE_FIELDS = ["source", "collection", "endpoint", "organisation", "pipelines", "entry-date", "start-date", "end-date"]


def write_csv(path, fieldnames, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, restval="", lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(rows)


@pytest.fixture
def collection_dir(tmp_path):
    """A brownfield-land collection with two active endpoints (e1, e2) and one already ended (e3)."""
    base = tmp_path / "collection"
    write_csv(
        base / "brownfield-land" / "endpoint.csv",
        ENDPOINT_FIELDS,
        [
            {"endpoint": "e1", "endpoint-url": "https://a.example/1.csv", "entry-date": "2020-01-01"},
            {"endpoint": "e2", "endpoint-url": "https://a.example/2.csv", "entry-date": "2024-01-01"},
            {"endpoint": "e3", "endpoint-url": "https://a.example/3.csv", "entry-date": "2019-01-01", "end-date": "2023-01-01"},
        ],
    )
    write_csv(
        base / "brownfield-land" / "source.csv",
        SOURCE_FIELDS,
        [
            {"source": "s1", "collection": "brownfield-land", "endpoint": "e1", "organisation": "local-authority:AAA"},
            {"source": "s2", "collection": "brownfield-land", "endpoint": "e2", "organisation": "local-authority:AAA"},
            {"source": "s3", "collection": "brownfield-land", "endpoint": "e3", "organisation": "local-authority:AAA", "end-date": "2023-01-01"},
        ],
    )
    return base


def row(endpoint="e1", source="s1", collection="brownfield-land", organisation="local-authority:AAA"):
    return {"collection": collection, "endpoint": endpoint, "source": source, "organisation": organisation}


class TestCheckDataFreshness:
    NOW = datetime(2026, 12, 16, 9, 0, tzinfo=timezone.utc)

    def test_recent_logs_pass(self):
        check_data_freshness("2026-12-16T02:26:39Z", 48, now=self.NOW)

    def test_stale_logs_fail(self):
        with pytest.raises(RetireError, match="Collection may not have run"):
            check_data_freshness("2026-12-13T02:26:39Z", 48, now=self.NOW)

    def test_no_logs_fail(self):
        with pytest.raises(RetireError, match="no log entries"):
            check_data_freshness(None, 48, now=self.NOW)


class TestCheckRows:
    def test_active_rows_are_grouped_by_collection(self, collection_dir):
        result = check_rows([row()], collection_dir, max_endpoints=10)
        assert list(result) == ["brownfield-land"]
        assert result["brownfield-land"][0]["endpoint"] == "e1"

    def test_too_many_rows_fail(self, collection_dir):
        with pytest.raises(RetireError, match="more than the limit"):
            check_rows([row(), row("e2", "s2")], collection_dir, max_endpoints=1)

    def test_out_of_scope_collection_fails(self, collection_dir):
        with pytest.raises(RetireError, match="not in scope"):
            check_rows([row(collection="conservation-area")], collection_dir, max_endpoints=10)

    def test_missing_endpoint_fails(self, collection_dir):
        with pytest.raises(RetireError, match="not in endpoint.csv"):
            check_rows([row(endpoint="nope")], collection_dir, max_endpoints=10)

    def test_already_ended_endpoint_and_source_fail(self, collection_dir):
        with pytest.raises(RetireError, match="already ended") as error:
            check_rows([row("e3", "s3")], collection_dir, max_endpoints=10)
        assert "endpoint already ended" in str(error.value)
        assert "source already ended" in str(error.value)

    def test_source_for_another_endpoint_fails(self, collection_dir):
        with pytest.raises(RetireError, match="different endpoint"):
            check_rows([row("e1", "s2")], collection_dir, max_endpoints=10)

    def test_source_for_another_organisation_fails(self, collection_dir):
        with pytest.raises(RetireError, match="not local-authority:BBB"):
            check_rows([row(organisation="local-authority:BBB")], collection_dir, max_endpoints=10)


class TestCheckRetired:
    TODAY = "2026-12-16"

    def end_date(self, collection_dir, filename, key_field, key, value):
        path = collection_dir / "brownfield-land" / filename
        with open(path, newline="") as f:
            rows = list(csv.DictReader(f))
        for r in rows:
            if r[key_field] == key:
                r["end-date"] = value
        write_csv(path, ENDPOINT_FIELDS if filename == "endpoint.csv" else SOURCE_FIELDS, rows)

    def test_expected_end_dates_pass(self, collection_dir):
        by_collection = {"brownfield-land": [row()]}
        before = snapshot(collection_dir, by_collection)
        self.end_date(collection_dir, "endpoint.csv", "endpoint", "e1", self.TODAY)
        self.end_date(collection_dir, "source.csv", "source", "s1", self.TODAY)
        check_retired(before, snapshot(collection_dir, by_collection), by_collection, self.TODAY)

    def test_nothing_retired_fails(self, collection_dir):
        """What the retire command does when it hits an error: prints it and changes nothing."""
        by_collection = {"brownfield-land": [row()]}
        before = snapshot(collection_dir, by_collection)
        with pytest.raises(RetireError, match="end-date is ''"):
            check_retired(before, snapshot(collection_dir, by_collection), by_collection, self.TODAY)

    def test_unexpected_row_changed_fails(self, collection_dir):
        by_collection = {"brownfield-land": [row()]}
        before = snapshot(collection_dir, by_collection)
        self.end_date(collection_dir, "endpoint.csv", "endpoint", "e1", self.TODAY)
        self.end_date(collection_dir, "source.csv", "source", "s1", self.TODAY)
        self.end_date(collection_dir, "endpoint.csv", "endpoint", "e2", self.TODAY)
        with pytest.raises(RetireError, match="e2: changed but was not in the list"):
            check_retired(before, snapshot(collection_dir, by_collection), by_collection, self.TODAY)


def test_restore_crlf(tmp_path):
    path = tmp_path / "endpoint.csv"
    path.write_bytes(b"endpoint,end-date\ne1,\r\ne2,2026-12-16\n")
    restore_crlf(path)
    assert path.read_bytes() == b"endpoint,end-date\r\ne1,\r\ne2,2026-12-16\r\n"


def test_commit_label_counts_each_collection():
    label = commit_label_for({"developer-contributions": [row()] * 2, "brownfield-land": [row()] * 3})
    assert label == "Retire 5 erroring endpoint(s) and their sources (brownfield-land: 3, developer-contributions: 2) #2994"


class TestWorkflow:
    @pytest.fixture
    def workflow(self):
        return yaml.safe_load((ROOT / ".github/workflows/retire-erroring-endpoints.yml").read_text())

    def test_only_started_by_workflow_dispatch(self, workflow):
        # PyYAML reads the bare `on:` key as True
        triggers = workflow[True]
        assert list(triggers) == ["workflow_dispatch"]
        assert set(triggers["workflow_dispatch"]["inputs"]) == {"branch", "commit", "max_endpoints"}

    def test_shares_the_evening_pipeline_concurrency_group(self, workflow):
        evening = yaml.safe_load((ROOT / ".github/workflows/config-evening-pipeline.yml").read_text())
        assert workflow["concurrency"]["group"] == evening["concurrency"]["group"]
        assert workflow["concurrency"]["cancel-in-progress"] is False
