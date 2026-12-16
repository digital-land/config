"""Tests for .github/scripts/retire_erroring_endpoints.py and its workflow."""

import csv
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote

import pytest
import yaml

ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(ROOT / ".github/scripts"))

import retire_erroring_endpoints  # noqa: E402
from retire_erroring_endpoints import (  # noqa: E402
    ALLOWED_COLLECTIONS,
    FILES_URL,
    QUERY,
    RetireError,
    check_data_freshness,
    check_retired,
    check_rows,
    commit_label_for,
    files_url,
    latest_log_entry_by_collection,
    load_endpoint_history,
    normalise_date,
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

    def test_log_timestamp_without_offset_is_utc(self):
        check_data_freshness("2026-12-16T00:35:01", 48, now=self.NOW)
        with pytest.raises(RetireError, match="brownfield-land log entry"):
            check_data_freshness("2026-12-13T00:35:01", 48, now=self.NOW, collection="brownfield-land")


def test_files_url_dodges_the_cdn_cache():
    url = files_url("brownfield-land-collection/collection/log.csv")
    assert url.startswith(f"{FILES_URL}/brownfield-land-collection/collection/")
    assert url.count("%") == 2
    assert unquote(url) == f"{FILES_URL}/brownfield-land-collection/collection/log.csv"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("", ""),
        ("2024-12-02", "2024-12-02T00:00:00"),
        ("2026-09-30T00:15:20.148456", "2026-09-30T00:15:20"),
        ("2022-04-05T10:10:03.540Z", "2022-04-05T10:10:03"),
        ("2026-12-16T00:00:00Z", "2026-12-16T00:00:00"),
    ],
)
def test_normalise_date(value, expected):
    assert normalise_date(value) == expected


class TestQuery:
    """QUERY on tables built by load_endpoint_history from small logs, with the download stubbed."""

    LOG_FIELDS = ["bytes", "content-type", "elapsed", "endpoint", "resource", "status", "entry-date", "start-date", "end-date", "exception"]

    @staticmethod
    def days_ago(days):
        return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%S.%f")

    @pytest.fixture
    def history(self, tmp_path, monkeypatch):
        # One council (AAA) with five active brownfield-land endpoints
        collection_dir = tmp_path / "collection"
        endpoints = {
            "old-404": "2020-01-01",  # no 200 for 60 days: retire
            "old-403": "2020-01-02",  # blocked, not broken: keep
            "recent-200": "2020-01-03",  # 200 ten days ago: keep
            "never-200": "2020-01-04",  # never a 200, added years ago: retire
            "newest": "2024-01-01",  # the council's newest endpoint, even though it fails: keep
        }
        write_csv(
            collection_dir / "brownfield-land" / "endpoint.csv",
            ENDPOINT_FIELDS,
            [{"endpoint": e, "endpoint-url": f"https://a.example/{e}.csv", "entry-date": d} for e, d in endpoints.items()],
        )
        write_csv(
            collection_dir / "brownfield-land" / "source.csv",
            SOURCE_FIELDS,
            [
                {"source": f"s-{e}", "collection": "brownfield-land", "endpoint": e, "organisation": "local-authority:AAA", "pipelines": "brownfield-land"}
                for e in endpoints
            ],
        )
        for collection in ALLOWED_COLLECTIONS - {"brownfield-land"}:
            write_csv(collection_dir / collection / "endpoint.csv", ENDPOINT_FIELDS, [])
            write_csv(collection_dir / collection / "source.csv", SOURCE_FIELDS, [])

        log = [
            ("old-404", "200", 60),
            ("old-404", "404", 1),
            ("old-403", "200", 60),
            ("old-403", "403", 1),
            ("recent-200", "200", 10),
            ("recent-200", "404", 1),
            ("never-200", "404", 1),
            ("newest", "404", 1),
        ]
        files = {
            "brownfield-land-collection/collection/log.csv": [
                {"endpoint": e, "status": status, "entry-date": self.days_ago(days)} for e, status, days in log
            ],
            "organisation-collection/dataset/organisation.csv": [
                {"organisation": "local-authority:AAA", "name": "Council A", "dataset": "local-authority"}
            ],
        }

        def fake_download(path, destination):
            if path.endswith("organisation.csv"):
                write_csv(Path(destination), ["organisation", "name", "dataset"], files[path])
            else:
                write_csv(Path(destination), self.LOG_FIELDS, files.get(path, []))

        monkeypatch.setattr(retire_erroring_endpoints, "download", fake_download)
        return load_endpoint_history(collection_dir, tmp_path)

    def test_only_old_erroring_endpoints_are_returned(self, history):
        rows = [dict(r) for r in history.execute(QUERY)]
        assert [(r["endpoint"], r["source"]) for r in rows] == [("never-200", "s-never-200"), ("old-404", "s-old-404")]

    def test_latest_log_entry_by_collection(self, history):
        latest = latest_log_entry_by_collection(history)
        assert list(latest) == ["brownfield-land"]
        assert normalise_date(self.days_ago(2)) < latest["brownfield-land"] <= normalise_date(self.days_ago(0))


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
