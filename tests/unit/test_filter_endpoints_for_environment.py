import csv
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent / ".github/scripts"))

from filter_endpoints_for_environment import (  # noqa: E402
    filter_collections,
    is_endpoint_available,
    orphaned_endpoints,
)


@pytest.mark.parametrize(
    "endpoint_environment, environment, expected",
    [
        ("", "development", True),
        ("", "staging", True),
        ("", "production", True),
        ("production", "production", True),
        ("staging", "development", True),
        ("staging", "staging", True),
        ("staging", "production", False),
        ("development", "development", True),
        ("development", "staging", False),
        ("development", "production", False),
    ],
)
def test_is_endpoint_available(endpoint_environment, environment, expected):
    assert is_endpoint_available(endpoint_environment, environment) is expected


def test_is_endpoint_available_rejects_unknown_value():
    with pytest.raises(ValueError):
        is_endpoint_available("dev", "development")


def write_csv(path, fieldnames, rows):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(rows)


def read_endpoints(path):
    with open(path, newline="") as f:
        return [row["endpoint"] for row in csv.DictReader(f)]


@pytest.fixture
def collection_root(tmp_path):
    collection = tmp_path / "collection" / "tree"
    collection.mkdir(parents=True)
    write_csv(
        collection / "endpoint.csv",
        ["endpoint", "endpoint-url", "environment"],
        [
            {
                "endpoint": "all",
                "endpoint-url": "https://example.com/all",
                "environment": "",
            },
            {
                "endpoint": "staging",
                "endpoint-url": "https://example.com/staging",
                "environment": "staging",
            },
            {
                "endpoint": "dev",
                "endpoint-url": "https://example.com/dev",
                "environment": "development",
            },
        ],
    )
    write_csv(
        collection / "source.csv",
        ["source", "endpoint", "organisation"],
        [
            {"source": "s1", "endpoint": "all", "organisation": "org-1"},
            {"source": "s2", "endpoint": "staging", "organisation": "org-1"},
            {"source": "s3", "endpoint": "dev", "organisation": "org-1"},
            {"source": "s4", "endpoint": "dev", "organisation": "org-2"},
        ],
    )
    return tmp_path / "collection"


@pytest.mark.parametrize(
    "environment, expected",
    [
        ("development", ["all", "staging", "dev"]),
        ("staging", ["all", "staging"]),
        ("production", ["all"]),
    ],
)
def test_filter_collections_removes_endpoint_and_source_rows(
    collection_root, environment, expected
):
    filter_collections(collection_root, environment)

    assert read_endpoints(collection_root / "tree" / "endpoint.csv") == expected
    assert set(read_endpoints(collection_root / "tree" / "source.csv")) == set(expected)


def test_filter_collections_leaves_endpoint_csv_without_environment_column_untouched(
    tmp_path,
):
    collection = tmp_path / "collection" / "tree"
    collection.mkdir(parents=True)
    content = b"endpoint,endpoint-url\nabc,https://example.com\n"
    (collection / "endpoint.csv").write_bytes(content)

    filter_collections(tmp_path / "collection", "production")

    assert (collection / "endpoint.csv").read_bytes() == content


NOW = "2026-12-14T12:00:00"


def write_collection(tmp_path, endpoints, sources):
    collection = tmp_path / "tree"
    collection.mkdir()
    write_csv(collection / "endpoint.csv", ["endpoint", "environment"], endpoints)
    write_csv(collection / "source.csv", ["source", "endpoint", "end-date"], sources)
    return collection


@pytest.mark.parametrize(
    "environment_value, source_end_date, expected",
    [
        ("", "", set()),
        ("production", "", set()),
        ("development", "", {"e1"}),
        ("staging", "", {"e1"}),
        ("", "2026-12-01", set()),
        ("", "2026-12-14", set()),
        ("", "2027-01-01", {"e1"}),
    ],
    ids=[
        "blank",
        "production",
        "narrowed-to-development",
        "narrowed-to-staging",
        "source-end-dated-in-past",
        "source-end-dated-today",
        "source-end-dated-in-future",
    ],
)
def test_orphaned_endpoints_in_production(
    tmp_path, environment_value, source_end_date, expected
):
    collection = write_collection(
        tmp_path,
        [{"endpoint": "e1", "environment": environment_value}],
        [{"source": "s1", "endpoint": "e1", "end-date": source_end_date}],
    )
    resources = [{"resource": "r1", "endpoints": "e1", "end-date": ""}]

    assert orphaned_endpoints(collection, "production", resources, NOW) == expected


def test_orphaned_endpoints_finds_deleted_endpoint(tmp_path):
    collection = write_collection(
        tmp_path,
        [{"endpoint": "e2", "environment": ""}],
        [{"source": "s2", "endpoint": "e2", "end-date": ""}],
    )
    resources = [{"resource": "r1", "endpoints": "e1;e2", "end-date": ""}]

    assert orphaned_endpoints(collection, "production", resources, NOW) == {"e1"}


def test_orphaned_endpoints_ignores_endpoint_never_collected(tmp_path):
    collection = write_collection(
        tmp_path,
        [{"endpoint": "e1", "environment": "development"}],
        [{"source": "s1", "endpoint": "e1", "end-date": ""}],
    )

    assert orphaned_endpoints(collection, "production", [], NOW) == set()


@pytest.mark.parametrize(
    "resource_end_date, expected",
    [("", {"e1"}), ("2026-12-01", {"e1"}), ("2027-01-01", set())],
    ids=["current", "ended-in-past", "ends-in-future"],
)
def test_orphaned_endpoints_resource_end_date(tmp_path, resource_end_date, expected):
    collection = write_collection(tmp_path, [], [])
    resources = [{"resource": "r1", "endpoints": "e1", "end-date": resource_end_date}]

    assert orphaned_endpoints(collection, "production", resources, NOW) == expected
