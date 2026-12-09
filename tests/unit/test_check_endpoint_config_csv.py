import csv
from pathlib import Path

COLLECTION_ROOT = Path(__file__).parent.parent.parent / "collection"
ALLOWED = {"production", "staging", "development", ""}


def endpoint_config_files():
    return sorted(COLLECTION_ROOT.glob("*/endpoint-config.csv"))


def load(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def test_columns_are_endpoint_and_environment():
    for path in endpoint_config_files():
        with open(path, newline="") as f:
            header = next(csv.reader(f))
        assert header == ["endpoint", "environment"], f"{path}: {header}"


def test_environment_values_are_valid():
    for path in endpoint_config_files():
        bad = [r["endpoint"] for r in load(path) if r["environment"] not in ALLOWED]
        assert not bad, f"{path}: invalid environment for {bad}"


def test_no_duplicate_endpoints():
    for path in endpoint_config_files():
        endpoints = [r["endpoint"] for r in load(path)]
        assert len(endpoints) == len(set(endpoints)), f"{path}: duplicate endpoints"


def test_every_endpoint_is_in_the_collection():
    for path in endpoint_config_files():
        known = {r["endpoint"] for r in load(path.parent / "endpoint.csv")}
        unknown = [r["endpoint"] for r in load(path) if r["endpoint"] not in known]
        assert not unknown, f"{path}: endpoints not in endpoint.csv: {unknown}"
