import csv
from pathlib import Path

import pytest

COLLECTION_ROOT = Path(__file__).parent.parent.parent / "collection"
ENVIRONMENT_VALUES = {"", "development", "staging", "production"}

endpoint_csv_files = sorted(COLLECTION_ROOT.glob("*/endpoint.csv"))


@pytest.mark.parametrize(
    "path", endpoint_csv_files, ids=[path.parent.name for path in endpoint_csv_files]
)
def test_endpoint_environment_values_are_valid(path):
    with open(path, encoding="utf-8", newline="") as f:
        invalid = [
            (row["endpoint"], row["environment"])
            for row in csv.DictReader(f)
            if (row.get("environment") or "") not in ENVIRONMENT_VALUES
        ]

    assert not invalid, f"{path}: unknown environment values {invalid}"
