"""Remove endpoints from collection/ that are not enabled in the environment.

A collection can have an endpoint-config.csv with the columns endpoint,environment.
The environment value works like a promotion level:

    blank or production  every environment
    staging              development and staging
    development          development only

Endpoints not listed go to every environment. Run this on the CI runner's checkout just
before collection/ is synced to an environment's bucket; it rewrites endpoint.csv and
source.csv there so that bucket only has the endpoints enabled for it.
"""

import argparse
import csv
from pathlib import Path

ENDPOINT_CONFIG_FILE = "endpoint-config.csv"
ENVIRONMENT_VALUES = ("", "development", "staging", "production")


def is_endpoint_available(endpoint_environment, environment):
    value = (endpoint_environment or "").strip()
    if value not in ENVIRONMENT_VALUES:
        raise ValueError(f"unknown endpoint environment {value!r}")
    if value in ("", "production"):
        return True
    if value == "staging":
        return environment in ("development", "staging")
    return environment == "development"


def excluded_endpoints(collection_dir, environment):
    path = Path(collection_dir) / ENDPOINT_CONFIG_FILE
    if not path.exists():
        return set()
    with open(path, encoding="utf-8", newline="") as f:
        return {
            row["endpoint"]
            for row in csv.DictReader(f)
            if not is_endpoint_available(row["environment"], environment)
        }


def remove_endpoint_rows(path, endpoints):
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames
        rows = list(reader)

    kept = [row for row in rows if row["endpoint"] not in endpoints]
    if len(kept) == len(rows):
        return 0

    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, lineterminator="\r\n")
        writer.writeheader()
        writer.writerows(kept)
    return len(rows) - len(kept)


def filter_collections(collection_root, environment):
    for collection_dir in sorted(Path(collection_root).iterdir()):
        endpoints = excluded_endpoints(collection_dir, environment)
        if not endpoints:
            continue
        for filename in ("endpoint.csv", "source.csv"):
            path = collection_dir / filename
            if path.exists():
                removed = remove_endpoint_rows(path, endpoints)
                print(
                    f"{environment}: removed {removed} rows from "
                    f"{collection_dir.name}/{filename}"
                )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", required=True)
    parser.add_argument("--collection-dir", default="collection")
    args = parser.parse_args()
    filter_collections(args.collection_dir, args.environment)


if __name__ == "__main__":
    main()
