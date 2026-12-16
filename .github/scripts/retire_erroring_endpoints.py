"""Retire erroring endpoints (#2994).

Runs QUERY to find brownfield-land, developer-contributions and infrastructure-funding-statement
endpoints that have had no 200 for over 30 days and are not their organisation's newest endpoint for
any dataset, end-dates them and their sources with digital-land's retire command, and commits the
result to a branch with a PR into main.

QUERY runs on a local copy of digital-land's reporting_historic_endpoints table, built from each
collection's log.csv on the files CDN and the endpoint.csv and source.csv in this checkout, rather
than on Datasette.

digital-land's retire command prints its errors and carries on, and skips a whole collection if any
endpoint or source in it is missing. So this script checks every row against config before it runs,
and afterwards checks that exactly those endpoints and sources were end-dated and nothing else changed.
It fails (exit 1) rather than commit anything it can't account for.

Started by Airflow through workflow_dispatch (.github/workflows/retire-erroring-endpoints.yml).
"""

import csv
import random
import sqlite3
import sys
import tempfile
import time
from datetime import date, datetime, timezone
from pathlib import Path

import click
import requests

sys.path.insert(0, str(Path(__file__).parent))

from batch_assign_entities import ensure_pull_request, remote_branch_exists, run_command  # noqa: E402
from digital_land.commands import collection_retire_endpoints_and_sources  # noqa: E402

FILES_URL = "https://files.planning.data.gov.uk"
ALLOWED_COLLECTIONS = {
    "brownfield-land",
    "developer-contributions",
    "infrastructure-funding-statement",
}

# Erroring endpoints that are safe to retire.
# Only brownfield-land, developer-contributions and infrastructure-funding-statement (so no ODP).
# Never retires an organisation's newest active endpoint for any dataset, so the LPA dashboard
# still flags it. Skips 403s (blocked, not broken).
# Latest status is not 2xx, and no 200 for more than 30 days (or never, if the endpoint was
# added over 30 days ago).
QUERY = """
WITH endpoint_status_series AS (
   SELECT organisation, name, pipeline, collection, endpoint, status, resource,
      latest_log_entry_date, endpoint_entry_date, endpoint_end_date,
      dense_rank() OVER (PARTITION BY organisation, pipeline ORDER BY endpoint_entry_date DESC, endpoint) AS endpoint_no,
      dense_rank() OVER (PARTITION BY endpoint ORDER BY latest_log_entry_date DESC, status) AS status_no
   FROM reporting_historic_endpoints
   WHERE coalesce(endpoint_end_date, '') = ''
     AND collection IN ('brownfield-land', 'developer-contributions', 'infrastructure-funding-statement')
),

-- last date each endpoint returned a 200
latest_log_entry AS (
  SELECT
    endpoint,
    MAX(latest_log_entry_date) AS latest_200_log_entry_date,
    CAST(julianday('now') - julianday(MAX(latest_log_entry_date)) AS integer) AS n_days_since_last_200
  FROM reporting_historic_endpoints
  WHERE status = '200'
  GROUP BY endpoint
),

-- the newest active endpoint for each organisation and dataset: never retire these
newest AS (
  SELECT DISTINCT endpoint FROM endpoint_status_series WHERE endpoint_no = 1
)

SELECT DISTINCT
   es.collection,
   es.endpoint,
   s.source,
   es.organisation,
   es.name,
   es.pipeline,
   es.status,
   es.endpoint_entry_date,
   l.latest_200_log_entry_date,
   l.n_days_since_last_200
FROM endpoint_status_series es
LEFT JOIN latest_log_entry l ON es.endpoint = l.endpoint
JOIN source s ON es.endpoint = s.endpoint AND coalesce(s.end_date, '') = ''
WHERE es.status_no = 1
  AND es.endpoint NOT IN (SELECT endpoint FROM newest)
  AND coalesce(es.status, '') NOT LIKE '2%'
  AND coalesce(es.status, '') != '403'
  AND (
    l.n_days_since_last_200 > 30
    OR (l.latest_200_log_entry_date IS NULL
        AND julianday('now') - julianday(es.endpoint_entry_date) > 30)
  )
ORDER BY es.collection, es.name, es.endpoint
"""

# The tables QUERY reads, loaded by load_endpoint_history
TABLES = """
CREATE TABLE log (collection TEXT, endpoint TEXT, status TEXT, exception TEXT, resource TEXT, entry_date TEXT);
CREATE TABLE source (source TEXT, collection TEXT, organisation TEXT, endpoint TEXT, licence TEXT, end_date TEXT);
CREATE TABLE source_pipeline (source TEXT, pipeline TEXT);
CREATE TABLE endpoint (endpoint TEXT, endpoint_url TEXT, entry_date TEXT, end_date TEXT);
CREATE TABLE organisation (organisation TEXT, name TEXT, dataset TEXT);
"""

# reporting_historic_endpoints as digital-land-builder-task's src/load.py builds it for Datasette,
# without the resource join, which QUERY doesn't use
HISTORIC_ENDPOINTS = """
CREATE TABLE reporting_historic_endpoints AS
SELECT s.organisation, o.name, o.dataset, s.collection, sp.pipeline, l.endpoint, e.endpoint_url, s.licence,
       l.status, l.exception, l.resource,
       max(l.entry_date) AS latest_log_entry_date,
       e.entry_date AS endpoint_entry_date,
       e.end_date AS endpoint_end_date
FROM log l
JOIN source s ON l.endpoint = s.endpoint
JOIN endpoint e ON l.endpoint = e.endpoint
JOIN organisation o ON o.organisation = replace(s.organisation, '-eng', '')
JOIN source_pipeline sp ON s.source = sp.source
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11
"""
REQUEST_TIMEOUT_SECONDS = 120


class RetireError(Exception):
    """A check failed, so nothing should be retired or committed."""


def files_url(path):
    """The files CDN URL for path, under a key the CDN hasn't cached.

    The CDN keeps files for 24 hours and ignores query strings, so two random letters of the file
    name are percent-encoded, as tests/acceptance/test_collected_endpoints_keep_sources.py does.
    """
    directory, _, filename = path.rpartition("/")
    stem, dot, extension = filename.partition(".")
    encoded = random.sample(range(len(stem)), 2)
    stem = "".join(f"%{ord(c):02X}" if i in encoded else c for i, c in enumerate(stem))
    return f"{FILES_URL}/{directory}/{stem}{dot}{extension}"


def download(path, destination, attempts=3):
    """Save a file from the files CDN, retrying a couple of times before giving up."""
    for attempt in range(1, attempts + 1):
        try:
            with requests.get(files_url(path), stream=True, timeout=REQUEST_TIMEOUT_SECONDS) as response:
                response.raise_for_status()
                with open(destination, "wb") as f:
                    for chunk in response.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            return
        except requests.RequestException as error:
            if attempt == attempts:
                raise RetireError(f"Couldn't download {path} from the files CDN: {error}") from error
            time.sleep(10 * attempt)


def normalise_date(value):
    """YYYY-MM-DDTHH:MM:SS from the formats the CSVs mix (bare dates, microseconds, a trailing Z),
    so dates sort and compare the same way whichever format they were written in."""
    value = (value or "").strip()
    if not value:
        return ""
    return value[:19] if len(value) > 10 else f"{value}T00:00:00"


def load_endpoint_history(collection_dir, work_dir):
    """An in-memory database with reporting_historic_endpoints for ALLOWED_COLLECTIONS.

    Built from each collection's log.csv on the files CDN, the endpoint.csv and source.csv in this
    checkout, and organisation.csv from the files CDN.
    """
    csv.field_size_limit(sys.maxsize)
    work_dir = Path(work_dir)
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(TABLES)

    organisation_csv = work_dir / "organisation.csv"
    download("organisation-collection/dataset/organisation.csv", organisation_csv)
    conn.executemany(
        "INSERT INTO organisation VALUES (?, ?, ?)",
        ((r["organisation"], r["name"], r["dataset"]) for r in read_csv(organisation_csv)),
    )

    for collection in sorted(ALLOWED_COLLECTIONS):
        log_csv = work_dir / f"{collection}-log.csv"
        download(f"{collection}-collection/collection/log.csv", log_csv)
        with open(log_csv, newline="") as f:
            conn.executemany(
                "INSERT INTO log VALUES (?, ?, ?, ?, ?, ?)",
                (
                    (
                        collection,
                        r["endpoint"],
                        r["status"],
                        r["exception"],
                        r["resource"],
                        normalise_date(r["entry-date"]),
                    )
                    for r in csv.DictReader(f)
                ),
            )
        for r in read_csv(Path(collection_dir) / collection / "source.csv"):
            conn.execute(
                "INSERT INTO source VALUES (?, ?, ?, ?, ?, ?)",
                (
                    r["source"],
                    r["collection"],
                    r["organisation"],
                    r["endpoint"],
                    r.get("licence", ""),
                    normalise_date(r["end-date"]),
                ),
            )
            for pipeline in filter(None, (r["pipelines"] or "").split(";")):
                conn.execute("INSERT INTO source_pipeline VALUES (?, ?)", (r["source"], pipeline))
        conn.executemany(
            "INSERT INTO endpoint VALUES (?, ?, ?, ?)",
            (
                (r["endpoint"], r["endpoint-url"], normalise_date(r["entry-date"]), normalise_date(r["end-date"]))
                for r in read_csv(Path(collection_dir) / collection / "endpoint.csv")
            ),
        )

    conn.execute(HISTORIC_ENDPOINTS)
    return conn


def latest_log_entry_by_collection(conn):
    return {r["collection"]: r["latest"] for r in conn.execute("SELECT collection, max(entry_date) AS latest FROM log GROUP BY collection")}


def check_data_freshness(latest_log_entry_date, max_age_hours, now=None, collection="the endpoint logs"):
    """Fail if the endpoint logs are stale, so working endpoints can't drift past 30 days without a 200."""
    if not latest_log_entry_date:
        raise RetireError(f"{collection} has no log entries")
    now = now or datetime.now(timezone.utc)
    latest = datetime.fromisoformat(latest_log_entry_date.replace("Z", "+00:00"))
    if latest.tzinfo is None:  # log.csv entry-dates are UTC without an offset
        latest = latest.replace(tzinfo=timezone.utc)
    age_hours = (now - latest).total_seconds() / 3600
    if age_hours > max_age_hours:
        raise RetireError(
            f"The newest {collection} log entry is from {latest_log_entry_date}, {age_hours:.0f} hours ago "
            f"(limit {max_age_hours}). Collection may not have run, so the data can't be trusted."
        )


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def check_rows(rows, collection_dir, max_endpoints):
    """Check each row is in scope and still active in config. Returns the rows grouped by collection."""
    if len(rows) > max_endpoints:
        raise RetireError(
            f"The query returned {len(rows)} endpoints, more than the limit of {max_endpoints}. "
            "Check the results by hand, then rerun with a higher max_endpoints if they are right."
        )

    by_collection = {}
    problems = []
    for row in rows:
        collection = row["collection"]
        if collection not in ALLOWED_COLLECTIONS:
            problems.append(f"{row['endpoint']}: collection {collection} is not in scope")
            continue
        by_collection.setdefault(collection, []).append(row)

    for collection, collection_rows in by_collection.items():
        endpoints = {r["endpoint"]: r for r in read_csv(Path(collection_dir) / collection / "endpoint.csv")}
        sources = {r["source"]: r for r in read_csv(Path(collection_dir) / collection / "source.csv")}
        for row in collection_rows:
            endpoint = endpoints.get(row["endpoint"])
            source = sources.get(row["source"])
            if endpoint is None:
                problems.append(f"{collection} {row['endpoint']}: endpoint not in endpoint.csv")
            elif endpoint.get("end-date"):
                problems.append(f"{collection} {row['endpoint']}: endpoint already ended {endpoint['end-date']}")
            if source is None:
                problems.append(f"{collection} {row['source']}: source not in source.csv")
            else:
                if source.get("end-date"):
                    problems.append(f"{collection} {row['source']}: source already ended {source['end-date']}")
                if source["endpoint"] != row["endpoint"]:
                    problems.append(f"{collection} {row['source']}: source points at a different endpoint")
                if source["organisation"] != row["organisation"]:
                    problems.append(
                        f"{collection} {row['source']}: source is for {source['organisation']}, "
                        f"not {row['organisation']}"
                    )

    if problems:
        raise RetireError("Config doesn't match the query results:\n  " + "\n  ".join(problems))
    return by_collection


def write_retire_csv(rows, path):
    """The CSV digital-land's retire command reads: collection, endpoint and source."""
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["collection", "endpoint", "source"], extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def write_report_csv(rows, path):
    """Every column the query returns, for the run's artifact and for reviewing what was retired."""
    with open(path, "w", newline="") as f:
        fieldnames = list(rows[0].keys()) if rows else ["collection", "endpoint", "source"]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def snapshot(collection_dir, collections):
    """The endpoint and source rows for each collection, keyed by hash, to compare before and after."""
    result = {}
    for collection in collections:
        base = Path(collection_dir) / collection
        result[collection] = {
            "endpoint": {r["endpoint"]: r for r in read_csv(base / "endpoint.csv")},
            "source": {r["source"]: r for r in read_csv(base / "source.csv")},
        }
    return result


def check_retired(before, after, by_collection, today):
    """Check exactly the expected endpoints and sources were end-dated today, and nothing else changed."""
    problems = []
    for collection, rows in by_collection.items():
        for kind in ("endpoint", "source"):
            expected = {r[kind] for r in rows}
            old, new = before[collection][kind], after[collection][kind]
            if set(old) != set(new):
                problems.append(f"{collection} {kind}.csv: rows were added or removed")
                continue
            for key, old_row in old.items():
                new_row = new[key]
                if key in expected:
                    if new_row.get("end-date") != today:
                        problems.append(f"{collection} {kind} {key}: end-date is {new_row.get('end-date')!r}, not {today}")
                    if {k: v for k, v in new_row.items() if k != "end-date"} != {
                        k: v for k, v in old_row.items() if k != "end-date"
                    }:
                        problems.append(f"{collection} {kind} {key}: fields other than end-date changed")
                elif new_row != old_row:
                    problems.append(f"{collection} {kind} {key}: changed but was not in the list to retire")
    if problems:
        raise RetireError("The retire command didn't do what was expected:\n  " + "\n  ".join(problems))


def restore_crlf(path):
    """Config CSVs use CRLF line endings; pandas writes LF. Restore CRLF so the diff only shows end-dates."""
    path = Path(path)
    data = path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n")
    path.write_bytes(data)


def commit_and_push(paths, commit_label, branch):
    """Commit the end-dated files and push them to branch, opening or appending to its PR into main.

    As batch assign does: the branch is created from main if it doesn't exist (the evening pipeline
    deletes config-manager-update once it has merged it), and the rebase is onto whatever the branch
    is now, so commits Manage has pushed in the meantime are kept.
    """
    run_command(["git", "config", "user.name", "github-actions-bot"])
    run_command(["git", "config", "user.email", "noreply@github.com"])
    run_command(["git", "add", *[str(p) for p in paths]])
    run_command(["git", "commit", "-m", commit_label])
    rebase_onto = branch if branch == "main" or remote_branch_exists(branch) else "main"
    run_command(["git", "pull", "--rebase", "origin", rebase_onto])
    run_command(["git", "push", "origin", f"HEAD:refs/heads/{branch}"])
    print(f"Committed and pushed to {branch}: {commit_label}")
    if branch != "main":
        ensure_pull_request(branch, commit_label)


def commit_label_for(by_collection):
    total = sum(len(rows) for rows in by_collection.values())
    counts = ", ".join(f"{c}: {len(rows)}" for c, rows in sorted(by_collection.items()))
    return f"Retire {total} erroring endpoint(s) and their sources ({counts}) #2994"


@click.command()
@click.option("--branch", default="config-manager-update", show_default=True, help="Branch to commit to.")
@click.option(
    "--commit/--no-commit",
    default=True,
    show_default=True,
    help="--no-commit is a dry run: end-dates the working tree and runs every check, but doesn't commit or push.",
)
@click.option("--max-endpoints", default=100, show_default=True, help="Fail if the query returns more than this.")
@click.option("--max-data-age-hours", default=48, show_default=True, help="Fail if the newest log entry is older.")
@click.option("--collection-dir", default="collection", show_default=True)
@click.option("--report", default="retire-erroring-endpoints.csv", show_default=True, help="CSV of every row retired.")
def main(branch, commit, max_endpoints, max_data_age_hours, collection_dir, report):
    try:
        with tempfile.TemporaryDirectory() as work_dir:
            conn = load_endpoint_history(collection_dir, work_dir)
        latest = latest_log_entry_by_collection(conn)
        for collection in sorted(ALLOWED_COLLECTIONS):
            check_data_freshness(latest.get(collection), max_data_age_hours, collection=collection)

        rows = [dict(r) for r in conn.execute(QUERY)]
        write_report_csv(rows, report)
        print(f"The query returned {len(rows)} endpoint(s) to retire (full list in {report})")
        if not rows:
            print("Nothing to retire")
            return

        by_collection = check_rows(rows, collection_dir, max_endpoints)
        for collection, collection_rows in sorted(by_collection.items()):
            print(f"\n{collection}:")
            for r in collection_rows:
                print(f"  {r['organisation']:<26} {r['pipeline']:<34} {r['endpoint'][:10]} status={r['status'] or '-'}")

        retire_csv = Path("retire.csv")
        write_retire_csv(rows, retire_csv)
        today = date.today().isoformat()
        before = snapshot(collection_dir, by_collection)
        collection_retire_endpoints_and_sources(collection_dir, str(retire_csv))
        retire_csv.unlink()
        after = snapshot(collection_dir, by_collection)
        check_retired(before, after, by_collection, today)

        paths = [Path(collection_dir) / c / f for c in sorted(by_collection) for f in ("endpoint.csv", "source.csv")]
        for path in paths:
            restore_crlf(path)

        if not commit:
            print("\nDry run: the end-dates above have been written to the working tree but not committed")
            run_command(["git", "--no-pager", "diff", "--stat", "--", *[str(p) for p in paths]], capture_output=False)
            return

        commit_and_push(paths, commit_label_for(by_collection), branch)
    except RetireError as error:
        print(f"::error::{error}")
        sys.exit(1)


if __name__ == "__main__":
    main()
