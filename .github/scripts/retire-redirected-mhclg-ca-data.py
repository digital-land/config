#!/usr/bin/env python3
"""
Retire MHCLG conservation-area endpoints whose entities have all been redirected.

retire-mhclg-ca-data.py retires MHCLG endpoints once an LPA has active authoritative data.
deduplicate-ca-geogs.py separately redirects (301) or removes (410) individual MHCLG-seeded
entities in pipeline/conservation-area/old-entity.csv. An MHCLG file whose every entity has
been redirected no longer contributes any live entity, but nothing end-dates its endpoint,
so it keeps being collected. This script does that.

An endpoint is retired only when ALL of these hold:
  - its source organisation is government-organisation:D1342 (MHCLG) and it is not end-dated
  - the file can be read and has at least one row
  - every row's reference has an entity in pipeline/conservation-area/lookup.csv (same prefix:
    conservation-area-document if the file name contains "document", otherwise conservation-area)
  - every one of those entities is listed in pipeline/conservation-area/old-entity.csv

Anything unreadable, empty, unmapped or partly live is left alone (with a note in the log).
Only endpoint.csv and source.csv end-dates are changed, one line at a time so nothing else in the
files is reformatted. Pass --dry-run to report without writing.

--local-repos DIR reads files from DIR/<repo>/<path> instead of downloading them (for testing).
"""
import argparse
import csv
import io
import re
import sys
import urllib.request
from datetime import date
from pathlib import Path

MHCLG = "government-organisation:D1342"
REPO_ROOT = Path(__file__).resolve().parent.parent.parent
CA_COLLECTION = REPO_ROOT / "collection" / "conservation-area"
PIPELINE = REPO_ROOT / "pipeline" / "conservation-area"
URL_RE = re.compile(
    r"^https://raw\.githubusercontent\.com/digital-land/([^/]+)/(?:refs/heads/)?[^/]+/(.+)$"
)


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def fetch_rows(url, local_repos):
    """Return the file's rows as dicts, or None if it can't be read as a CSV."""
    m = URL_RE.match(url)
    if not m:
        return None
    try:
        if local_repos:
            import urllib.parse
            data = (Path(local_repos) / m.group(1) / urllib.parse.unquote(m.group(2))).read_bytes()
        else:
            with urllib.request.urlopen(url, timeout=60) as resp:
                data = resp.read()
        text = data.decode("utf-8-sig")
        return list(csv.DictReader(io.StringIO(text, newline="")))
    except Exception as e:  # never retire on a read error
        print(f"  cannot read {url}: {e}")
        return None


def set_end_dates(path, endpoints, today):
    """Set end-date on rows whose `endpoint` is in `endpoints`, editing only those lines."""
    lines = Path(path).read_bytes().decode("utf-8").split("\n")
    header = next(csv.reader(io.StringIO(lines[0].rstrip("\r"))))
    ep_i, end_i = header.index("endpoint"), header.index("end-date")
    changed = 0
    for i, line in enumerate(lines[1:], 1):
        if not line.strip():
            continue
        cr = "\r" if line.endswith("\r") else ""
        row = next(csv.reader(io.StringIO(line.rstrip("\r"))))
        if len(row) == len(header) and row[ep_i] in endpoints and not row[end_i]:
            row[end_i] = today
            out = io.StringIO()
            csv.writer(out, lineterminator="").writerow(row)
            lines[i] = out.getvalue() + cr
            changed += 1
    Path(path).write_bytes("\n".join(lines).encode("utf-8"))
    return changed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--local-repos")
    args = ap.parse_args()

    old_entities = {r["old-entity"] for r in read_csv(PIPELINE / "old-entity.csv")}
    lookup = {}
    for r in read_csv(PIPELINE / "lookup.csv"):
        lookup.setdefault((r["prefix"], r["reference"]), set()).add(r["entity"])

    sources = read_csv(CA_COLLECTION / "source.csv")
    mhclg_endpoints = {s["endpoint"] for s in sources if s["organisation"] == MHCLG and not s["end-date"]}
    candidates = [
        e for e in read_csv(CA_COLLECTION / "endpoint.csv")
        if e["endpoint"] in mhclg_endpoints and not e["end-date"]
    ]
    print(f"{len(candidates)} active MHCLG conservation-area endpoints to check")

    to_retire = set()
    skipped = {"unreadable": 0, "empty": 0, "unmapped": 0, "partly live": 0}
    for e in candidates:
        url = e["endpoint-url"]
        rows = fetch_rows(url, args.local_repos)
        if rows is None:
            skipped["unreadable"] += 1
            continue
        if not rows or "reference" not in rows[0]:
            skipped["empty"] += 1
            continue
        prefix = "conservation-area-document" if "document" in url.rsplit("/", 1)[-1] else "conservation-area"
        entity_sets = [lookup.get((prefix, r["reference"])) for r in rows]
        if any(not s for s in entity_sets):
            skipped["unmapped"] += 1
            continue
        if all(s <= old_entities for s in entity_sets):
            to_retire.add(e["endpoint"])
            print(f"  retire {e['endpoint'][:12]} {url.rsplit('/', 1)[-1]} ({len(rows)} rows, all redirected)")
        else:
            skipped["partly live"] += 1

    print(f"{len(to_retire)} to retire; left alone: {skipped}")
    if args.dry_run or not to_retire:
        return 0
    today = date.today().isoformat()
    print(f"Updated {set_end_dates(CA_COLLECTION / 'source.csv', to_retire, today)} source records")
    print(f"Updated {set_end_dates(CA_COLLECTION / 'endpoint.csv', to_retire, today)} endpoint records")
    return 0


if __name__ == "__main__":
    sys.exit(main())
