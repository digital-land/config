"""Every endpoint an environment has collected must keep a source row there.

Once an endpoint has been collected in an environment, that environment's resource.csv
lists its resources. If the endpoint's source rows then stop reaching that environment,
because its `environment` was narrowed or its rows were deleted, the collection fails
there every night. End-date the endpoint and its source instead.
"""

import csv
import io
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent / ".github/scripts"))

from filter_endpoints_for_environment import orphaned_endpoints  # noqa: E402

COLLECTION_ROOT = Path(__file__).parent.parent.parent / "collection"
FILES_HOSTS = {
    "development": "files.development.planning.data.gov.uk",
    "staging": "files.staging.planning.data.gov.uk",
    "production": "files.planning.data.gov.uk",
}
COLLECTIONS = sorted(
    path.parent.name for path in COLLECTION_ROOT.glob("*/endpoint.csv")
)


def resource_csv_url(environment, collection):
    # The files CDN ignores query strings, so percent-encode two letters of the
    # file name to get a key it hasn't cached.
    name = "resource"
    encoded = random.sample(range(len(name)), 2)
    name = "".join(f"%{ord(c):02X}" if i in encoded else c for i, c in enumerate(name))
    host = FILES_HOSTS[environment]
    return f"https://{host}/{collection}-collection/collection/{name}.csv"


def fetch_resource_rows(environment, collection, attempts=3):
    """resource.csv rows, or [] if the environment has never collected it."""
    url = resource_csv_url(environment, collection)
    for attempt in range(attempts):
        try:
            with urlopen(url, timeout=60) as response:
                text = response.read().decode("utf-8")
            return list(csv.DictReader(io.StringIO(text)))
        except HTTPError as error:
            if error.code in (403, 404):
                return []
            if attempt == attempts - 1:
                raise
        except OSError:
            if attempt == attempts - 1:
                raise
        time.sleep(2**attempt)


@pytest.mark.parametrize("environment", list(FILES_HOSTS))
def test_collected_endpoints_keep_a_source_row(environment):
    # Same format as digital-land-python's Collection.dataset_resource_map()
    now = datetime.utcnow().isoformat()
    with ThreadPoolExecutor(8) as pool:
        rows = pool.map(lambda c: fetch_resource_rows(environment, c), COLLECTIONS)
        resources = dict(zip(COLLECTIONS, rows))

    orphans = {}
    for collection, resource_rows in resources.items():
        missing = orphaned_endpoints(
            COLLECTION_ROOT / collection, environment, resource_rows, now
        )
        if missing:
            orphans[collection] = sorted(missing)

    assert not orphans, (
        f"These endpoints have been collected in {environment} but would have no "
        f"source row there, which breaks the collection. End-date them instead of "
        f"deleting their rows or narrowing their environment: {orphans}"
    )
