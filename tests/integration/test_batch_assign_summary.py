"""The batch_assign_summary CSV as reviewers and Manage (digital-land/config-manager) read it."""
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

REPO_ROOT = Path(__file__).parent.parent.parent
sys.path.insert(0, str(REPO_ROOT / ".github/scripts"))
import batch_assign_entities  # noqa: E402
from batch_assign_entities import (  # noqa: E402
    ValidationConfig,
    _cap_warning_rows,
    _collect_validation_rows,
    _outcome_row,
    _possible_reference_churn_fuzzy_match_rows,
    process_csv,
)

# REQUIRED_COLUMNS in config-manager's flagged_resources.py
MANAGE_COLUMNS = [
    "dataset", "resource", "organisation", "reference",
    "status", "entities_created", "error_code", "message",
]


def _frame(entities):
    """{entity: {field: value}} -> long-format transformed rows."""
    return pd.DataFrame(
        [(str(e), f, v) for e, fields in entities.items() for f, v in fields.items()],
        columns=["entity", "field", "value"],
    )


def _validate(old, new, config=None, pre=frozenset()):
    rows, _, _ = _collect_validation_rows(
        _frame(new), _frame(old), "ds", "res", "oldhash", config or ValidationConfig(),
        organisation_name="local-authority:X", pre_dataset_entities=pre,
    )
    return rows


def _by_code(rows, code):
    return [r for r in rows if r["error_code"] == code]


def _site(reference, organisation="local-authority:X", **extra):
    return {"reference": reference, "organisation": organisation, "prefix": "ds", **extra}


# missing_organisation

def test_missing_organisation_ignores_existing_entities():
    old = {1: _site("a", organisation="")}
    new = {1: _site("a", organisation=""), 2: _site("b")}
    assert _by_code(_validate(old, new), "missing_organisation") == []


def test_missing_organisation_is_one_row_per_resource_with_capped_sample():
    old = {1: _site("a")}
    new = {1: _site("a"), **{n: _site(f"new-{n}", organisation="") for n in range(100, 115)}}
    rows = _by_code(_validate(old, new), "missing_organisation")
    assert len(rows) == 1
    assert rows[0]["status"] == "warn"
    assert rows[0]["organisation"] == "local-authority:X"
    assert "15 new entities" in rows[0]["message"]
    assert "(+5 more)" in rows[0]["message"]


# low_entity_retention

def test_retention_names_references_and_spots_a_format_change():
    old = {1: _site("22/36513/REM"), 2: _site("GONE-1")}
    new = {10: _site("2236513REM"), 11: _site("BRAND-NEW")}
    row = _by_code(_validate(old, new), "low_entity_retention")[0]
    assert row["status"] == "blocked"
    assert "22/36513/REM -> 2236513REM" in row["message"]
    assert "1 of the 2 missing references" in row["message"]
    assert "GONE-1" in row["message"] and "BRAND-NEW" in row["message"]
    assert "oldhash" in row["message"]


@pytest.mark.parametrize("minimum,status", [(0, "blocked"), (3, "blocked"), (4, "warn")])
def test_retention_minimum_is_opt_in(minimum, status):
    old = {n: _site(f"r{n}", name=f"site {n}") for n in (1, 2, 3)}
    new = {1: old[1], 2: old[2], 10: _site("renamed", name="completely different")}
    rows = _validate(old, new, ValidationConfig(retention_min_old_entities=minimum))
    assert _by_code(rows, "low_entity_retention")[0]["status"] == status


# duplicates

def test_duplicate_lists_each_existing_entity_once_with_its_reference():
    old = {n: _site(f"T{n}", name="same") for n in range(1, 13)}
    new = {**old, 100: _site("T100", name="same"), 101: _site("T101", name="same")}
    rows = _by_code(_validate(old, new), "duplicate_entity_all_fields")
    assert len(rows) == 1
    message = rows[0]["message"]
    assert message.count("(reference T1)") == 1
    assert "(+2 more)" in message


# fuzzy match

def test_fuzzy_match_carries_reference_and_organisation():
    rows = _possible_reference_churn_fuzzy_match_rows(
        _frame({1: _site("old-ref", name="Riverside Estate")}),
        _frame({10: _site("new-ref", name="Riverside Estate")}),
        "ds", "res", ValidationConfig(),
    )
    assert rows[0]["reference"] == "new-ref"
    assert rows[0]["organisation"] == "local-authority:X"
    assert "old-ref" in rows[0]["message"]
    assert "provisional" in rows[0]["message"]


@pytest.mark.parametrize("sharing,expected", [(4, 1), (5, 0)])
def test_fuzzy_match_drops_names_shared_by_many_entities(sharing, expected):
    old = _frame({n: _site(f"T{n}", name="High Street order") for n in range(sharing)})
    new = _frame({100: _site("T100", name="High Street order")})
    rows = _possible_reference_churn_fuzzy_match_rows(old, new, "ds", "res", ValidationConfig())
    assert len(rows) == expected


def test_fuzzy_match_keeps_shared_name_when_geometry_overlaps():
    square = "POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))"
    old = _frame({n: _site(f"T{n}", name="Shared", geometry=square) for n in range(8)})
    new = _frame({100: _site("T100", name="Shared", geometry=square)})
    assert len(_possible_reference_churn_fuzzy_match_rows(old, new, "ds", "res", ValidationConfig())) == 1


# cap

def _row(status, code, n=0):
    return {"status": status, "error_code": code, "reference": f"r{n}", "message": "m"}


def test_cap_limits_warnings_but_never_blocked_or_failed_rows():
    rows = (
        [_row("warn", "w", n) for n in range(10)]
        + [_row("blocked", "b", n) for n in range(10)]
        + [_row("failed", "f", n) for n in range(10)]
    )
    kept, overflow = _cap_warning_rows(rows, 3, "detail.csv")
    assert len(overflow) == 7
    assert sum(r["status"] == "blocked" for r in kept) == 10
    assert sum(r["status"] == "failed" for r in kept) == 10
    assert "7 more w rows" in kept[-1]["message"] and "detail.csv" in kept[-1]["message"]


def test_cap_of_zero_is_disabled():
    rows = [_row("warn", "w", n) for n in range(10)]
    assert _cap_warning_rows(rows, 0, "detail.csv") == (rows, [])


# outcome

@pytest.mark.parametrize(
    "promoted,invalid,blank,status,code,created",
    [
        ({100, 101}, set(), set(), "assigned", "", 2),
        ({100}, {"101"}, {"102"}, "assigned", "", 1),
        (set(), {"101"}, set(), "skipped", "no_entities_promoted", 0),
        (set(), set(), set(), "assigned", "", 0),
    ],
)
def test_outcome_reports_what_was_promoted(promoted, invalid, blank, status, code, created):
    row = _outcome_row("ds", "res", "org", promoted, invalid, blank)
    assert (row["status"], row["error_code"], row["entities_created"]) == (status, code, created)


# end to end, against real files

LOOKUP_HEADER = "prefix,resource,endpoint,entry-number,organisation,reference,entity,entry-date,start-date,end-date\n"


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    def _run(entities, invalid=(), old=None, config=None, **kwargs):
        pipeline = tmp_path / "pipeline/col"
        cache = tmp_path / "var/cache/assign_entities/col/pipeline"
        resources = tmp_path / "resource"
        for d in (pipeline, cache, resources):
            d.mkdir(parents=True, exist_ok=True)
        (pipeline / "lookup.csv").write_text(LOOKUP_HEADER)
        (pipeline / "entity-organisation.csv").write_text("dataset,entity-minimum,entity-maximum,organisation\n")
        (cache / "lookup.csv").write_text(
            LOOKUP_HEADER
            + "".join(f"ds,,,,{v['organisation']},{v['reference']},{e},,,\n" for e, v in entities.items())
        )
        (resources / "res").write_text("x")
        monkeypatch.setattr(batch_assign_entities, "get_old_resource_hashes_batch", lambda e: {})
        monkeypatch.setattr(batch_assign_entities, "get_endpoints_with_any_history", lambda e: set())
        monkeypatch.setattr(
            batch_assign_entities, "_run_assignment",
            lambda *a, **k: (set(), _frame(old) if old else None, "oldhash", _frame(entities)),
        )
        monkeypatch.setattr(batch_assign_entities, "get_invalid_uri_entities", lambda *a: set(invalid))
        issues = pd.DataFrame(
            [{"collection": "col", "resource": "res", "endpoint": "ep", "pipeline": "ds",
              "organisation": "local-authority:X", "download_link": "", "resource_path": resources / "res"}]
        )
        uri_issues = pd.DataFrame([{"resource": "res", "dataset": "ds"}] if invalid else [], columns=["resource", "dataset"])
        process_csv("odp", resources, issues, tmp_path / "var/cache", invalid_uri_issues=uri_issues,
                    validation_config=config, **kwargs)
        return pd.read_csv(tmp_path / "batch_assign_summary_odp.csv", dtype=str, keep_default_na=False)

    return _run


def test_partly_promoted_resource_counts_only_what_reached_lookup(run, tmp_path):
    summary = run({100: _site("a"), 101: _site("b"), 102: _site("c", organisation="")}, invalid={"101"})
    outcome = summary[summary["status"] == "assigned"].iloc[0]
    promoted = pd.read_csv(tmp_path / "pipeline/col/lookup.csv")
    assert outcome["entities_created"] == "1" == str(len(promoted))
    assert "2 held back (1 invalid URI, 1 no organisation)" in outcome["message"]
    assert (tmp_path / "diagnostics_resources.txt").read_text() == "res\n"


def test_fully_held_back_resource_is_not_assigned(run):
    summary = run({100: _site("a"), 101: _site("b")}, invalid={"100", "101"})
    assert "assigned" not in set(summary["status"])
    assert "no_entities_promoted" in set(summary["error_code"])


def test_clean_resource_is_not_kept_for_diagnostics(run, tmp_path):
    run({100: _site("a")})
    assert (tmp_path / "diagnostics_resources.txt").read_text() == ""


def test_output_stays_importable_by_manage(run, tmp_path):
    """Same columns, and one batch_assign_summary*.csv even when warnings overflow."""
    old = {n: _site(f"old{n}", name=f"Unique place {n * 7919}") for n in range(1, 6)}
    new = {**old, **{100 + n: _site(f"new{n}", name=f"Unique place {n * 7919}") for n in range(1, 6)}}
    summary = run(new, old=old, config=ValidationConfig(max_warning_rows_per_code=2))
    assert list(summary.columns) == MANAGE_COLUMNS
    blocked = summary[summary["status"] == "blocked"]
    assert len(blocked) == 5 and (blocked["error_code"] != "").all()
    assert [p.name for p in tmp_path.glob("batch_assign_summary*.csv")] == ["batch_assign_summary_odp.csv"]
    assert len(pd.read_csv(tmp_path / "batch_assign_detail_odp.csv")) == 3


def test_detail_file_is_uploaded_with_diagnostics_not_output():
    workflow = (REPO_ROOT / ".github/workflows/batch-assign.yml").read_text()
    output, diagnostics = workflow.split("- name: Upload batch assign diagnostics")
    assert "batch_assign_detail" not in output
    assert "batch_assign_detail_*.csv" in diagnostics


def test_diagnostics_step_keeps_only_listed_resources(tmp_path):
    import yaml

    workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/batch-assign.yml").read_text())
    script = next(
        step["run"] for job in workflow["jobs"].values() for step in job["steps"]
        if step.get("name") == "Limit diagnostics to resources needing review"
    )
    transformed = tmp_path / "var/cache/assign_entities/transformed"

    def execute():
        subprocess.run(["bash", "-eo", "pipefail", "-c", script], cwd=tmp_path, check=True)

    (tmp_path / "diagnostics_resources.txt").write_text("keep\n")
    execute()  # no transformed directory must not fail the job
    transformed.mkdir(parents=True)
    for name in ("keep", "drop", "keep2"):
        (transformed / f"{name}.csv").write_text("x")
    execute()
    assert [p.name for p in transformed.iterdir()] == ["keep.csv"]
