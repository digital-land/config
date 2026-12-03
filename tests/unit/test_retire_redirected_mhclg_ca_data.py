import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "retire-redirected-mhclg-ca-data.py"
spec = importlib.util.spec_from_file_location("retire_redirected", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_set_end_dates_only_touches_matching_unended_rows(tmp_path):
    f = tmp_path / "endpoint.csv"
    f.write_bytes(
        b"endpoint,endpoint-url,entry-date,start-date,end-date\r\n"
        b"aaa,https://x/a.csv,2024-01-01,,\r\n"
        b"bbb,https://x/b.csv,2024-01-01,,2025-01-01\r\n"
        b"ccc,https://x/c,d.csv,2024-01-01,,\r\n"
    )
    changed = mod.set_end_dates(f, {"aaa", "bbb"}, "2026-12-03")
    assert changed == 1  # bbb is already end-dated, ccc not requested
    assert f.read_bytes() == (
        b"endpoint,endpoint-url,entry-date,start-date,end-date\r\n"
        b"aaa,https://x/a.csv,2024-01-01,,2026-12-03\r\n"
        b"bbb,https://x/b.csv,2024-01-01,,2025-01-01\r\n"
        b"ccc,https://x/c,d.csv,2024-01-01,,\r\n"
    )
