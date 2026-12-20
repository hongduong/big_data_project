import subprocess
import sys


def test_etl_imports_without_pyspark():
    code = (
        "import sys\n"
        "import stocklake.etl, stocklake.etl.raw_to_clean\n"
        "import stocklake.etl.raw_to_clean.daily, stocklake.etl.raw_to_clean.intraday\n"
        "from stocklake.etl.raw_to_clean.intraday import read_raw_history, read_raw_intraday\n"
        "from stocklake.etl.raw_to_clean.intraday import month_fingerprints\n"
        "import stocklake.etl.raw_to_clean._incremental\n"
        "assert 'stocklake.common.locks' not in sys.modules  # khoá import lười trong hàm\n"
        "bad = [m for m in ('pyspark', 'pyarrow', 'fsspec') if m in sys.modules]\n"
        "assert not bad, bad\n"
        "assert callable(stocklake.etl.raw_to_clean.clean_daily_ohlcv)\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr


def test_khong_con_stub_compaction():
    """V8: compaction chính là job raw -> clean; không còn module stub NotImplementedError."""
    from pathlib import Path

    etl = Path(__file__).resolve().parents[2] / "src" / "stocklake" / "etl"
    assert not (etl / "compaction").exists()
    hits = [p for p in etl.rglob("*.py") if "NotImplementedError" in p.read_text(encoding="utf-8")]
    assert hits == []
