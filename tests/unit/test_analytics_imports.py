"""Luật module của stocklake.analytics: chỉ import contracts/common/sources; không nạp thư viện
nặng khi import."""

import ast
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PKG = ROOT / "src" / "stocklake" / "analytics"
ALLOWED = ("contracts", "common", "sources", "analytics")
HEAVY = ("pyspark", "pyarrow", "yaml", "fsspec", "pandas", "numpy")


def _imports(path: Path) -> list[str]:
    out: list[str] = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            out += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            out.append(node.module)
    return out


def test_analytics_only_imports_allowed_stocklake_modules():
    files = list(PKG.rglob("*.py"))
    assert files
    for py in files:
        for mod in _imports(py):
            parts = mod.split(".")
            if parts[0] != "stocklake":
                continue
            assert len(parts) > 1 and parts[1] in ALLOWED, f"{py.relative_to(ROOT)} import {mod}"


def test_jobs_analytics_import_only_analytics_and_common():
    for py in (ROOT / "jobs" / "analytics").glob("*.py"):
        for mod in _imports(py):
            parts = mod.split(".")
            if parts[0] == "stocklake":
                assert parts[1] in ("analytics", "common"), f"{py.name} import {mod}"


def test_analytics_imports_without_heavy_deps():
    code = (
        "import sys\n"
        "import stocklake.analytics, stocklake.analytics.curated, stocklake.analytics.sql\n"
        "from stocklake.analytics.curated import run_curated, run_market_daily\n"
        "from stocklake.analytics.curated import run_symbol_daily_features, LeakageGuardError\n"
        "from stocklake.analytics.sql import run_market_sql, QUERIES\n"
        "from stocklake.analytics.price_steps import parse_price_steps, price_factor\n"
        "assert callable(run_market_daily) and callable(run_symbol_daily_features)\n"
        "assert len(QUERIES) >= 7\n"
        "assert 'stocklake.common.locks' not in sys.modules  # khoá import lười trong hàm\n"
        f"bad = [m for m in {HEAVY!r} if m in sys.modules]\n"
        "assert not bad, bad\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
