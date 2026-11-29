"""Phần thuần của analytics (không cần Spark): bước giá giả đã biết, thời điểm dự đoán,
chọn bảng, chuỗi SQL."""

import datetime as dt
from pathlib import Path

import pytest

from stocklake.analytics._common import jsonable, ordered_tables, prediction_time
from stocklake.analytics.curated import TABLES, parse_tables
from stocklake.analytics.icb import ICB_SUPERSECTORS, UNKNOWN_INDUSTRY, industry_name
from stocklake.analytics.price_steps import (
    KnownPriceStep,
    load_price_steps,
    parse_price_steps,
    price_factor,
)
from stocklake.analytics.sql.market import QUERIES, TOPICS
from stocklake.common.config import Settings

ROOT = Path(__file__).resolve().parents[2]
D = dt.date


def _entry(**kw):
    e = {"symbol": "VBB", "start": None, "end": "2026-11-06", "ratio": 0.9646, "label": "x"}
    e.update(kw)
    return e


# ---------------------------------------------------------------- price steps


def test_parse_missing_section_or_conf_is_empty():
    assert parse_price_steps(None) == ()
    assert parse_price_steps({}) == ()
    assert parse_price_steps({"known_periods": []}) == ()
    assert parse_price_steps({"known_price_basis_diffs": None}) == ()
    assert parse_price_steps({"known_price_basis_diffs": []}) == ()


def test_parse_accepts_yaml_dates_and_strings():
    steps = parse_price_steps(
        {
            "known_price_basis_diffs": [
                _entry(),
                _entry(symbol="SFI", start=D(2026, 1, 1), end=D(2026, 11, 6), ratio=0.96),
            ]
        }
    )
    assert steps[0] == KnownPriceStep("VBB", None, D(2026, 11, 6), 0.9646, "x", "")
    assert steps[1].start == D(2026, 1, 1) and steps[1].ratio == 0.96


def test_factor_start_null_end_boundary_and_other_symbol():
    steps = parse_price_steps({"known_price_basis_diffs": [_entry()]})
    assert price_factor(steps, "VBB", D(2015, 1, 5)) == 0.9646  # start null = từ đầu
    assert price_factor(steps, "VBB", D(2026, 11, 6)) == 0.9646  # end tính cả
    assert price_factor(steps, "VBB", D(2026, 11, 9)) == 1.0  # phiên sau end
    assert price_factor(steps, "VFG", D(2026, 11, 6)) == 1.0  # mã khác
    assert price_factor((), "VBB", D(2026, 11, 6)) == 1.0


def test_factor_with_start():
    steps = parse_price_steps({"known_price_basis_diffs": [_entry(start="2026-11-02")]})
    assert price_factor(steps, "VBB", D(2026, 11, 1)) == 1.0
    assert price_factor(steps, "VBB", D(2026, 11, 2)) == 0.9646
    assert price_factor(steps, "VBB", D(2026, 11, 6)) == 0.9646


@pytest.mark.parametrize(
    "bad",
    [
        _entry(symbol="vbb"),
        _entry(symbol=None),
        _entry(ratio=1),
        _entry(ratio=0),
        _entry(ratio=-0.5),
        _entry(ratio="0.9"),
        _entry(ratio=True),
        _entry(end=None),
        _entry(end="06/11/2026"),
        _entry(start="2026-12-01"),
        "not-a-mapping",
    ],
)
def test_parse_rejects_bad_entries(bad):
    with pytest.raises(ValueError):
        parse_price_steps({"known_price_basis_diffs": [bad]})


def test_parse_rejects_overlap_same_symbol():
    with pytest.raises(ValueError, match="chồng"):
        parse_price_steps(
            {
                "known_price_basis_diffs": [
                    _entry(start=None, end="2026-06-30"),
                    _entry(start="2026-06-30", end="2026-11-06"),
                ]
            }
        )


def test_parse_rejects_non_list_section():
    with pytest.raises(ValueError):
        parse_price_steps({"known_price_basis_diffs": {"symbol": "VBB"}})


def test_load_missing_file_is_empty(tmp_path):
    assert load_price_steps(Settings(app_conf_dir=str(tmp_path))) == ()


def test_load_repo_conf_has_the_four_known_steps():
    steps = load_price_steps(Settings(app_conf_dir=str(ROOT / "conf" / "app")))
    by_sym = {s.symbol: s for s in steps}
    for sym, ratio in (("VBB", 0.9646), ("VFG", 0.9755), ("VNL", 0.963), ("SFI", 0.96)):
        assert by_sym[sym].ratio == ratio
        assert by_sym[sym].end == D(2026, 11, 6)
        assert price_factor(steps, sym, D(2026, 11, 6)) == ratio
        assert price_factor(steps, sym, D(2026, 11, 9)) == 1.0
    assert by_sym["VBB"].to_json()["start"] is None


# ---------------------------------------------------------------- helpers


def test_prediction_time_is_1530_vietnam():
    assert prediction_time(D(2026, 11, 27)) == dt.datetime(
        2026, 11, 27, 8, 30, tzinfo=dt.timezone.utc
    )


def test_parse_tables_order_and_errors():
    assert parse_tables(None) == TABLES
    assert parse_tables("") == TABLES
    assert parse_tables("symbol_daily_features,market_daily") == TABLES
    assert parse_tables(" symbol_daily_features ") == ("symbol_daily_features",)
    with pytest.raises(ValueError):
        parse_tables("market_daily,foo")


def test_ordered_tables_follows_lock_order():
    assert ordered_tables(["trading_calendar", "foreign_flow", "daily_ohlcv"]) == (
        "daily_ohlcv",
        "foreign_flow",
        "trading_calendar",
    )
    with pytest.raises(ValueError):
        ordered_tables(["intraday_1m"])


def test_jsonable():
    out = jsonable({"d": D(2026, 1, 2), "x": float("nan"), "l": (1, 2.5)})
    assert out == {"d": "2026-01-02", "x": None, "l": [1, 2.5]}


def test_queries_reference_only_known_views():
    names = {q for parts in TOPICS.values() for q in parts.values()}
    assert names <= set(QUERIES)
    for name, sql in QUERIES.items():
        assert name.startswith("Q_")
        assert "SELECT" in sql
        for view in ("daily_ohlcv", "foreign_flow", "company_profile"):
            assert view not in sql, f"{name} phải dùng temp view, không đọc bảng thô"


# ---------------------------------------------------------------- tên ngành ICB


def test_icb_mapping_has_19_supersectors_and_names():
    assert len(ICB_SUPERSECTORS) == 19
    assert all(len(c) == 4 and c.isdigit() for c in ICB_SUPERSECTORS)
    assert industry_name("0500") == "Dầu khí"
    assert industry_name("8300") == "Ngân hàng"
    assert industry_name("9500") == "Công nghệ thông tin"
    assert industry_name(" 8600 ") == "Bất động sản"
    assert industry_name(500) == "Dầu khí"  # số nguyên đệm 0


def test_icb_unknown_and_null_codes():
    assert UNKNOWN_INDUSTRY == "Không rõ"
    for code in (None, "", "8355", "abcd", "9999"):
        assert industry_name(code) == "Không rõ", code
