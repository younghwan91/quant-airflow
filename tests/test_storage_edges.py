"""collectors.storage — 숫자 변환·날짜 창·upsert 경계와 sqlite/Postgres 분기. 네트워크·실 DB 없음.

Postgres 경로는 test_storage.py 와 같은 방식(MagicMock 커넥션 + ``psycopg2.extras.execute_values``
패치)으로만 본다 — SQL 문자열과 호출 모양까지만 증명한다(CLAUDE.md §6: PG 실동작은 운영 DB 에서).
"""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from collectors import storage
from collectors.storage import (
    DAILY_BAR_COLUMNS,
    _upsert,
    checked_codes,
    connect,
    date_days_ago,
    days_ago,
    execute,
    fetchall,
    fetchone,
    insert_news_company_feed,
    mark_checked,
    progress_line,
    to_float,
    to_float_or_none,
    to_int,
    universe_query,
    upsert_daily_bars,
    upsert_earnings,
    upsert_shares_outstanding,
    upsert_stocks,
)


def _pg_con():
    """psycopg2 커넥션 흉내 — sqlite3.Connection 이 아니면 storage 는 PG 로 본다."""
    con = MagicMock()
    cur = MagicMock()
    con.cursor.return_value.__enter__.return_value = cur
    return con, cur


# ── to_int / to_float / to_float_or_none ────────────────────────────────────


@pytest.mark.parametrize(("raw", "want"), [
    (42, 42),
    (" 15 ", 15),
    ("+0", 0),
    ("-0", 0),
    ("  ", 0),      # 빈 값은 0
    ("--26", -26),
])
def test_to_int_edges(raw, want):
    assert to_int(raw) == want


@pytest.mark.parametrize(("raw", "want"), [
    ("-0.5", -0.5),
    (" +12.25 ", 12.25),
    (None, 0.0),
    ("", 0.0),
    (" --0.5", -0.5),
])
def test_to_float_edges(raw, want):
    assert to_float(raw) == want


@pytest.mark.parametrize("parse", [to_int, to_float])
@pytest.mark.parametrize("raw", ["abc", "-", "--", "---5", "N/A", "1,000"])   # 콤마는 벗기지 않는다(키움 문자열엔 없다)
def test_unreadable_text_raises_instead_of_becoming_zero(parse, raw):
    """0 은 "없음" 이지 "모름" 이 아니다(NULL ≠ 0) — 못 읽으면 종목 실패로 드러나야 한다."""
    with pytest.raises(ValueError):
        parse(raw)


def test_to_int_does_not_truncate_a_decimal():
    with pytest.raises(ValueError):
        to_int("3.5")


def test_to_float_or_none_strips_commas_and_keeps_zero_distinct_from_missing():
    assert to_float_or_none("1,234.5") == 1234.5
    assert to_float_or_none("+1.5") == 1.5
    assert to_float_or_none("0") == 0.0  # 문자열 "0" 은 값 0 이지 없음이 아니다(NULL ≠ 0)
    assert to_float_or_none("0") is not None


@pytest.mark.xfail(strict=True, reason="AUDIT_MASTER L-03: str(s or '') 가 숫자 0 을 '' 로 바꿔 None 이 된다(NULL ≠ 0)")
@pytest.mark.parametrize("raw", [0, 0.0])
def test_to_float_or_none_numeric_zero_is_zero_not_missing(raw):
    assert to_float_or_none(raw) == 0.0


@pytest.mark.parametrize("raw", [None, "", "  ", "-", "N/A"])
def test_to_float_or_none_unparseable_is_none(raw):
    assert to_float_or_none(raw) is None


# ── date_days_ago / days_ago ────────────────────────────────────────────────


class _FixedDate(dt.date):
    @classmethod
    def today(cls):
        return dt.date(2026, 3, 1)


@pytest.fixture
def fixed_today(monkeypatch):
    monkeypatch.setattr(storage, "date", _FixedDate)


def test_date_days_ago_crosses_month_and_leap_boundaries(fixed_today):
    assert date_days_ago(0) == "20260301"
    assert date_days_ago(1) == "20260228"  # 2026 은 평년
    assert date_days_ago(29) == "20260131"
    assert date_days_ago(-1) == "20260302"  # 음수는 미래 — 규약상 막지 않는다


def test_days_ago_non_positive_means_no_window(fixed_today):
    assert days_ago(0) == ""
    assert days_ago(-5) == ""
    assert days_ago(1) == date_days_ago(1) == "20260228"


# ── progress_line ───────────────────────────────────────────────────────────


def test_progress_line_rate_and_eta(monkeypatch):
    monkeypatch.setattr(storage, "time", SimpleNamespace(monotonic=lambda: 110.0))
    line = progress_line(50, 150, 100.0, {"done": 40, "skipped": 5, "failed": 5}, "005930")
    assert line == "  [50/150] done=40 skip=5 fail=5 | 005930 | 5.0 stk/s | ETA 0.3m"


def test_progress_line_zero_elapsed_does_not_divide_by_zero(monkeypatch):
    monkeypatch.setattr(storage, "time", SimpleNamespace(monotonic=lambda: 100.0))
    line = progress_line(0, 10, 100.0, {"done": 0, "skipped": 0, "failed": 0}, "start")
    assert line.endswith("| start | 0.0 stk/s | ETA 0.0m")


# ── universe_query ──────────────────────────────────────────────────────────


def test_universe_query_all_codes_has_no_params():
    assert universe_query(all_codes=True, top_n=5) == (
        "SELECT DISTINCT code FROM daily_bars ORDER BY code", {})


def test_universe_query_top_n_is_parameterised():
    sql, params = universe_query(all_codes=False, top_n=7)
    assert params == {"n": 7}
    assert "LIMIT %(n)s" in sql and "90 days" in sql
    assert "7" not in sql  # 값은 SQL 에 박지 않고 파라미터로


# ── connect ─────────────────────────────────────────────────────────────────


def test_connect_postgres_dsn_dispatches_to_psycopg2_without_ddl():
    fake = MagicMock()
    with patch("psycopg2.connect", return_value=fake) as pg_connect:
        con = connect("postgres://u:pw@h/db")
    assert con is fake
    pg_connect.assert_called_once_with("postgres://u:pw@h/db")
    fake.executescript.assert_not_called()  # 스키마는 sql/ 이 정본 — connect 는 DDL 을 안 돌린다


def test_connect_sqlite_creates_missing_parent_dirs(tmp_path):
    path = tmp_path / "a" / "b" / "x.db"
    con = connect(path)
    try:
        assert path.exists()
        names = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"daily_bars", "supply_demand", "backfill_markers"} <= names
    finally:
        con.close()


# ── connect: env:KR_QUANT_DB 센티널(AUDIT M-03) ─────────────────────────────


def test_connect_env_sentinel_reads_dsn_from_environment(monkeypatch):
    monkeypatch.setenv("KR_QUANT_DB", "postgresql://u:pw@h:5432/db")
    fake = MagicMock()
    with patch("psycopg2.connect", return_value=fake) as pg_connect:
        con = connect("env:KR_QUANT_DB")
    assert con is fake
    pg_connect.assert_called_once_with("postgresql://u:pw@h:5432/db")


def test_connect_env_sentinel_can_point_at_sqlite_path(monkeypatch, tmp_path):
    path = tmp_path / "via_env.db"
    monkeypatch.setenv("KR_QUANT_DB", str(path))
    con = connect("env:KR_QUANT_DB")
    try:
        assert path.exists()
    finally:
        con.close()
    assert not (tmp_path / "env:KR_QUANT_DB").exists()


@pytest.mark.parametrize("value", [None, ""])
def test_connect_env_sentinel_missing_variable_fails_loudly(monkeypatch, tmp_path, value):
    monkeypatch.chdir(tmp_path)
    if value is None:
        monkeypatch.delenv("KR_QUANT_DB", raising=False)
    else:
        monkeypatch.setenv("KR_QUANT_DB", value)
    with patch("psycopg2.connect") as pg_connect, pytest.raises(RuntimeError, match="KR_QUANT_DB"):
        connect("env:KR_QUANT_DB")
    pg_connect.assert_not_called()
    assert list(tmp_path.iterdir()) == []  # sqlite 파일 "env:KR_QUANT_DB" 를 몰래 만들지 않는다


def test_resolve_db_ref_leaves_dsn_path_and_none_alone():
    assert storage.resolve_db_ref("postgresql://u:pw@h/db") == "postgresql://u:pw@h/db"
    assert storage.resolve_db_ref("data/x.db") == "data/x.db"
    assert storage.resolve_db_ref(None) is None


# ── fetchone / fetchall / execute ───────────────────────────────────────────


def test_pg_helpers_translate_placeholders_and_commit_on_execute():
    con, cur = _pg_con()
    cur.fetchone.return_value = ("x",)
    cur.fetchall.return_value = [("a",), ("b",)]

    assert fetchone(con, "SELECT a FROM t WHERE b=? AND c=?", (1, 2)) == ("x",)
    cur.execute.assert_called_with("SELECT a FROM t WHERE b=%s AND c=%s", (1, 2))

    assert fetchall(con, "SELECT a FROM t WHERE b=?", (3,)) == [("a",), ("b",)]
    cur.execute.assert_called_with("SELECT a FROM t WHERE b=%s", (3,))

    con.commit.assert_not_called()  # 읽기는 커밋하지 않는다
    execute(con, "DELETE FROM t WHERE b=?", (4,))
    cur.execute.assert_called_with("DELETE FROM t WHERE b=%s", (4,))
    con.commit.assert_called_once()


def test_sqlite_helpers_roundtrip(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        execute(con, "INSERT INTO stocks(code, name) VALUES(?, ?)", ("005930", "삼성전자"))
        assert fetchone(con, "SELECT name FROM stocks WHERE code=?", ("005930",))[0] == "삼성전자"
        assert fetchone(con, "SELECT name FROM stocks WHERE code=?", ("000000",)) is None
        assert fetchall(con, "SELECT code FROM stocks WHERE code=?", ("000000",)) == []
        assert [r[0] for r in fetchall(con, "SELECT code FROM stocks")] == ["005930"]
    finally:
        con.close()


# ── mark_checked / checked_codes ────────────────────────────────────────────


def test_mark_checked_empty_codes_is_a_noop():
    con = MagicMock()
    mark_checked(con, storage.CHECKED_NAVER_BARS, [], "20260101")
    con.commit.assert_not_called()
    con.cursor.assert_not_called()
    con.executemany.assert_not_called()


def test_mark_checked_is_idempotent_and_scoped_by_source(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        mark_checked(con, storage.CHECKED_NAVER_BARS, ["A", "B"], "20260101")
        mark_checked(con, storage.CHECKED_NAVER_BARS, ["A"], "20260102")  # 같은 키 → 날짜만 갱신
        mark_checked(con, storage.CHECKED_NAVER_FLOW, ["C"], "20260101")
        assert con.execute("SELECT COUNT(*) FROM backfill_markers").fetchone()[0] == 3
        assert con.execute(
            "SELECT checked_date FROM backfill_markers WHERE code='A' AND source=?",
            (storage.CHECKED_NAVER_BARS,)).fetchone()[0] == "20260102"
        assert checked_codes(con, storage.CHECKED_NAVER_BARS) == {"A", "B"}
        assert checked_codes(con, storage.CHECKED_NAVER_FLOW) == {"C"}
        assert checked_codes(con, storage.CHECKED_DART_SHARES) == set()
    finally:
        con.close()


# ── _upsert ─────────────────────────────────────────────────────────────────


def test_upsert_rejects_unknown_on_conflict_even_for_empty_batch():
    with pytest.raises(ValueError, match="on_conflict"):
        _upsert(MagicMock(), "daily_bars", ["code", "date"], [], on_conflict="replace")


def test_upsert_empty_batch_touches_nothing():
    con, _ = _pg_con()
    with patch("psycopg2.extras.execute_values") as execute_values:
        assert _upsert(con, "daily_bars", ["code", "date", "close"], []) == 0
    execute_values.assert_not_called()
    con.commit.assert_not_called()


def test_upsert_pg_pages_large_batches_and_reports_all_rows():
    con, cur = _pg_con()
    cur.rowcount = 999
    records = [(f"{i:06d}", "20260706", i) for i in range(2500)]
    with patch("psycopg2.extras.execute_values") as execute_values:
        n = _upsert(con, "daily_bars", ["code", "date", "close"], records)
    assert n == 2500  # update 모드는 보낸 행 수
    assert execute_values.call_count == 3
    assert [c.kwargs["page_size"] for c in execute_values.call_args_list] == [1000, 1000, 500]
    sent = [row for c in execute_values.call_args_list for row in c.args[2]]
    assert sent == records
    con.commit.assert_called_once()


def test_upsert_pg_do_nothing_sums_rowcount_across_pages():
    con, cur = _pg_con()
    cur.rowcount = 7
    records = [(f"a{i}", f"{i:06d}") for i in range(1001)]
    with patch("psycopg2.extras.execute_values") as execute_values:
        n = _upsert(con, "news_company_feed", ["article_id", "code"], records,
                    pk_cols=("article_id", "code"), on_conflict="nothing")
    assert execute_values.call_count == 2
    assert n == 14  # 페이지별 rowcount 누적 — 마지막 페이지 값만이 아니다
    assert "ON CONFLICT (article_id,code) DO NOTHING" in execute_values.call_args.args[1]


def test_upsert_pg_failure_rolls_back_and_reraises():
    con, _ = _pg_con()
    with patch("psycopg2.extras.execute_values", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError, match="boom"):
            _upsert(con, "daily_bars", ["code", "date", "close"], [("005930", "20260706", 1)])
    con.rollback.assert_called_once()
    con.commit.assert_not_called()


def test_upsert_sqlite_update_last_row_in_batch_wins(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        n = upsert_stocks(con, [{"code": "005930", "name": "old"}, {"code": "005930", "name": "new"}])
        assert n == 2  # update 모드는 len(records) 를 돌려준다
        rows = con.execute("SELECT name, market FROM stocks").fetchall()
        assert len(rows) == 1
        assert rows[0]["name"] == "new"
        assert rows[0]["market"] is None  # 빠진 키는 NULL — 0/'' 로 채우지 않는다
    finally:
        con.close()


def test_insert_news_company_feed_counts_only_new_rows_and_keeps_first_seen(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        first = [("a1", "005930", "2026-10-01T09:00:00", "toss", 1),
                 ("a1", "000660", "2026-10-01T09:00:00", "toss", 0)]
        assert insert_news_company_feed(con, first) == 2
        again = [("a1", "005930", "2026-10-02T09:00:00", "toss", 0)]
        assert insert_news_company_feed(con, again) == 0
        row = con.execute(
            "SELECT first_seen_at, inserted_article FROM news_company_feed WHERE code='005930'").fetchone()
        assert row["first_seen_at"] == "2026-10-01T09:00:00"
        assert row["inserted_article"] == 1
    finally:
        con.close()


# ── 테이블별 래퍼 ──────────────────────────────────────────────────────────


def test_upsert_daily_bars_rejects_other_tables():
    with pytest.raises(ValueError, match="minute_bars"):
        upsert_daily_bars(MagicMock(), [], table="minute_bars")


def test_upsert_daily_bars_raw_gets_raw_source_default(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        bar = dict(zip(DAILY_BAR_COLUMNS, ("005930", "20170331", 1, 2, 0, 2_060_000, 10, 20)))
        upsert_daily_bars(con, [tuple(bar[c] for c in DAILY_BAR_COLUMNS)], table="daily_bars_raw")
        row = con.execute("SELECT close, source FROM daily_bars_raw").fetchone()
        assert row["close"] == 2_060_000 and row["source"] == "kiwoom_raw"
        assert con.execute("SELECT COUNT(*) FROM daily_bars").fetchone()[0] == 0
    finally:
        con.close()


def test_upsert_shares_outstanding_source_variants(tmp_path):
    con = connect(tmp_path / "t.db")
    try:
        upsert_shares_outstanding(con, [("A", "20260105", 5_969_782_550)])  # INTEGER 32bit 를 넘는 값
        upsert_shares_outstanding(con, [("B", "20260105", 100)], source="kiwoom")
        upsert_shares_outstanding(con, [("C", "20251231", 200)], source="dart")
        rows = {r["code"]: (r["shares_outstanding"], r["source"], r["knowledge_date"]) for r in con.execute(
            "SELECT code, shares_outstanding, source, knowledge_date FROM shares_outstanding_history")}
        assert rows["A"] == (5_969_782_550, "kiwoom", None)   # DDL 기본값, knowledge_date 모름
        assert rows["B"] == (100, "kiwoom", "20260105")       # 키움 스냅숏은 knowledge_date = date
        assert rows["C"] == (200, "dart", None)
    finally:
        con.close()


def test_upsert_earnings_empty_batch_returns_zero_without_query():
    con = MagicMock()
    assert upsert_earnings(con, []) == 0
    con.execute.assert_not_called()
    con.cursor.assert_not_called()
