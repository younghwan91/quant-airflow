"""Naver consensus 유니버스 선정·동시성·DB 적재.

fetch/parse 자체(네이버 JSON 응답 파싱)는 krx-fundamentals-client의
``NaverConsensusScraper``로 옮겨서 그쪽 테스트 스위트가 검증한다(2026-09-06,
DartScraper와 같은 분리). 여기서는 이 파일이 여전히 맡는 것 —
유니버스 SQL, 동시성 제한(``_fetch_both``), CSV/DB 적재 형태 — 만 다룬다.
"""

from __future__ import annotations

import argparse
import asyncio

import httpx
import pytest

from collectors import naver_consensus, storage
from collectors.naver_consensus import _fetch_both, _universe_query


def _run(coro):
    return asyncio.run(coro)


def test_universe_query_all_codes_has_no_limit():
    args = argparse.Namespace(all_codes=True, top_n=800)
    sql, params = _universe_query(args)
    assert "LIMIT" not in sql
    assert "DISTINCT" in sql
    assert params == {}


def test_universe_query_default_uses_top_n_limit():
    args = argparse.Namespace(all_codes=False, top_n=800)
    sql, params = _universe_query(args)
    assert "LIMIT %(n)s" in sql
    assert params == {"n": 800}


def test_all_codes_universe_includes_newly_listed_stock():
    # 신규상장 종목은 daily_bars에 오늘치 한 줄만 있고 90일 유동성 윈도우
    # 밖이라 top-N에는 안 잡힐 수 있다 — --all-codes는 그런 종목도 상장
    # 첫날부터 바로 포함해야 한다.
    con = storage.connect(":memory:")
    storage.upsert_daily_bars(con, [
        ("005930", "2026-07-10", 70000, 71000, 69500, 70500, 1000000, 70000000000),
        ("999999", "2026-07-10", 10000, 10500, 9800, 10200, 50000, 500000000),  # 오늘 상장한 신규종목
    ])
    args = argparse.Namespace(all_codes=True, top_n=800)
    sql, params = _universe_query(args)

    import pandas as pd
    codes = pd.read_sql_query(sql, con, params=params)["code"].tolist()
    assert "999999" in codes
    assert "005930" in codes


def test_db_table_upserts_correct_tuple_shape():
    con = storage.connect(":memory:")
    storage.upsert_consensus(con, [
        # est_year는 krx-fundamentals-client 전환 후 "202612"(연월) 대신
        # "2026"(연도만) — 다운스트림에서 파싱해 쓰는 곳이 없어 정보 손실 없음.
        ("005930", "2026-07-11", 513958.0, 4.04, "2026-07-09", 46664.0, 6564.0, "2026"),
    ])

    import pandas as pd
    row = pd.read_sql_query("SELECT * FROM consensus", con).iloc[0]
    assert row["code"] == "005930"
    assert row["date"] == "2026-07-11"
    assert row["target_mean"] == 513958.0
    assert row["recomm_mean"] == 4.04
    assert row["fwd_eps"] == 46664.0


# ------------------------------------------------- 유니버스 축소


def test_covered_only_universe_reads_the_consensus_table():
    """전종목 2,627개 중 실제 적재는 하루 660행 — 73%가 매일 헛돈다."""
    sql, params = _universe_query(argparse.Namespace(
        covered_days=90, all_codes=True, top_n=800))

    assert "FROM consensus" in sql
    assert params == {"d": 90}


def test_covered_days_zero_keeps_the_old_behaviour():
    """기본값이 켜지면 조용히 유니버스가 줄어든다 — 명시할 때만 걸려야 한다."""
    sql, _ = _universe_query(argparse.Namespace(
        covered_days=0, all_codes=True, top_n=800))

    assert "FROM daily_bars" in sql


# ------------------------------------------------- 동시성 제한(_fetch_both)


CONSENSUS = {"consensusInfo": {"priceTargetMean": "1", "recommMean": "2", "createDate": "2026-08-21"}}
ESTIMATE = {"financeInfo": {
    "trTitleList": [{"isConsensus": "N", "key": "202512"}, {"isConsensus": "Y", "key": "202612"}],
    "rowList": [{"title": "EPS", "columns": {"202612": {"value": "3"}, "202512": {"value": "4"}}}]}}


class _FakeScraper:
    """NaverConsensusScraper 대역 — ``fetch(url)`` 만 흉내낸다. ``answers[(code, 끝 경로)]`` 가 정수면 그 HTTP 오류."""

    base_url = "https://naver.test"
    answers: dict[tuple[str, str], object] = {}

    def __init__(self):
        self.calls: list[str] = []

    async def fetch(self, url: str):
        code, path = url.removeprefix(f"{self.base_url}/stock/").split("/", 1)
        self.calls.append(f"{path}:{code}")
        answer = self.answers.get((code, path), CONSENSUS if path == "integration" else ESTIMATE)
        request = httpx.Request("GET", url)
        if isinstance(answer, int):
            raise httpx.HTTPStatusError(str(answer), request=request, response=httpx.Response(answer, request=request))
        return httpx.Response(200, json=answer, request=request)

    async def close(self):
        pass


def test_fetch_both_returns_combined_tuple():
    scraper = _FakeScraper()
    sem = asyncio.Semaphore(4)
    result = _run(_fetch_both(scraper, sem, "005930"))
    assert result == ("005930", 1.0, 2.0, "2026-08-21", 3.0, 4.0, 2026)
    assert scraper.calls == ["integration:005930", "finance/annual:005930"]


@pytest.mark.parametrize("status, expected", [
    (409, ("005930", None, None, None, 3.0, 4.0, 2026)),   # 상폐 종목 — 페이지가 없다
    (429, None),                                           # 못 받았다 — "컨센서스 없음"으로 적재하지 않는다
    (500, None),
])
def test_fetch_both_tells_no_page_from_failure(monkeypatch, status, expected):
    monkeypatch.setattr(_FakeScraper, "answers", {("005930", "integration"): status})
    assert _run(_fetch_both(_FakeScraper(), asyncio.Semaphore(1), "005930")) == expected


def test_fetch_both_respects_semaphore_concurrency_limit():
    """세마포어 크기(workers)를 넘는 동시 실행이 없어야 한다."""
    max_seen = 0
    current = 0
    lock = asyncio.Lock()

    class _SlowScraper(_FakeScraper):
        async def fetch(self, url: str):
            nonlocal max_seen, current
            async with lock:
                current += 1
                max_seen = max(max_seen, current)
            await asyncio.sleep(0.01)
            async with lock:
                current -= 1
            return await super().fetch(url)

    async def _go():
        scraper = _SlowScraper()
        sem = asyncio.Semaphore(2)
        await asyncio.gather(*[_fetch_both(scraper, sem, str(i)) for i in range(10)])

    _run(_go())
    assert max_seen <= 2


# ------------------------------------------------- 0행은 실패 (감사 H-03)


@pytest.mark.parametrize("pending, written, already_today, expected", [
    (650, 649, 0, 0),     # 평일 정상(실측 649~660행)
    (650, 0, 0, 1),       # 조회했는데 0행 — 원천 장애
    (0, 0, 649, 0),       # 같은 날 재실행: 전부 이미 적재
    (5, 0, 649, 0),       # 같은 날 재실행: 첫 실행에서 빈 응답이던 종목만 남음
    (0, 0, 0, 0),         # 유니버스 자체가 비었다 — 조회한 게 없으니 이 가드의 대상이 아니다
])
def test_exit_code(pending, written, already_today, expected):
    assert naver_consensus._exit_code(
        pending=pending, written=written, already_today=already_today) == expected


class _EmptyScraper(_FakeScraper):
    """네이버가 전 종목에 빈 응답 — 세 필드가 전부 None."""

    async def fetch(self, url):
        return httpx.Response(200, json={}, request=httpx.Request("GET", url))


def _seed_codes(db, *codes):
    con = storage.connect(db)
    storage.upsert_daily_bars(con, [(c, "2026-12-04", 1, 1, 1, 1, 1, 1) for c in codes])
    con.commit()
    con.close()


def _csv_args(db, out):
    return argparse.Namespace(db=str(db), db_table=False, out=str(out), all_codes=True,
                              top_n=800, covered_days=0, workers=2)


def test_run_returns_1_when_every_code_comes_back_empty(tmp_path, monkeypatch):
    db, out = tmp_path / "t.db", tmp_path / "c.csv"
    _seed_codes(db, "005930", "000660")
    monkeypatch.setattr(naver_consensus, "NaverConsensusScraper", _EmptyScraper)

    assert _run(naver_consensus._run(_csv_args(db, out))) == 1


def test_same_day_rerun_with_only_empty_leftovers_stays_0(tmp_path, monkeypatch):
    from datetime import date

    db, out = tmp_path / "t.db", tmp_path / "c.csv"
    _seed_codes(db, "005930", "000660")
    out.write_text(f"{date.today().isoformat()},005930,1,2,2026-12-03,3,4,2026\n", encoding="utf-8")   # 첫 실행이 적재한 행
    monkeypatch.setattr(naver_consensus, "NaverConsensusScraper", _EmptyScraper)

    assert _run(naver_consensus._run(_csv_args(db, out))) == 0


def test_run_returns_1_when_many_codes_fail_but_keeps_the_rest(tmp_path, monkeypatch):
    """일부만 429 여도 0행이 아니라 초록불이었다 — 받은 것은 적재하고, 못 받은 비율이 문턱을 넘으면 실패."""
    db, out = tmp_path / "t.db", tmp_path / "c.csv"
    _seed_codes(db, "005930", "000660")
    monkeypatch.setattr(_FakeScraper, "answers", {("000660", "finance/annual"): 429})
    monkeypatch.setattr(naver_consensus, "NaverConsensusScraper", _FakeScraper)

    assert _run(naver_consensus._run(_csv_args(db, out))) == 1
    assert [line.split(",")[1] for line in out.read_text(encoding="utf-8").splitlines()] == ["005930"]
