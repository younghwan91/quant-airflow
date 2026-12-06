"""daily_health_check.sh 의 report_toss_news_freshness — 가짜 docker·date 로 스크립트를 그대로 돌린다(DB 불요)."""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "daily_health_check.sh"

# 신선도 쿼리(news_articles·news_company_feed_fetches 를 같이 묻는 것)에만 FAKE_ROW 로 답한다.
DOCKER = r"""#!/usr/bin/env bash
sql="$*"
case "$sql" in
  *"news_company_feed_fetches"*)
    [ -n "${FAKE_DB_DOWN:-}" ] && exit 1
    printf '%s\n' "$FAKE_ROW" ;;
  *) ;;
esac
exit 0
"""
DATE = r"""#!/usr/bin/env bash
for a in "$@"; do
  case "$a" in -d|--date*) exec /usr/bin/date "$@" ;; esac
done
exec /usr/bin/date -d "$FAKE_NOW" "$@"
"""


@pytest.fixture
def env(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (("docker", DOCKER), ("date", DATE)):
        path = bin_dir / name
        path.write_text(body, encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return {
        **{k: v for k, v in os.environ.items() if k not in ("ALERT_WEBHOOK_URL", "ALERT_LOG")},
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "HOME": str(tmp_path),
        "PAPER_WORKTREE": str(tmp_path / "wt"),
        "PAPER_LOG": str(tmp_path / "paper.log"),
        "ALERT_WEBHOOK_URL": "",
        "ALERT_LOG": str(tmp_path / "alerts.log"),
        "BACKUP_OK_MARKER": str(tmp_path / "no-marker"),
        "FAKE_NOW": "2026-12-04 11:35:00",
    }


def run(env, row: str, **extra) -> list[str]:
    """토스 뉴스 경보 줄만(다른 report_* 는 가짜 docker 라 빈 값으로 운다). 알림 통로까지 간 것도 확인한다."""
    proc = subprocess.run(["bash", str(SCRIPT)], env={**env, "FAKE_ROW": row, **extra},
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
    warns = [line for line in proc.stdout.splitlines() if "⚠️ 토스 뉴스" in line]
    if warns:
        assert "토스 뉴스" in Path(env["ALERT_LOG"]).read_text(encoding="utf-8")
    return warns


def test_fresh_is_quiet(env):
    assert run(env, "2026-12-03|2026-12-04|2026-12-03") == []


def test_collected_on_previous_trading_day_is_enough(env):
    """오전 점검(11:35)엔 오늘 17:10 종목별 수집 전이다 — 전 거래일 것이면 조용하다."""
    assert run(env, "2026-12-03|2026-12-03|2026-12-03") == []


def test_stale_highlight_and_feed_warn_once(env):
    """2026-10-30~ 토스 차단: 둘 다 10-29 에서 멈췄다 — 경보 한 줄에 둘 다 담는다."""
    warns = run(env, "2026-12-03|2026-10-29|2026-10-29")
    assert len(warns) == 1
    assert "news_articles(toss) 마지막 수집 2026-10-29" in warns[0]
    assert "종목별 피드 원장 마지막 done 2026-10-29" in warns[0]


def test_only_feed_stale(env):
    warns = run(env, "2026-12-03|2026-12-04|2026-12-01")
    assert len(warns) == 1 and "종목별" in warns[0] and "news_articles" not in warns[0]


def test_never_collected_warns(env):
    warns = run(env, "2026-12-03|없음|없음")
    assert len(warns) == 1 and "마지막 수집 없음" in warns[0]


def test_db_down_warns(env):
    warns = run(env, "", FAKE_DB_DOWN="1")
    assert len(warns) == 1 and "점검 실패" in warns[0]
