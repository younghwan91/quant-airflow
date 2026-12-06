"""daily_health_check.sh 의 report_consensus_freshness — 가짜 docker·date 로 스크립트를 그대로 돌린다(DB 불요).

감사 H-03: naver_consensus 0행 런이 `DONE rows=0` exit 0 이었고 consensus 는 헬스체크 대상도 아니었다.
"""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "daily_health_check.sh"

# 신선도 쿼리(consensus 를 묻는 것)에만 FAKE_ROW 로 답한다. 받은 SQL 은 FAKE_SQL_LOG 에 남긴다 —
# 11:35/18:10 기대일 비교 연산자를 확인하려고.
DOCKER = r"""#!/usr/bin/env bash
sql="$*"
case "$sql" in
  *"FROM consensus"*)
    printf '%s\n' "$sql" >> "$FAKE_SQL_LOG"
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
        "FAKE_SQL_LOG": str(tmp_path / "sql.log"),
        "FAKE_NOW": "2026-12-04 11:35:00",
    }


def run(env, row: str, **extra) -> list[str]:
    """consensus 경보 줄만(다른 report_* 는 가짜 docker 라 빈 값으로 운다). 알림 통로까지 간 것도 확인한다."""
    proc = subprocess.run(["bash", str(SCRIPT)], env={**env, "FAKE_ROW": row, **extra},
                          capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, proc.stderr
    warns = [line for line in proc.stdout.splitlines() if "⚠️ consensus" in line]
    if warns:
        assert "consensus" in Path(env["ALERT_LOG"]).read_text(encoding="utf-8")
    return warns


def test_previous_trading_day_is_fresh_in_the_morning(env):
    """11:35 엔 오늘 17:00 수집 전 — 전 거래일 행이면 조용하고, 기대일은 오늘을 뺀(<) 거래일이다."""
    assert run(env, "2026-12-03|2026-12-03|649") == []
    assert "date < '2026-12-04'" in Path(env["FAKE_SQL_LOG"]).read_text(encoding="utf-8")


def test_evening_check_expects_today(env):
    """18:10 엔 오늘 daily_bars 가 있으면 오늘이 기대일(<=) — 17:00 수집이 0행이면 운다."""
    warns = run(env, "2026-12-04|2026-12-03|649", FAKE_NOW="2026-12-04 18:10:00")
    assert len(warns) == 1 and "기대 거래일 2026-12-04" in warns[0]
    assert "date <= '2026-12-04'" in Path(env["FAKE_SQL_LOG"]).read_text(encoding="utf-8")


def test_evening_check_fresh_is_quiet(env):
    assert run(env, "2026-12-04|2026-12-04|650", FAKE_NOW="2026-12-04 18:10:00") == []


def test_stale_warns(env):
    warns = run(env, "2026-12-03|2026-11-28|660")
    assert len(warns) == 1 and "최신 2026-11-28" in warns[0]


def test_partial_collection_warns(env):
    warns = run(env, "2026-12-03|2026-12-03|42")
    assert len(warns) == 1 and "42행" in warns[0]


def test_never_collected_warns(env):
    warns = run(env, "2026-12-03|없음|0")
    assert len(warns) == 1 and "최신 없음" in warns[0]


def test_db_down_warns(env):
    warns = run(env, "", FAKE_DB_DOWN="1")
    assert len(warns) == 1 and "점검 실패" in warns[0]
