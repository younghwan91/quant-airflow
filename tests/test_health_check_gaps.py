"""daily_health_check.sh 의 report_failures 창·report_import_errors·report_bars_raw_freshness.

가짜 docker·date 로 스크립트를 그대로 돌린다(DB 불요). 감사 N-02(18:10 뒤 시작한 태스크 실패와
daily_bars_raw 가 어느 점검에도 안 듦)·N-08(DAG import error 미점검).
"""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "daily_health_check.sh"

# 세 점검의 쿼리에만 답한다. 받은 SQL 은 FAKE_SQL_LOG 에 남긴다 — 실패 창 조건을 확인하려고.
DOCKER = r"""#!/usr/bin/env bash
sql="$*"
case "$sql" in
  *"FROM task_instance"*)
    printf '%s\n' "$sql" >> "$FAKE_SQL_LOG"
    [ -n "${FAKE_META_DOWN:-}" ] && exit 1
    printf '%s\n' "${FAKE_FAILED:-}" ;;
  *"FROM import_error"*)
    [ -n "${FAKE_META_DOWN:-}" ] && exit 1
    printf '%s\n' "${FAKE_IMPORT-0|}" ;;
  *"FROM daily_bars_raw"*)
    [ -n "${FAKE_DB_DOWN:-}" ] && exit 1
    printf '%s\n' "${FAKE_RAW:-}" ;;
  *"is_paused"*)
    [ -n "${FAKE_META_DOWN:-}" ] && exit 1 ;;
  *"SELECT EXISTS (SELECT 1 FROM ticks"*) printf '%s\n' "${FAKE_TICKS:-t}" ;;
  *"SELECT COUNT(*) FROM daily_bars WHERE date"*) printf '%s\n' "${FAKE_BARS:-0}" ;;
  *) ;;
esac
exit 0
"""
# 모든 조회는 서버 시한을 달고 나가야 한다(락에 걸리면 알림이 안 나간다) — 안 단 호출을 남긴다.
DOCKER = DOCKER.replace('sql="$*"\n', 'sql="$*"\ncase "$sql" in *statement_timeout=*) ;; *) echo x >> "$FAKE_SQL_LOG.untimed" ;; esac\n')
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
        "FAKE_NOW": "2026-12-08 11:35:00",
        "FAKE_RAW": "2026-12-07|2026-12-07|2640|2645",
    }


def run(env, label: str, **extra) -> list[str]:
    """label 이 든 ⚠️ 줄만(다른 report_* 는 가짜 docker 라 빈 값으로 운다). 알림 통로까지 간 것도 확인한다."""
    proc = subprocess.run(["bash", str(SCRIPT)], env={**env, **extra},
                          capture_output=True, text=True, timeout=60, cwd=REPO)
    assert proc.returncode == 0, proc.stderr
    warns = [line for line in proc.stdout.splitlines() if "⚠️" in line and label in line]
    if warns:
        assert label in Path(env["ALERT_LOG"]).read_text(encoding="utf-8")
    return warns


# --- report_failures (N-02) -------------------------------------------------------------------


def test_failures_window_is_last_24h_by_end_date(env):
    """창이 '오늘 00:00 KST 이후 시작' 이면 18:10 뒤 시작한 태스크 실패가 어느 실행에도 안 든다."""
    assert run(env, "실패한 태스크") == []
    sql = Path(env["FAKE_SQL_LOG"]).read_text(encoding="utf-8")
    assert "interval '24 hours'" in sql
    assert "end_date" in sql
    assert "date_trunc('day'" not in sql


def test_failures_warn(env):
    warns = run(env, "실패한 태스크", FAKE_FAILED="daily_bars_raw.collect_raw,weekly_wics.collect")
    assert len(warns) == 1 and "daily_bars_raw.collect_raw" in warns[0]


def test_failures_meta_down_warns(env):
    """조회 실패를 '없음' 으로 넘기지 않는다."""
    warns = run(env, "실패한 태스크", FAKE_META_DOWN="1")
    assert len(warns) == 1 and "조회 실패" in warns[0]


def test_paused_meta_down_warns(env):
    """메타 DB 조회 실패가 'paused 인 DAG: 없음' 으로 찍히지 않는다."""
    warns = run(env, "paused 인 DAG", FAKE_META_DOWN="1")
    assert len(warns) == 1 and "조회 실패" in warns[0]


def test_every_query_has_a_server_side_timeout(env):
    """2026-10-13 락 사고 때 시한 없는 조회가 11:35·18:10 두 실행을 이튿날까지 붙잡아 경보가 0건이었다."""
    run(env, "실패한 태스크", FAKE_NOW="2026-12-08 18:10:00")
    assert not Path(env["FAKE_SQL_LOG"] + ".untimed").exists()


# --- 틱 0행 거래일 -----------------------------------------------------------------------------


@pytest.mark.parametrize("ticks, bars, now, expected", [
    ("f", "2634", "2026-10-28 18:10:00", 1),   # 일봉은 있는데 틱이 0행 — 수집이 죽은 거래일(실제 사고)
    ("t", "2634", "2026-10-28 18:10:00", 0),   # 정상
    ("f", "0", "2026-10-09 18:10:00", 0),      # 휴장일(한글날) — 둘 다 없다
    ("f", "0", "2026-10-28 11:35:00", 0),      # 오전 실행은 커버리지를 안 본다
])
def test_trading_day_without_ticks_warns(env, ticks, bars, now, expected):
    warns = run(env, "틱 수집이 죽었다", FAKE_TICKS=ticks, FAKE_BARS=bars, FAKE_NOW=now)
    assert len(warns) == expected


# --- report_import_errors (N-08) --------------------------------------------------------------


def test_no_import_errors_is_quiet(env):
    assert run(env, "import error") == []


def test_import_errors_warn(env):
    warns = run(env, "import error", FAKE_IMPORT="2|daily_bars_raw.py,daily_consensus.py")
    assert len(warns) == 1 and "2건" in warns[0] and "daily_consensus.py" in warns[0]


def test_import_errors_meta_down_warns(env):
    warns = run(env, "import error", FAKE_META_DOWN="1")
    assert len(warns) == 1 and "조회 실패" in warns[0]


def test_import_errors_empty_answer_warns(env):
    warns = run(env, "import error", FAKE_IMPORT="")
    assert len(warns) == 1 and "빈 답" in warns[0]


# --- report_bars_raw_freshness (N-02) ---------------------------------------------------------


def test_bars_raw_fresh_is_quiet(env):
    assert run(env, "daily_bars_raw:") == []


def test_bars_raw_fresh_in_evening_is_quiet(env):
    """18:10 은 19:00 런 전 — 전 거래일 행이면 조용하다."""
    assert run(env, "daily_bars_raw:", FAKE_NOW="2026-12-08 18:10:00") == []


def test_bars_raw_stale_warns(env):
    warns = run(env, "daily_bars_raw:", FAKE_RAW="2026-12-07|2026-12-04|0|2645")
    assert len(warns) == 1 and "최신 2026-12-04" in warns[0] and "2026-12-07" in warns[0]


def test_bars_raw_never_collected_warns(env):
    warns = run(env, "daily_bars_raw:", FAKE_RAW="2026-12-07|없음|0|2645")
    assert len(warns) == 1 and "최신 없음" in warns[0]


def test_bars_raw_partial_warns(env):
    warns = run(env, "daily_bars_raw:", FAKE_RAW="2026-12-07|2026-12-07|900|2645")
    assert len(warns) == 1 and "900행" in warns[0]


def test_bars_raw_db_down_warns(env):
    warns = run(env, "daily_bars_raw:", FAKE_RAW="", FAKE_DB_DOWN="1")
    assert len(warns) == 1 and "점검 실패" in warns[0]
