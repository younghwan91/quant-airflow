"""daily_health_check.sh 의 report_earnings_disclosures — 가짜 docker·date 로 스크립트를 그대로 돌린다(DB 불요)."""

from __future__ import annotations

import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "daily_health_check.sh"

# SQL 을 보고 답한다 — 이 점검의 두 쿼리 말고는 빈 답(다른 점검의 경보는 여기서 안 본다).
DOCKER = r"""#!/usr/bin/env bash
sql="$*"
case "$sql" in
  *"dag_id = 'daily_dart_filing_dates'"*)
    [ -n "${FAKE_META_DOWN:-}" ] && exit 1
    printf '%s\n' "${FAKE_RUN:-}" ;;
  *"FROM earnings_disclosures"*) printf '%s\n' "${FAKE_ED:-}" ;;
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
    }


def run(env, now: str, **fake) -> list[str]:
    out = subprocess.run(["bash", str(SCRIPT)], env={**env, "FAKE_NOW": now, **fake},
                         capture_output=True, text=True, check=True, cwd=REPO).stdout
    return [line for line in out.splitlines() if "earnings_disclosures:" in line]


def warned(lines: list[str]) -> list[str]:
    return [line for line in lines if "⚠️" in line]


def test_fresh_run_and_data_is_quiet(env):
    lines = run(env, "2026-12-08 11:35", FAKE_RUN="2026-12-07 20:12|15", FAKE_ED="2026-12-07|1")
    assert not warned(lines)
    assert any("마지막 성공 2026-12-07 20:12" in line for line in lines)


def test_weekend_gap_is_quiet(env):
    # 금 20:10 → 월 11:35 = 64시간 — 주말마다 울리면 안 된다
    assert not warned(run(env, "2026-12-14 11:35", FAKE_RUN="2026-12-11 20:12|63", FAKE_ED="2026-12-11|3"))


def test_stopped_dag_warns(env):
    lines = warned(run(env, "2026-12-17 11:35", FAKE_RUN="2026-12-11 20:12|135", FAKE_ED="2026-12-11|6"))
    assert len(lines) == 1 and "런이 멈췄다" in lines[0]


def test_no_run_before_cutoff_is_quiet_after_cutoff_warns(env):
    assert not warned(run(env, "2026-12-07 18:10", FAKE_RUN="", FAKE_ED="2026-12-04|3"))
    lines = warned(run(env, "2026-12-08 18:10", FAKE_RUN="", FAKE_ED="2026-12-04|4"))
    assert len(lines) == 1 and "성공 런이 하나도 없다" in lines[0]


def test_stale_data_warns_even_if_runs_succeed(env):
    # 수집기는 초록불인데 두 달째 아무것도 안 넣는 경우(2026-10-12~12-06 의 모양)
    lines = warned(run(env, "2026-12-08 11:35", FAKE_RUN="2026-12-07 20:12|15", FAKE_ED="2026-10-12|57"))
    assert len(lines) == 1 and "2026-10-12 (57일 전)" in lines[0]


def test_quiet_season_under_40_days_is_quiet(env):
    assert not warned(run(env, "2027-01-04 11:35", FAKE_RUN="2027-01-01 20:12|63", FAKE_ED="2026-12-01|34"))


def test_db_failures_warn(env):
    lines = warned(run(env, "2026-12-08 11:35", FAKE_META_DOWN="1", FAKE_ED=""))
    assert len(lines) == 2
