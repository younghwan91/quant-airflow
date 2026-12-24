"""backup_to_gdrive.sh ``BACKUP_ONLY=ticks-today`` — 하루 경계와 비밀번호 노출 (DB·드라이브 불요).

가짜 docker·rclone 으로 스크립트를 그대로 돌린다. ``.env`` 를 읽으므로 임시 레포에 스크립트만 복사해 쓴다.
"""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
from datetime import date
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]

DOCKER = r"""#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DOCKER_LOG"
printf 'code,ts\n005930,x\n'
"""
# copyto 는 원본을 그대로 두고, md5sum 은 마지막에 올린 파일의 값을 돌려준다(verify_upload 통과).
RCLONE = r"""#!/usr/bin/env bash
case "$1" in
  copyto) cp "$2" "$FAKE_UPLOAD" ;;
  md5sum) md5sum "$FAKE_UPLOAD" ;;
esac
"""


def _run(tmp_path) -> str:
    repo, bin_dir = tmp_path / "repo", tmp_path / "bin"
    (repo / "scripts").mkdir(parents=True)
    bin_dir.mkdir()
    shutil.copy(REPO / "scripts" / "backup_to_gdrive.sh", repo / "scripts")
    (repo / ".env").write_text("TIMESCALE_USER=u\nTIMESCALE_PASSWORD=pw-not-real\nTIMESCALE_DB=d\n", encoding="utf-8")
    for name, body in (("docker", DOCKER), ("rclone", RCLONE)):
        path = bin_dir / name
        path.write_text(body, encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IEXEC)
    log = tmp_path / "docker.log"
    proc = subprocess.run(
        ["bash", str(repo / "scripts" / "backup_to_gdrive.sh")], capture_output=True, text=True, timeout=60,
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "HOME": str(tmp_path), "BACKUP_ONLY": "ticks-today",
             "FAKE_DOCKER_LOG": str(log), "FAKE_UPLOAD": str(tmp_path / "up")})
    assert proc.returncode == 0, proc.stderr
    return log.read_text(encoding="utf-8")


def test_day_range_is_wall_clock_midnight_to_midnight(tmp_path):
    """ts 는 시간대 없는 KST 벽시계다 — ``+09`` 를 붙이면 UTC 세션에서 상한이 그날 15:00 이 된다."""
    calls = _run(tmp_path)
    today = date.today().isoformat()
    for table in ("ticks", "quotes", "quote_events"):
        assert f"FROM {table} WHERE ts >= '{today}'::date AND ts < '{today}'::date + 1)" in calls
    assert "+09" not in calls and "timestamptz" not in calls


def test_password_is_not_on_the_command_line(tmp_path):
    assert "pw-not-real" not in _run(tmp_path)
