"""collectors.proc.stream_subprocess — Popen 인자·줄 단위 마스킹·반환코드. 실제 자식 프로세스 없음."""

from __future__ import annotations

import subprocess
from unittest.mock import MagicMock, patch

import pytest

from collectors.proc import hide_db_dsn, stream_subprocess


def _fake_proc(lines, returncode):
    proc = MagicMock()
    proc.stdout = list(lines)
    proc.returncode = returncode
    proc.__enter__.return_value = proc
    proc.__exit__.return_value = False
    return proc


def test_streams_masked_lines_with_prefix_and_returns_code(capsys):
    fake = _fake_proc(["hello\n", "db postgresql://u:pw@h/x\n", "GET /q?api_key=abc\n"], 3)
    with patch("subprocess.Popen", return_value=fake):
        rc = stream_subprocess(["python", "-m", "x"], env={"A": "1"}, prefix="> ")
    assert rc == 3  # 실패 처리는 호출부 몫 — 여기선 던지지 않는다
    out = capsys.readouterr().out.splitlines()
    assert out == ["> hello", "> db postgresql://u:***@h/x", "> GET /q?api_key=***"]


def test_popen_gets_pipe_merged_stderr_line_buffering_and_unbuffered_env():
    fake = _fake_proc([], 0)
    env = {"A": "1"}
    with patch("subprocess.Popen", return_value=fake) as popen:
        stream_subprocess(["cmd"], env=env, cwd="/work")
    args, kwargs = popen.call_args
    assert args == (["cmd"],)
    assert kwargs["cwd"] == "/work"
    assert kwargs["env"] == {"A": "1", "PYTHONUNBUFFERED": "1"}
    assert kwargs["stdout"] is subprocess.PIPE
    assert kwargs["stderr"] is subprocess.STDOUT
    assert kwargs["text"] is True and kwargs["bufsize"] == 1
    assert env == {"A": "1"}  # 호출부 dict 는 건드리지 않는다


def test_env_none_inherits_process_environment(monkeypatch):
    monkeypatch.setenv("PROC_EDGE_MARK", "yes")
    fake = _fake_proc([], 0)
    with patch("subprocess.Popen", return_value=fake) as popen:
        stream_subprocess(["cmd"])
    kwargs = popen.call_args.kwargs
    assert kwargs["env"]["PROC_EDGE_MARK"] == "yes"
    assert kwargs["env"]["PYTHONUNBUFFERED"] == "1"
    assert kwargs["cwd"] is None


def test_no_output_prints_nothing(capsys):
    with patch("subprocess.Popen", return_value=_fake_proc([], 0)):
        assert stream_subprocess(["cmd"]) == 0
    assert capsys.readouterr().out == ""


def test_trailing_whitespace_is_stripped_but_blank_lines_kept(capsys):
    with patch("subprocess.Popen", return_value=_fake_proc(["a  \n", "\n", "b\r\n"], 0)):
        stream_subprocess(["cmd"])
    assert capsys.readouterr().out == "a\n\nb\n"


def test_missing_executable_propagates():
    with patch("subprocess.Popen", side_effect=FileNotFoundError("nope")):
        with pytest.raises(FileNotFoundError):
            stream_subprocess(["does-not-exist"])


# ── hide_db_dsn: argv 의 DSN → 자식 env(AUDIT M-03) ─────────────────────────

_DSN = "postgresql://u:pw@h:5432/kr_quant"


def test_hide_db_dsn_moves_dsn_to_env_and_keeps_existing_env():
    cmd = ["py", "-m", "collectors.wics", "--db", _DSN, "--prod"]
    env = {"KIWOOM_APP_KEY": "k", "PATH": "/bin"}
    child_cmd, child_env = hide_db_dsn(cmd, env)
    assert child_cmd == ["py", "-m", "collectors.wics", "--db", "env:KR_QUANT_DB", "--prod"]
    assert not any("pw" in a for a in child_cmd)
    assert child_env == {"KIWOOM_APP_KEY": "k", "PATH": "/bin", "KR_QUANT_DB": _DSN}
    assert cmd[4] == _DSN and "KR_QUANT_DB" not in env  # 호출부 목록·dict 는 그대로


def test_hide_db_dsn_env_none_starts_from_process_environment(monkeypatch):
    monkeypatch.setenv("PROC_EDGE_MARK", "yes")
    _, child_env = hide_db_dsn(["py", "-m", "collectors.wics", "--db", _DSN], None)
    assert child_env is not None
    assert child_env["PROC_EDGE_MARK"] == "yes"
    assert child_env["KR_QUANT_DB"] == _DSN


def test_hide_db_dsn_overrides_stale_kr_quant_db_with_explicit_db():
    _, child_env = hide_db_dsn(["py", "-m", "collectors.wics", "--db", _DSN], {"KR_QUANT_DB": "old"})
    assert child_env == {"KR_QUANT_DB": _DSN}


@pytest.mark.parametrize("cmd", [
    # 다른 레포 모듈은 센티널을 모른다 — 바꾸면 sqlite "env:KR_QUANT_DB" 를 연다.
    ["py", "-m", "swing_it.price_adjust", "--rebuild-db", "--db", _DSN],
    # sqlite 경로는 비밀이 아니다.
    ["py", "-m", "collectors.wics", "--db", "/tmp/x.db"],
    # --db 없음.
    ["py", "-m", "collectors.data_checks"],
    # 서로 다른 DSN 둘은 환경변수 하나로 못 옮긴다.
    ["py", "-m", "collectors.wics", "--db", _DSN, "--db", "postgres://v:pw@h/y"],
    # 값 없는 끝의 --db.
    ["py", "-m", "collectors.wics", "--db"],
    # -m 이 없다.
    ["py", "script.py", "--db", _DSN],
])
def test_hide_db_dsn_leaves_other_commands_untouched(cmd):
    env = {"A": "1"}
    child_cmd, child_env = hide_db_dsn(cmd, env)
    assert child_cmd == cmd
    assert child_env is env


def test_hide_db_dsn_same_dsn_twice_replaces_both():
    child_cmd, child_env = hide_db_dsn(["py", "-m", "collectors.x", "--db", _DSN, "--db", _DSN], {})
    assert child_cmd.count("env:KR_QUANT_DB") == 2
    assert child_env == {"KR_QUANT_DB": _DSN}
