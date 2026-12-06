"""collectors.alert — 형식 경계값·CLI 인자·stdin 실패 경로. 웹훅·네트워크 없음(urlopen 은 패치)."""

from __future__ import annotations

import io
import sys
from unittest.mock import patch

import pytest

from collectors import alert
from collectors.alert import (
    BODY_LIMIT,
    EXC_LIMIT,
    TITLE_LIMIT,
    format_message,
    format_task_failure,
    notify,
)

CUT = "…(잘림, 전체는 로그)"
INFO, ERROR, WARN = alert._EMOJI["info"], alert._EMOJI["error"], alert._EMOJI["warn"]


@pytest.fixture
def alert_log(tmp_path, monkeypatch):
    path = tmp_path / "alerts.log"
    monkeypatch.setenv("ALERT_LOG", str(path))
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    return path


# ── format_message ──────────────────────────────────────────────────────────


def test_unknown_level_falls_back_to_info_emoji():
    assert format_message("debug", "t", host="h") == f"[h] {INFO} t"


def test_title_is_stripped():
    assert format_message("error", "  t  ", host="h") == f"[h] {ERROR} t"


def test_title_exactly_at_limit_is_not_cut():
    msg = format_message("warn", "T" * TITLE_LIMIT, host="h")
    assert msg == f"[h] {WARN} {'T' * TITLE_LIMIT}"
    assert "…" not in msg


def test_body_exactly_at_limit_is_not_cut_one_more_is():
    exact = format_message("warn", "t", "x" * BODY_LIMIT, host="h")
    assert CUT not in exact and "x" * BODY_LIMIT in exact
    over = format_message("warn", "t", "x" * (BODY_LIMIT + 1), host="h")
    assert CUT in over and "x" * (BODY_LIMIT + 1) not in over
    assert over.endswith("```")


def test_none_body_is_title_only():
    assert format_message("info", "t", None, host="h") == f"[h] {INFO} t"


# ── format_task_failure ─────────────────────────────────────────────────────


def test_task_failure_missing_exception_and_log_url_say_none():
    title, body = format_task_failure(
        dag_id="d", task_id="t", run_id="r", try_number="3", exc_text="   ", log_url="")
    assert title == "Airflow d.t 최종 실패 (try 3)"
    assert body == "run_id: r\nexception: (없음)\nlog: (없음)"


def test_task_failure_exception_exactly_at_limit_is_kept_whole():
    _, body = format_task_failure(
        dag_id="d", task_id="t", run_id="r", try_number=1, exc_text="E" * EXC_LIMIT, log_url="u")
    assert f"exception: {'E' * EXC_LIMIT}\n" in body
    assert "…" not in body


# ── notify ──────────────────────────────────────────────────────────────────


def test_notify_masks_dsn_in_marker_and_local_log(alert_log, capsys):
    with patch("urllib.request.urlopen") as urlopen:
        assert notify("error", "postgresql://u:pw@h/db down", "cmd --db postgresql://u:pw@h/db") is False
    urlopen.assert_not_called()
    out = capsys.readouterr().out
    assert "u:***@h" in out and "pw@" not in out
    text = alert_log.read_text(encoding="utf-8")
    assert "u:***@h" in text and "pw@" not in text


def test_notify_blank_webhook_url_is_treated_as_missing(alert_log, monkeypatch, capsys):
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "   ")
    with patch("urllib.request.urlopen") as urlopen:
        assert notify("warn", "t") is False
    urlopen.assert_not_called()
    assert "[alert.py] logged-only warn: t" in capsys.readouterr().out


def test_notify_empty_body_logs_title_line_only(alert_log):
    notify("info", "제목만", "")
    lines = alert_log.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1 and lines[0].endswith("info 제목만")


# ── main (CLI) ──────────────────────────────────────────────────────────────


def test_main_with_one_arg_prints_usage_and_returns_zero(monkeypatch, capsys):
    called = []
    monkeypatch.setattr(alert, "notify", lambda *a: called.append(a))
    assert alert.main(["warn"]) == 0
    assert "usage" in capsys.readouterr().err
    assert called == []


def test_main_joins_extra_args_into_body(monkeypatch):
    called = []
    monkeypatch.setattr(alert, "notify", lambda *a: called.append(a))
    assert alert.main(["warn", "제목", "첫", "둘"]) == 0
    assert called == [("warn", "제목", "첫 둘")]


def test_main_swallows_notify_exception(monkeypatch, capsys):
    def boom(*a):
        raise RuntimeError("x")

    monkeypatch.setattr(alert, "notify", boom)
    assert alert.main(["error", "t", "b"]) == 0
    assert "[alert.py] failed: RuntimeError: x" in capsys.readouterr().out


# ── _read_stdin ─────────────────────────────────────────────────────────────


def test_read_stdin_none_is_empty(monkeypatch):
    monkeypatch.setattr(sys, "stdin", None)
    assert alert._read_stdin() == ""


def test_read_stdin_text_stream_without_buffer(monkeypatch):
    monkeypatch.setattr(sys, "stdin", io.StringIO("본문\n"))
    assert alert._read_stdin() == "본문\n"


def test_read_stdin_binary_buffer_replaces_bad_utf8(monkeypatch):
    stream = io.TextIOWrapper(io.BytesIO(b"ok \xff end"), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", stream)
    assert alert._read_stdin() == "ok � end"


def test_read_stdin_broken_stream_is_empty(monkeypatch):
    class Broken:
        def isatty(self):
            raise OSError("closed")

    monkeypatch.setattr(sys, "stdin", Broken())
    assert alert._read_stdin() == ""
