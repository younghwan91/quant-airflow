"""collectors.config — DSN/쿼리 키 마스킹과 .env 키 로딩의 경계. 네트워크·DB 없음.

가짜 비밀번호는 6자 미만, api_key 값은 16자 미만으로 둔다 — CI 시크릿 스캐너 규칙(CLAUDE.md §6).
"""

from __future__ import annotations

from pathlib import Path

import pytest

from collectors.config import DART_KEY_ENV_VARS, load_keys, mask_dsn, mask_secrets


# ── mask_dsn ────────────────────────────────────────────────────────────────


def test_mask_dsn_hides_password_keeps_user_host_port_db():
    assert mask_dsn("postgresql://u:pw@h:5432/db") == "postgresql://u:***@h:5432/db"


def test_mask_dsn_empty_and_none_become_empty_string():
    assert mask_dsn(None) == ""
    assert mask_dsn("") == ""


def test_mask_dsn_without_password_is_unchanged():
    assert mask_dsn("postgresql://u@h/db") == "postgresql://u@h/db"
    # host:port 만 있고 사용자가 없으면 '@' 가 없어 비밀번호로 오인하지 않는다
    assert mask_dsn("postgresql://h:5432/db") == "postgresql://h:5432/db"


def test_mask_dsn_sqlite_path_and_path_object_pass_through():
    assert mask_dsn("data/kr_quant.db") == "data/kr_quant.db"
    assert mask_dsn(Path("/x/y.db")) == "/x/y.db"


def test_mask_dsn_masks_every_dsn_in_a_log_line():
    line = "src postgresql://a:p1@h1/x dst postgres://b:p2@h2/y"
    out = mask_dsn(line)
    assert out == "src postgresql://a:***@h1/x dst postgres://b:***@h2/y"
    assert "p1" not in out and "p2" not in out


# ── mask_secrets ────────────────────────────────────────────────────────────


def test_mask_secrets_masks_query_keys_case_insensitively():
    assert mask_secrets("GET /t?api_key=abc&x=1") == "GET /t?api_key=***&x=1"
    assert mask_secrets("GET /t?APIKEY=abc") == "GET /t?APIKEY=***"
    assert mask_secrets("u?token=zz end") == "u?token=*** end"


@pytest.mark.xfail(strict=True, reason="AUDIT_MASTER L-04: 정규식 \\b 때문에 access_token= 처럼 앞에 단어 문자가 붙으면 못 가린다")
def test_mask_secrets_masks_prefixed_token_names():
    assert "abc" not in mask_secrets("GET /t?access_token=abc")


def test_mask_secrets_combines_dsn_and_query_masking():
    out = mask_secrets("db postgresql://u:pw@h/d url /q?api_key=abc")
    assert out == "db postgresql://u:***@h/d url /q?api_key=***"


def test_mask_secrets_none_and_plain_text():
    assert mask_secrets(None) == ""
    assert mask_secrets("rows=0 done") == "rows=0 done"


# ── load_keys ───────────────────────────────────────────────────────────────


@pytest.fixture
def no_kiwoom_env(monkeypatch):
    monkeypatch.delenv("KIWOOM_APP_KEY", raising=False)
    monkeypatch.delenv("KIWOOM_APP_SECRET", raising=False)


def test_load_keys_reads_env_file_strips_quotes_and_skips_comments(tmp_path, no_kiwoom_env):
    env = tmp_path / ".env"
    env.write_text(
        "# KIWOOM_APP_KEY=commented\n"
        "NOEQUALS\n"
        '  KIWOOM_APP_KEY = "k1"  \n'
        "KIWOOM_APP_SECRET='s=1'\n",
        encoding="utf-8",
    )
    assert load_keys(env) == ("k1", "s=1")


def test_load_keys_env_vars_win_over_file(tmp_path, no_kiwoom_env, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("KIWOOM_APP_KEY=filek\nKIWOOM_APP_SECRET=files\n", encoding="utf-8")
    monkeypatch.setenv("KIWOOM_APP_KEY", "envk")
    # 시크릿은 환경에 없으니 파일에서, 키는 환경 값 그대로
    assert load_keys(env) == ("envk", "files")


def test_load_keys_skips_file_when_env_has_both(tmp_path, monkeypatch):
    monkeypatch.setenv("KIWOOM_APP_KEY", "envk")
    monkeypatch.setenv("KIWOOM_APP_SECRET", "envs")
    assert load_keys(tmp_path / "missing.env") == ("envk", "envs")


def test_load_keys_missing_everything_raises(tmp_path, no_kiwoom_env):
    with pytest.raises(RuntimeError, match="KIWOOM_APP_KEY"):
        load_keys(tmp_path / "missing.env")


def test_load_keys_empty_values_count_as_missing(tmp_path, no_kiwoom_env, monkeypatch):
    monkeypatch.setenv("KIWOOM_APP_KEY", "")
    env = tmp_path / ".env"
    env.write_text("KIWOOM_APP_KEY=\nKIWOOM_APP_SECRET=s1\n", encoding="utf-8")
    with pytest.raises(RuntimeError):
        load_keys(env)


def test_load_keys_only_one_present_raises(tmp_path, no_kiwoom_env):
    env = tmp_path / ".env"
    env.write_text("KIWOOM_APP_KEY=k1\n", encoding="utf-8")
    with pytest.raises(RuntimeError):
        load_keys(env)


# ── DART_KEY_ENV_VARS ───────────────────────────────────────────────────────


def test_dart_key_env_vars_primary_first_and_unique():
    assert DART_KEY_ENV_VARS[0] == "DART_API_KEY"
    assert len(set(DART_KEY_ENV_VARS)) == len(DART_KEY_ENV_VARS)
    assert all(name.startswith("DART_API_KEY") for name in DART_KEY_ENV_VARS)
