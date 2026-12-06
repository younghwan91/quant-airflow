"""collectors/settings.py — 환경변수 이름·기본값이 예전 호출 지점과 같은지, 별칭이 필드와 같은지.

순수 테스트다: 가짜 매핑만 넘기고 os.environ·DB·네트워크를 건드리지 않는다.
"""

from __future__ import annotations

import dataclasses
import urllib.parse

import pytest

from collectors import alert, config, kiwoom_cli, news_judge, storage
from collectors.settings import (
    DART_KEY_ENV_VARS,
    LIMITS,
    AlertSettings,
    AnthropicSettings,
    DartSettings,
    DbSettings,
    KiwoomSettings,
    Limits,
    SharadarPaths,
    TimescaleSettings,
)

_TS_ENV = {
    "TIMESCALE_USER": "u",
    "TIMESCALE_PASSWORD": "pw",
    "TIMESCALE_HOST": "h",
    "TIMESCALE_DB": "kr_quant",
}


# ── TimescaleSettings ───────────────────────────────────────────────────────


def _old_timescale_dsn(environ):
    """dags/_common.timescale_dsn 의 예전 본문 그대로(os.environ 대신 매핑)."""
    return (
        f"postgresql://{environ['TIMESCALE_USER']}:{environ['TIMESCALE_PASSWORD']}"
        f"@{environ['TIMESCALE_HOST']}:{environ.get('TIMESCALE_PORT', '5432')}"
        f"/{environ['TIMESCALE_DB']}"
    )


def test_timescale_default_port_matches_old_dsn():
    s = TimescaleSettings.from_env(_TS_ENV)
    assert s.port == "5432"
    assert s.dsn == _old_timescale_dsn(_TS_ENV) == "postgresql://u:pw@h:5432/kr_quant"


def test_timescale_explicit_port():
    env = {**_TS_ENV, "TIMESCALE_PORT": "5433"}
    assert TimescaleSettings.from_env(env).dsn == _old_timescale_dsn(env)


def test_timescale_dsn_percent_encodes_user_and_password():
    # AUDIT L-02: @ / : % 공백이 든 비밀번호도 URI 가 깨지지 않고, 마스킹이 통째로 가린다.
    raw_pw = "p@ss/w:rd% x"
    env = {**_TS_ENV, "TIMESCALE_USER": "us er@x", "TIMESCALE_PASSWORD": raw_pw}
    dsn = TimescaleSettings.from_env(env).dsn
    assert dsn.startswith("postgresql://us%20er%40x:p%40ss%2Fw%3Ard%25%20x@h:5432/kr_quant")  # allowlist-secret

    parts = urllib.parse.urlsplit(dsn)
    assert (parts.hostname, parts.port, parts.path) == ("h", 5432, "/kr_quant")
    assert urllib.parse.unquote(parts.username) == "us er@x"
    assert urllib.parse.unquote(parts.password) == raw_pw  # libpq 도 userinfo 를 이렇게 디코딩한다

    masked = config.mask_dsn(dsn)
    assert masked == "postgresql://us%20er%40x:***@h:5432/kr_quant"
    assert "ss" not in masked


@pytest.mark.parametrize("missing", sorted(_TS_ENV))
def test_timescale_missing_required_raises_same_keyerror(missing):
    env = {k: v for k, v in _TS_ENV.items() if k != missing}
    with pytest.raises(KeyError) as new:
        TimescaleSettings.from_env(env)
    with pytest.raises(KeyError) as old:
        _old_timescale_dsn(env)
    assert new.value.args == old.value.args == (missing,)


def test_timescale_first_missing_key_order_matches_old():
    # 전부 빠지면 예전 f-string 처럼 USER 가 먼저 걸린다.
    with pytest.raises(KeyError) as e:
        TimescaleSettings.from_env({})
    assert e.value.args == ("TIMESCALE_USER",)


def test_secrets_not_in_repr():
    s = TimescaleSettings.from_env(_TS_ENV)
    assert "pw" not in repr(s).replace("kr_quant", "")
    assert "sekret" not in repr(KiwoomSettings.from_env({"KIWOOM_APP_KEY": "sekret", "KIWOOM_APP_SECRET": "sekret"}))
    assert "sekret" not in repr(AnthropicSettings.from_env({"ANTHROPIC_API_KEY": "sekret"}))
    assert "sekret" not in repr(DartSettings.from_env({"DART_API_KEY": "sekret"}))


# ── Kiwoom / DART / Anthropic ───────────────────────────────────────────────


def test_kiwoom_defaults_empty():
    s = KiwoomSettings.from_env({})
    assert (s.app_key, s.app_secret) == ("", "")


def test_kiwoom_reads_names():
    s = KiwoomSettings.from_env({"KIWOOM_APP_KEY": "k", "KIWOOM_APP_SECRET": "s"})
    assert (s.app_key, s.app_secret) == ("k", "s")


def test_dart_key_names_unchanged():
    assert DART_KEY_ENV_VARS == ("DART_API_KEY", "DART_API_KEY_2", "DART_API_KEY_3", "DART_API_KEY_4")
    # config 의 이름은 같은 객체의 재수출이다 — dags/_common 이 그쪽에서 import 한다.
    assert config.DART_KEY_ENV_VARS is DART_KEY_ENV_VARS


@pytest.mark.parametrize("env, expected", [
    ({}, ()),
    ({"DART_API_KEY": "k1"}, ("k1",)),
    ({"DART_API_KEY": "k1", "DART_API_KEY_2": "", "DART_API_KEY_3": "k3"}, ("k1", "k3")),
    ({"DART_API_KEY_4": "k4", "DART_API_KEY_2": "k2"}, ("k2", "k4")),
    ({"DART_API_KEY_5": "k5"}, ()),
])
def test_dart_keys_priority_and_skip_empty(env, expected):
    old = [v for v in (env.get(n) for n in DART_KEY_ENV_VARS) if v]
    assert DartSettings.from_env(env).api_keys == expected == tuple(old)


def test_anthropic_default_empty():
    assert AnthropicSettings.from_env({}).api_key == ""
    assert AnthropicSettings.from_env({"ANTHROPIC_API_KEY": "x"}).api_key == "x"


# ── Alert / DB / Sharadar ───────────────────────────────────────────────────


def test_alert_defaults_and_strip():
    assert AlertSettings.from_env({}) == AlertSettings(host="", log="", webhook_url="")
    s = AlertSettings.from_env({"ALERT_HOST": "simnode", "ALERT_LOG": "/x/a.log",
                                "ALERT_WEBHOOK_URL": "  https://d.test/h  "})
    assert (s.host, s.log, s.webhook_url) == ("simnode", "/x/a.log", "https://d.test/h")
    assert AlertSettings.from_env({"ALERT_WEBHOOK_URL": "   "}).webhook_url == ""


def test_db_defaults_none():
    assert DbSettings.from_env({}) == DbSettings(kr_quant_db=None, sqlite_path=None)


def test_sharadar_defaults_match_argparse_defaults():
    s = SharadarPaths.from_env({})
    assert s.raw_dir == "/opt/us-data/sharadar/raw"
    assert s.store == "/opt/us-data/us_micro.duckdb"
    assert SharadarPaths.from_env({"US_RAW_DIR": "/r", "US_DATA_STORE": "/s"}) == SharadarPaths("/r", "/s")


def test_settings_are_frozen():
    s = AnthropicSettings.from_env({})
    with pytest.raises(dataclasses.FrozenInstanceError):
        s.api_key = "x"  # type: ignore[misc]
    with pytest.raises(dataclasses.FrozenInstanceError):
        LIMITS.sweep.max_fail_ratio = 0.5  # type: ignore[misc]


# ── LIMITS: 값과 별칭 ───────────────────────────────────────────────────────


def test_limit_values_unchanged():
    assert LIMITS == Limits()
    assert LIMITS.sweep.max_fail_ratio == 0.2
    assert (LIMITS.kiwoom.rate_per_sec, LIMITS.kiwoom.max_retries) == (0.9, 5)
    assert LIMITS.storage.upsert_page_size == 1000
    a = LIMITS.alert
    assert (a.body_limit, a.title_limit, a.exc_limit, a.discord_limit, a.timeout_sec) == (1800, 200, 300, 2000, 10)
    n = LIMITS.news_judge
    assert (n.max_tokens, n.poll_timeout_s, n.poll_interval_s,
            n.stale_lookback_days, n.pending_lookback_days) == (512, 3600, 30, 7, 3)


def test_module_aliases_equal_fields():
    assert kiwoom_cli.MAX_FAIL_RATIO == LIMITS.sweep.max_fail_ratio
    assert storage._UPSERT_PAGE_SIZE == LIMITS.storage.upsert_page_size
    assert alert.BODY_LIMIT == LIMITS.alert.body_limit
    assert alert.TITLE_LIMIT == LIMITS.alert.title_limit
    assert alert.EXC_LIMIT == LIMITS.alert.exc_limit
    assert alert._DISCORD_LIMIT == LIMITS.alert.discord_limit
    assert alert._TIMEOUT_SEC == LIMITS.alert.timeout_sec
    assert news_judge.MAX_TOKENS == LIMITS.news_judge.max_tokens
    assert news_judge.POLL_TIMEOUT_S == LIMITS.news_judge.poll_timeout_s
    assert news_judge.POLL_INTERVAL_S == LIMITS.news_judge.poll_interval_s
    assert news_judge.STALE_LOOKBACK_DAYS == LIMITS.news_judge.stale_lookback_days
    assert news_judge.PENDING_LOOKBACK_DAYS == LIMITS.news_judge.pending_lookback_days


def test_kiwoom_rate_flag_default():
    import argparse

    args = kiwoom_cli.add_common_args(argparse.ArgumentParser()).parse_args([])
    assert args.rate == LIMITS.kiwoom.rate_per_sec == 0.9


# ── 호출 시점 읽기(monkeypatch.setenv 가 계속 먹는다) ──────────────────────


def test_alert_reads_env_at_call_time(monkeypatch):
    monkeypatch.setenv("ALERT_HOST", "first")
    assert alert._host() == "first"
    monkeypatch.setenv("ALERT_HOST", "second")
    assert alert._host() == "second"


def test_load_keys_reads_env_at_call_time(monkeypatch, tmp_path):
    monkeypatch.setenv("KIWOOM_APP_KEY", "a")
    monkeypatch.setenv("KIWOOM_APP_SECRET", "b")
    assert config.load_keys(tmp_path / "none.env") == ("a", "b")
    monkeypatch.setenv("KIWOOM_APP_KEY", "c")
    assert config.load_keys(tmp_path / "none.env") == ("c", "b")
