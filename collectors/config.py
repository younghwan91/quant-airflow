"""Credential loading and authenticated client construction.

Keys are read from the environment first, then from a ``.env`` file at the
repo root (never committed). Nothing here hardcodes secrets.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .settings import DART_KEY_ENV_VARS as DART_KEY_ENV_VARS  # 재수출 — dags/_common·테스트가 여기서 import
from .settings import KiwoomSettings

if TYPE_CHECKING:  # 런타임 import 는 make_api 안에서 — 아래 주석 참고.
    from kiwoom_client import KiwoomAPI


# DART API 키 환경변수 이름 목록(DART_KEY_ENV_VARS)의 정본과 그 이유(갈라졌던 사고)는
# collectors/settings.py 로 옮겼다. 위 import 는 같은 튜플 객체를 다시 내보낸다.


def repo_root() -> Path:
    """레포 루트 경로를 돌려준다.

    이 파일은 ``<repo>/collectors/config.py`` 이므로 ``parents[1]`` 이 레포 루트다
    (예전 ``parents[2]`` 는 레포 바깥을 가리켜 ``.env`` 를 못 찾았다).

    Returns:
        레포 루트의 절대 경로.
    """
    return Path(__file__).resolve().parents[1]


def load_keys(env_path: str | Path | None = None) -> tuple[str, str]:
    """Return (app_key, app_secret) from env vars or ``.env``.

    Args:
        env_path: 읽을 ``.env`` 경로. 비우면 ``repo_root() / ".env"``.
            환경변수에 두 값이 모두 있으면 파일은 읽지 않는다.

    Returns:
        ``(app_key, app_secret)`` 튜플.

    Raises:
        RuntimeError: if either credential is missing.
    """
    env = KiwoomSettings.from_env(os.environ)
    app_key = env.app_key
    app_secret = env.app_secret

    path = Path(env_path) if env_path else (repo_root() / ".env")
    if (not app_key or not app_secret) and path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            value = value.strip().strip('"').strip("'")
            if key.strip() == "KIWOOM_APP_KEY" and not app_key:
                app_key = value
            elif key.strip() == "KIWOOM_APP_SECRET" and not app_secret:
                app_secret = value

    if not app_key or not app_secret:
        raise RuntimeError(
            "KIWOOM_APP_KEY / KIWOOM_APP_SECRET 가 환경변수나 .env 에 없습니다. "
            ".env.example 를 참고해 .env 를 채우세요."
        )
    return app_key, app_secret


def make_api(is_mock: bool = True, *, login: bool = True, **kwargs: Any) -> "KiwoomAPI":
    """Build a KiwoomAPI client (per-TR rate limiting on by default) and log in.

    Args:
        is_mock: Use the mock server (True) or production (False).
        login: Issue an access token immediately.
        **kwargs: Forwarded to ``KiwoomAPI`` (e.g. rate_limit, max_retries).

    Returns:
        생성된(``login=True`` 면 로그인까지 마친) ``KiwoomAPI`` 클라이언트.

    Raises:
        RuntimeError: 자격증명이 없을 때(:func:`load_keys`).
    """
    # 지연 import: 이 모듈에는 mask_dsn/load_keys 처럼 키움과 무관한 헬퍼도 있는데,
    # 최상단에서 클라이언트를 끌어오면 네이버·DART 전용 수집기와 그 테스트까지
    # kiwoom_client 설치를 요구하게 된다.
    from kiwoom_client import KiwoomAPI

    app_key, app_secret = load_keys()
    api = KiwoomAPI(app_key=app_key, app_secret=app_secret, is_mock=is_mock, **kwargs)
    if login:
        api.login()
    return api


_DSN_RE = re.compile(r"(?P<head>[a-zA-Z][a-zA-Z0-9+.-]*://[^:/@\s]+:)(?P<pw>[^@/\s]+)(?P<tail>@)")


def mask_dsn(dsn: str | None) -> str:
    """DSN의 비밀번호를 가린 표시용 문자열.

    콜렉터들이 시작 시 접속 대상을 `💾 {args.db}`로 찍는데, 그대로 두면
    비밀번호가 stdout에 남는다 — Airflow 태스크 로그로 흘러들어가고(2026-07-17
    실측), 터미널 스크롤백/CI 로그에도 남는다.

    Args:
        dsn: 가릴 DSN. ``None`` 이면 빈 문자열로 본다.

    Returns:
        ``scheme://user:***@host...`` 꼴로 비밀번호만 가린 문자열.
    """
    return _DSN_RE.sub(lambda m: f"{m['head']}***{m['tail']}", str(dsn or ""))


#: 값이 비밀인 파라미터·필드 이름. DART 는 ``crtfc_key``, 키움은 ``appkey``·``secretkey``·``token``, Sharadar 는 ``api_key``.
_SECRET_NAMES = r"(?:crtfc_?key|(?:api|app|auth|secret|service)[_-]?key|app_?secret|(?:access_?)?token)"
# HTTP 오류·재시도 경고는 요청 URL 을 통째로 담는다 — 4xx/5xx 한 번이면 쿼리의 키가 평문으로 남는다. DART 의 ``crtfc_key`` 가
# 여기 없어서 옛 krx-fundamentals-client(핀 0f2a1ad)의 재시도 경고가 키를 태스크 로그에 찍을 수 있었다(2026-12-24, 유출 0건).
_SECRET_RES = (
    re.compile(rf"(?i)(\b\w*{_SECRET_NAMES}=)[^&\s\"']+"),                       # ?crtfc_key=…
    re.compile(rf"(?i)([\"']\w*{_SECRET_NAMES}[\"']\s*:\s*[\"'])[^\"']+"),       # {'crtfc_key': '…'} · JSON 본문
    re.compile(r"(?i)(\bbearer\s+)[a-z0-9._~+/=-]{8,}"),                       # Authorization 헤더
    re.compile(r"(?i)(discord(?:app)?\.com/api/webhooks/\d+/)[^\s\"']+"),     # 웹훅 URL 은 경로가 비밀이다
)


def mask_secrets(text: str | None) -> str:
    """로그·알림으로 내보내기 전 DSN 비밀번호, API 키·토큰, 웹훅 URL 을 가린다.

    Args:
        text: 가릴 문자열. ``None`` 이면 빈 문자열로 본다.

    Returns:
        비밀 값만 ``***`` 로 바꾼 문자열(이름은 남긴다).
    """
    masked = mask_dsn(text)
    for pattern in _SECRET_RES:
        masked = pattern.sub(r"\1***", masked)
    return masked
