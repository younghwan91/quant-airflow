"""환경변수 설정과 운영 상수를 한곳에 모은 타입 있는 설정.

두 부분이다.

1. **환경변수 묶음** — ``TimescaleSettings``·``KiwoomSettings``·``DartSettings``·
   ``AnthropicSettings``·``AlertSettings``·``DbSettings``·``SharadarPaths``. 각자
   ``from_env(environ)`` 로 만든다. 읽는 **이름과 기본값은 예전 호출 지점과 글자 그대로
   같다** — 다른 레포 크론이 ``.env`` 키를 이름으로 읽으므로 이름은 바꾸지 않는다(CLAUDE.md §7).
   ``from_env`` 는 부를 때마다 환경을 새로 읽는다. 모듈 전역 싱글턴을 두지 않는 이유는
   예전 코드가 env 를 **호출 시점**에 읽었고 테스트가 ``monkeypatch.setenv`` 로 그 시점에
   값을 바꾸기 때문이다 — import 때 얼려 두면 그 동작이 바뀐다.
2. **상수(``LIMITS``)** — 실패율 문턱·키움 요청 속도·재시도·페이지 크기·알림 길이·LLM
   배치 대기 같은 숫자. 예전 모듈 전역 이름(``MAX_FAIL_RATIO`` 등)은 이 값의 별칭으로
   남아 있다 — 테스트와 다른 모듈이 그 이름을 import 한다.

**stdlib 만 쓴다.** ``collectors/alert.py`` 가 호스트 python3(크론)에서도 이 파일을
import 하고, 새 의존성은 이미지 재빌드(§1 승인)가 필요하다. ``collectors`` 의 다른 모듈도
import 하지 않는다 — ``config``·``storage`` 가 이 모듈을 import 하므로 순환을 막으려고
여기가 잎(leaf)이다.

비밀값 필드는 ``repr=False`` — 설정 객체를 실수로 찍어도 로그에 키·비밀번호가 남지 않는다.
설계와 옛 위치 → 새 필드 표는 ``docs/design/typed-config.md``.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import quote

#: DART API 키를 담는 환경변수 이름들 — **우선순위 순서**다.
#: 키마다 하루 20,000콜 한도가 따로 붙으므로, 앞 키가 020(한도)을 맞으면 다음
#: 키로 넘어간다. ``collectors.dart_earnings.collect_keys`` 가 subprocess 안에서
#: 이 이름들을 읽고, ``dags/_common.dart_env`` 가 Airflow Variables 에서 꺼내
#: 같은 이름으로 주입한다 — **두 쪽이 한 쌍이라 목록이 갈라지면 조용히 도달하지
#: 않는다.** 실제로 그런 상태였다: 주입 쪽이 _2 까지만 알아서 3번 키가 콜렉터에
#: 영원히 닿지 않았고, 한도가 60,000/일이 아니라 40,000/일이었다. 그래서 목록은
#: 여기 하나뿐이다(``collectors.config.DART_KEY_ENV_VARS`` 는 이 값의 재수출).
DART_KEY_ENV_VARS: tuple[str, ...] = (
    "DART_API_KEY", "DART_API_KEY_2", "DART_API_KEY_3", "DART_API_KEY_4",
)

#: 운영 DSN 을 자식 프로세스에 넘기는 환경변수 — 다른 레포 크론도 같은 이름을 읽는다.
DB_DSN_ENV = "KR_QUANT_DB"

#: ``--db`` 값 자리에 DSN 대신 남기는 "환경변수 참조" 머리. ``env:KR_QUANT_DB`` 는
#: "DSN 은 환경변수 KR_QUANT_DB 에 있다" 는 뜻이다 — DSN 을 argv 에 실으면 ``ps``·
#: ``/proc/<pid>/cmdline`` 에 비밀번호가 보인다(AUDIT M-03). ``dags/_common.run_collector``
#: 가 바꿔 넣고(``collectors.proc.hide_db_dsn``) ``collectors.storage.connect`` 가 푼다.
DB_ENV_REF_PREFIX = "env:"

#: ``run_collector`` 가 argv 에 남기는 센티널 값.
DB_ENV_REF = DB_ENV_REF_PREFIX + DB_DSN_ENV


# ───────────────────────────────────────────────────────────── 환경변수 묶음


@dataclass(frozen=True)
class TimescaleSettings:
    """운영 TimescaleDB 접속값(``TIMESCALE_*``) — ``dags/_common.timescale_dsn`` 이 쓴다.

    Attributes:
        user: ``TIMESCALE_USER``(필수).
        password: ``TIMESCALE_PASSWORD``(필수).
        host: ``TIMESCALE_HOST``(필수).
        port: ``TIMESCALE_PORT``, 없으면 ``"5432"``.
        db: ``TIMESCALE_DB``(필수).
    """

    user: str
    password: str = field(repr=False)
    host: str
    port: str
    db: str

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> TimescaleSettings:
        """환경에서 읽는다. 필수 키가 없으면 ``KeyError`` — 예전 ``os.environ[...]`` 과 같다.

        읽는 순서(USER→PASSWORD→HOST→PORT→DB)도 예전 f-string 평가 순서와 같아서, 여러 개가
        빠졌을 때 ``KeyError`` 가 가리키는 이름까지 같다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정.

        Raises:
            KeyError: 필수 ``TIMESCALE_*`` 가 없을 때.
        """
        user = environ["TIMESCALE_USER"]
        password = environ["TIMESCALE_PASSWORD"]
        host = environ["TIMESCALE_HOST"]
        port = environ.get("TIMESCALE_PORT", "5432")
        db = environ["TIMESCALE_DB"]
        return cls(user=user, password=password, host=host, port=port, db=db)

    @property
    def dsn(self) -> str:
        """Postgres 접속 문자열(user·password·host·port·db) — 비밀번호가 들어 있다, 찍지 않는다.

        CI 시크릿 스캐너의 DSN 패턴은 줄 단위라, 예전 ``timescale_dsn`` 처럼 두 줄로 나눠 조립한다.

        사용자·비밀번호는 퍼센트 인코딩한다(AUDIT L-02) — ``@``·``/``·``:``·``%`` 가 든
        비밀번호면 URI 가 깨지고 ``config.mask_dsn`` 정규식도 못 가린다. libpq 는 URI 의
        userinfo 를 퍼센트 디코딩하므로 접속값은 같다. 영숫자·``-._~`` 만 쓴 값은 글자 그대로다.
        """
        user = quote(self.user, safe="")
        password = quote(self.password, safe="")
        return (
            f"postgresql://{user}:{password}"
            f"@{self.host}:{self.port}/{self.db}"
        )


@dataclass(frozen=True)
class KiwoomSettings:
    """키움 앱키·시크릿 환경변수. 없으면 빈 문자열(``.env`` 대체 읽기는 ``config.load_keys``).

    Attributes:
        app_key: ``KIWOOM_APP_KEY``, 없으면 ``""``.
        app_secret: ``KIWOOM_APP_SECRET``, 없으면 ``""``.
    """

    app_key: str = field(repr=False)
    app_secret: str = field(repr=False)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> KiwoomSettings:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정(빠진 값은 ``""``).
        """
        return cls(
            app_key=environ.get("KIWOOM_APP_KEY", ""),
            app_secret=environ.get("KIWOOM_APP_SECRET", ""),
        )


@dataclass(frozen=True)
class DartSettings:
    """DART API 키 풀 — :data:`DART_KEY_ENV_VARS` 순서로 값이 있는 것만.

    Attributes:
        api_keys: 우선순위 순 키 값들(빈 값·없는 키는 뺀다).
    """

    api_keys: tuple[str, ...] = field(repr=False)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> DartSettings:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정(키가 하나도 없으면 빈 튜플).
        """
        return cls(api_keys=tuple(v for v in (environ.get(n) for n in DART_KEY_ENV_VARS) if v))


@dataclass(frozen=True)
class AnthropicSettings:
    """기사 LLM 판정(``collectors.news_judge``)의 API 키.

    Attributes:
        api_key: ``ANTHROPIC_API_KEY``, 없으면 ``""``.
    """

    api_key: str = field(repr=False)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> AnthropicSettings:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정.
        """
        return cls(api_key=environ.get("ANTHROPIC_API_KEY", ""))


@dataclass(frozen=True)
class AlertSettings:
    """알림 전송기(``collectors.alert``) 환경변수 — **원문 문자열 그대로** 담는다.

    기본값 계산(``socket.gethostname()``·``Path.home()``)은 여기서 하지 않고 ``alert.py`` 가
    예전 그 자리에서 한다. ``Path.home()`` 은 HOME 이 없으면 던질 수 있는데, 그걸 여기로
    끌어오면 예외가 나는 지점이 ``alert`` 의 try 바깥으로 옮겨진다.

    Attributes:
        host: ``ALERT_HOST``, 없으면 ``""``.
        log: ``ALERT_LOG``, 없으면 ``""``.
        webhook_url: ``ALERT_WEBHOOK_URL`` 의 양끝 공백을 뗀 값, 없으면 ``""``.
    """

    host: str
    log: str
    webhook_url: str = field(repr=False)

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> AlertSettings:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정.
        """
        return cls(
            host=environ.get("ALERT_HOST") or "",
            log=environ.get("ALERT_LOG") or "",
            webhook_url=environ.get("ALERT_WEBHOOK_URL", "").strip(),
        )


@dataclass(frozen=True)
class DbSettings:
    """DSN 한 줄(``KR_QUANT_DB``)과 sqlite 기본 경로(``KR_QUANT_SQLITE_PATH``).

    아직 호출 지점을 옮기지 않았다(``docs/design/typed-config.md`` "남긴 것") — 이름과
    기본값의 정본 기록용이다.

    Attributes:
        kr_quant_db: ``KR_QUANT_DB``, 없으면 ``None``.
        sqlite_path: ``KR_QUANT_SQLITE_PATH``, 없으면 ``None``.
    """

    kr_quant_db: str | None = field(repr=False)
    sqlite_path: str | None

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> DbSettings:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정.
        """
        return cls(
            kr_quant_db=environ.get("KR_QUANT_DB"),
            sqlite_path=environ.get("KR_QUANT_SQLITE_PATH"),
        )


@dataclass(frozen=True)
class SharadarPaths:
    """미국 Sharadar 경로(구독 해지로 중단) — ``sharadar_bulk``·``sharadar_build`` 의 argparse 기본값.

    아직 호출 지점을 옮기지 않았다(중단된 경로라 건드릴 이득이 없다).

    Attributes:
        raw_dir: ``US_RAW_DIR``, 없으면 ``/opt/us-data/sharadar/raw``.
        store: ``US_DATA_STORE``, 없으면 ``/opt/us-data/us_micro.duckdb``.
    """

    raw_dir: str
    store: str

    @classmethod
    def from_env(cls, environ: Mapping[str, str] = os.environ) -> SharadarPaths:
        """환경에서 읽는다.

        Args:
            environ: 읽을 환경. 기본은 ``os.environ``.

        Returns:
            채운 설정.
        """
        return cls(
            raw_dir=environ.get("US_RAW_DIR", "/opt/us-data/sharadar/raw"),
            store=environ.get("US_DATA_STORE", "/opt/us-data/us_micro.duckdb"),
        )


# ───────────────────────────────────────────────────────────── 상수


@dataclass(frozen=True)
class SweepLimits:
    """전종목 스윕 판정.

    Attributes:
        max_fail_ratio: 스윕을 실패로 보는 종목 실패율 문턱(초과면 exit 1). 근거 실측은
            ``collectors/kiwoom_cli.py`` 의 ``MAX_FAIL_RATIO`` 주석.
    """

    max_fail_ratio: float = 0.2


@dataclass(frozen=True)
class KiwoomLimits:
    """키움 REST 요청 정책(``kiwoom_cli``·``sector_index``).

    Attributes:
        rate_per_sec: ``--rate`` 기본값 — TR당 req/s. 긴 전수 수집의 429 방지.
        max_retries: ``make_api(max_retries=...)`` — 장시간 단일-TR 반복이라 넉넉히.
    """

    rate_per_sec: float = 0.9
    max_retries: int = 5


@dataclass(frozen=True)
class StorageLimits:
    """적재 계층.

    Attributes:
        upsert_page_size: 한 INSERT 문에 담을 최대 행 수(``storage._UPSERT_PAGE_SIZE``).
    """

    upsert_page_size: int = 1000


@dataclass(frozen=True)
class AlertLimits:
    """Discord 알림 길이·전송 시간 상한(``collectors.alert``).

    Attributes:
        body_limit: 본문 상한(자).
        title_limit: 제목 상한(자).
        exc_limit: Airflow 예외 문자열 상한(자).
        discord_limit: Discord ``content`` 상한(자).
        timeout_sec: 웹훅 POST 타임아웃(초).
    """

    body_limit: int = 1800
    title_limit: int = 200
    exc_limit: int = 300
    discord_limit: int = 2000
    timeout_sec: int = 10


@dataclass(frozen=True)
class NewsJudgeLimits:
    """기사 LLM 판정(``collectors.news_judge``) 배치·창 상수.

    Attributes:
        max_tokens: 요청 한 건의 ``max_tokens``.
        poll_timeout_s: 배치 하나를 기다리는 최대 초(``--poll-timeout`` 기본값).
        poll_interval_s: 배치 폴링 간격(초).
        stale_lookback_days: 재탕 판별용 이전 판단을 보는 일수.
        pending_lookback_days: 아직 판단 안 한 항목을 줍는 ``published_at`` 하한 일수.
    """

    max_tokens: int = 512
    poll_timeout_s: int = 60 * 60
    poll_interval_s: int = 30
    stale_lookback_days: int = 7
    pending_lookback_days: int = 3


@dataclass(frozen=True)
class Limits:
    """운영 상수 묶음. 값을 바꾸는 건 동작 변경이다 — 근거 실측을 먼저 본다(CLAUDE.md §0).

    Attributes:
        sweep: 스윕 판정.
        kiwoom: 키움 요청 정책.
        storage: 적재 계층.
        alert: 알림 길이·타임아웃.
        news_judge: LLM 판정 배치·창.
    """

    sweep: SweepLimits = field(default_factory=SweepLimits)
    kiwoom: KiwoomLimits = field(default_factory=KiwoomLimits)
    storage: StorageLimits = field(default_factory=StorageLimits)
    alert: AlertLimits = field(default_factory=AlertLimits)
    news_judge: NewsJudgeLimits = field(default_factory=NewsJudgeLimits)


#: 운영 상수의 유일한 인스턴스. 예전 모듈 전역 이름들은 이 필드의 별칭이다.
LIMITS = Limits()
