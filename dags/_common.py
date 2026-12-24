"""Shared helpers for DAG subprocess invocation — DSN/credential injection.

Not a DAG itself (no ``@dag``-decorated function), so Airflow's DagFileProcessor
parses it and finds zero DAGs — harmless, same as any other non-DAG .py file
in the dags folder. Importable as a plain top-level module (``from _common
import ...``) because Airflow adds each dag file's own directory (here,
``dags/``) to ``sys.path`` before exec'ing it.

Previously each DAG file duplicated ``_timescale_dsn()``/``_kiwoom_env()``/
``_dart_env()``/``_run()`` verbatim — a DSN format change meant editing 10
files. Centralized here instead.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Mapping
from datetime import timedelta
from typing import Any, NamedTuple

from airflow.models import Variable

# collectors/는 /opt/airflow 밑에 있지만, Airflow는 DAG 파싱 시 각 dag 파일
# 자신의 디렉터리(dags/)만 sys.path에 넣는다 — /opt/airflow 자체는 자동으로
# 안 잡힌다. 그래서 task 본문에서는 다들 sys.path.insert(0, "/opt/airflow")를
# 직접 해왔다. 여기서는 모듈 로드 시점(=DAG 파싱
# 시점)에 필요하므로 import 전에 미리 넣는다.
sys.path.insert(0, "/opt/airflow")

from collectors.config import DART_KEY_ENV_VARS  # noqa: E402
from collectors.proc import hide_db_dsn, stream_subprocess  # noqa: E402
from collectors.alert import format_task_failure, notify  # noqa: E402
from collectors.settings import TimescaleSettings  # noqa: E402


def alert_task_failure(context: Mapping[str, Any]) -> None:
    """``on_failure_callback`` — 재시도를 다 쓴 **최종 실패**에만 알린다.

    Airflow 는 이 콜백을 태스크가 failed 로 확정될 때만 부른다(재시도 시엔
    ``on_retry_callback``). 그래서 이것 하나로 "재시도로 안 낫는 실패만 사람에게"가
    된다 — 2026-09-29 16:05 공시 수집(CardinalityViolation)은 attempt 2 가 죽은 10:15 에
    한 번 왔을 것이고, 그 실패는 닷새 뒤에야 로그에서 발견됐다. ``upstream_failed`` 는
    실행된 적이 없어 콜백이 안 불린다 — 상류가 이미 알렸으니 맞다.

    메시지 조립은 ``collectors.alert.format_task_failure`` (순수 함수, Airflow 없이
    테스트)에 두고 여기서는 context 에서 값만 꺼낸다. 콜백이 던지면 Airflow 는 로그에
    남기고 넘어가지만 깔끔하게 삼킨다 — 알림이 태스크 상태를 건드리면 안 된다.

    Args:
        context: Airflow 가 넘기는 태스크 실행 컨텍스트(``task_instance``·``run_id``·
            ``exception`` 키를 읽는다).
    """
    try:
        ti = context["task_instance"]
        title, body = format_task_failure(
            dag_id=ti.dag_id,
            task_id=ti.task_id,
            run_id=str(context.get("run_id") or ""),
            try_number=ti.try_number,
            # run_collector 의 CalledProcessError 는 이미 _masked(cmd) 지만, alert.py 가
            # 한 번 더 mask_secrets 를 거친다.
            exc_text=str(context.get("exception") or ""),
            log_url=str(getattr(ti, "log_url", "") or ""),
        )
        notify("error", title, body)
    except Exception as e:  # noqa: BLE001 — 알림 실패는 태스크 실패를 덮어쓰지 않는다
        print(f"[alert_task_failure] 알림 실패를 삼킨다: {type(e).__name__}: {e}", flush=True)


#: 모든 @dag 가 ``default_args=DAG_DEFAULT_ARGS`` 로 받는 값. Airflow 는 default_args
#: 를 그 DAG 의 **모든 오퍼레이터**에 키 단위로 합친다 — 바로 적은 @task(retries=2)
#: 도, @task 가 아닌 ExternalTaskSensor(daily_price_adjust·weekly_price_adjust)도
#: 콜백을 받고, 자기 retries 는 그대로 쓴다. 처음엔 DEFAULT_TASK_KW 에 콜백을
#: 넣었는데(2026-10-05 리뷰) 그러면 센서 둘이 빠지고, 다음에 누가 @task(retries=3)
#: 이라고만 적어도 그 태스크의 최종 실패가 조용히 알림에서 빠진다 — 이 변경이
#: 막으려는 바로 그 종류의 구멍이다. DAG 단위 default_args 는 그 둘을 다 막는다.
DAG_DEFAULT_ARGS = {"on_failure_callback": alert_task_failure}

#: 콜렉터 태스크의 기본 재시도 정책. 12개 DAG 의 @task 18개 중 11개가 이 값을
#: 글자 그대로 반복하고 있었다 — 공통값을 여기 두면 나머지 7개(sharadar 의
#: retries=2, earnings_backfill 의 30분, 폐지 백필의 20분)가 "일부러 다른 값"
#: 으로 눈에 띈다. 반복된 리터럴 사이에서는 그 의도가 안 보인다.
class TaskPolicy(NamedTuple):
    """콜렉터 @task 의 재시도 정책(DAG 쪽 상수). 값은 아래 ``TASK_POLICY`` 하나뿐이다.

    Attributes:
        retries: 재시도 횟수.
        retry_delay: 재시도 간격.
    """

    retries: int = 1
    retry_delay: timedelta = timedelta(minutes=10)


TASK_POLICY = TaskPolicy()

#: ``@task(**DEFAULT_TASK_KW)`` 로 펼쳐 쓰는 dict — :data:`TASK_POLICY` 와 같은 값이다.
DEFAULT_TASK_KW = {"retries": TASK_POLICY.retries, "retry_delay": TASK_POLICY.retry_delay}


def timescale_dsn() -> str:
    """컨테이너 환경변수(``TIMESCALE_*``)로 kr_quant DSN 을 조립한다.

    Returns:
        비밀번호가 포함된 ``postgresql://`` DSN. 로그에 찍을 땐 ``_masked`` 를 거친다.

    Raises:
        KeyError: 필수 ``TIMESCALE_*`` 환경변수가 없을 때.
    """
    # 읽는 이름·기본 포트·KeyError 순서는 예전 f-string 과 같다(collectors/settings.py).
    return TimescaleSettings.from_env(os.environ).dsn


def kiwoom_env() -> dict[str, str]:
    """키움 앱키·시크릿을 넣은 콜렉터 subprocess 용 환경.

    Returns:
        현재 환경 사본에 ``KIWOOM_APP_KEY``·``KIWOOM_APP_SECRET`` 를 더한 dict.
    """
    # Credentials live only in Airflow's Fernet-encrypted Variables store,
    # not in container env — injected here for the collector subprocess only.
    env = os.environ.copy()
    env["KIWOOM_APP_KEY"] = Variable.get("KIWOOM_APP_KEY")
    env["KIWOOM_APP_SECRET"] = Variable.get("KIWOOM_APP_SECRET")
    return env


#: 보조 키 이름들 — 정본은 ``collectors.config.DART_KEY_ENV_VARS`` 하나다.
#: 여기에 목록을 따로 적어두면 collect_keys 쪽과 갈라지고, 갈라지면 키가 조용히
#: 도달하지 않는다(그 사고 기록은 정본 쪽 주석에 있다). 첫 항목은 아래에서
#: 필수 키로 따로 꺼내므로 뺀다.
_DART_KEY_VARS = DART_KEY_ENV_VARS[1:]


def dart_env() -> dict[str, str]:
    """DART 필수 키와 (있으면) 보조 키들을 넣은 콜렉터 subprocess 용 환경.

    Returns:
        현재 환경 사본에 ``DART_KEY_ENV_VARS`` 중 값이 있는 키를 더한 dict.
    """
    # DART 키는 Fernet 암호화 Variables에만 있음 — 수집 subprocess에만 주입.
    # 보조키가 있으면 함께 주입 → collector가 일한도(020) 시 다음 키로 로테이션.
    env = os.environ.copy()
    env[DART_KEY_ENV_VARS[0]] = Variable.get(DART_KEY_ENV_VARS[0])
    for name in _DART_KEY_VARS:
        value = Variable.get(name, default_var=None)
        if value:
            env[name] = value
    return env


def claude_env() -> dict[str, str]:
    """Anthropic API 키를 넣은 콜렉터 subprocess 용 환경.

    Returns:
        현재 환경 사본에 ``ANTHROPIC_API_KEY`` 를 더한 dict.
    """
    # Claude 키도 다른 자격증명과 같이 Fernet Variables에만 둔다.
    # news_judge.py가 Gemini에서 전환(2026-09-06) — 근거는 collectors/news_judge.py
    # 의 _claude_generate() docstring.
    env = os.environ.copy()
    env["ANTHROPIC_API_KEY"] = Variable.get("ANTHROPIC_API_KEY")
    return env


def sharadar_env() -> dict[str, str]:
    """Sharadar 직판 API 키 + opt_portfolio 를 import 할 PYTHONPATH.

    키는 다른 자격증명과 같이 Fernet Variables 에만 둔다. PYTHONPATH 는
    :func:`run_price_adjust` 가 swing-it 에 쓰는 것과 같은 수법이다 — opt_portfolio
    도 ro 마운트만 하고 pip install 하지 않으므로 src 레이아웃을 직접 가리킨다.
    ``/opt/airflow`` 를 함께 넣는 건 자식이 ``collectors.sharadar_bulk``·
    ``collectors.sharadar_build`` 를 ``python -m`` 으로 찾아야 하기 때문이다.

    Returns:
        현재 환경 사본에 ``SHARADAR_API_KEY``·``PYTHONPATH`` 를 더한 dict.
    """
    env = os.environ.copy()
    env["SHARADAR_API_KEY"] = Variable.get("SHARADAR_API_KEY")
    env["PYTHONPATH"] = "/opt/airflow:/opt/opt-portfolio/src"
    return env


_SECRET_OPTS = ("--db", "--dsn")


def _masked(cmd: list[str]) -> str:
    """``--db <DSN>``처럼 비밀값을 받는 옵션의 값을 가린 커맨드 문자열.

    ``timescale_dsn()``은 비밀번호를 포함하므로 그대로 찍으면 태스크 로그에
    평문으로 남는다(실측). Fernet Variables로 자격증명을 감춰둔 의미가 없어짐.

    Args:
        cmd: 실행할 커맨드 인자 목록.

    Returns:
        ``_SECRET_OPTS`` 바로 뒤 값을 ``***`` 로 바꿔 공백으로 이은 문자열.
    """
    out: list[str] = []
    mask_next = False
    for arg in cmd:
        out.append("***" if mask_next else arg)
        mask_next = arg in _SECRET_OPTS
    return " ".join(out)


def run_collector(
    cmd: list[str],
    *,
    env: dict[str, str] | None = None,
    cwd: str = "/opt/airflow",
) -> None:
    """콜렉터를 실행하고 그 출력을 태스크 로그로 스트리밍한다.

    ``cwd``는 swing-it 쪽 스크립트를 돌리는 :func:`run_price_adjust` 가
    ``/opt/swing-it``를 쓰므로 인자로 받는다.

    ``subprocess.run(cmd)``처럼 stdout을 넘겨주지 않으면 자식은 OS 레벨 fd 1에
    직접 쓰는데, Airflow의 캡처(``logging_mixin``)는 파이썬 레벨 ``sys.stdout``만
    가로채므로 콜렉터 출력이 통째로 유실된다 — ``earnings_backfill``이 3.5시간
    돌고도 로그를 19줄만 남기던 실측 원인. 콜렉터가 심어둔 진행 로그
    (``[2016Q1] 누적 rows=...`` 등)가 하나도 안 보여 장애 진단이 불가능했다.
    PIPE로 받아 ``print``로 되찍어야 로그에 들어간다.

    ``check=True``와 동일하게 실패 시 ``CalledProcessError``를 던진다.

    Args:
        cmd: 실행할 커맨드 인자 목록.
        env: 자식 프로세스 환경. ``None`` 이면 현재 환경을 물려받는다.
        cwd: 자식 프로세스의 작업 디렉터리.

    Raises:
        subprocess.CalledProcessError: 종료 코드가 0 이 아닐 때(cmd 는 마스킹됨).
    """
    print(f"$ {_masked(cmd)}", flush=True)
    # DSN 은 argv 가 아니라 자식 환경변수로 — argv 는 ps·/proc/<pid>/cmdline 에 보인다(AUDIT M-03).
    # 로그 줄(위)과 실패 메시지(아래)는 원래 cmd 를 _masked 로 찍는다 — 형식이 예전과 같다.
    child_cmd, child_env = hide_db_dsn(cmd, env)
    # 스트리밍·버퍼링·줄 단위 마스킹은 collectors.proc 이 담당한다 — 콜렉터 쪽에서도
    # 같은 보장이 필요해서(sharadar_build 가 opt-factor 를 띄운다) 그 레이어로 내렸다.
    rc = stream_subprocess(child_cmd, env=child_env, cwd=cwd)
    if rc != 0:
        # 마스킹된 cmd로 던진다 — CalledProcessError.__str__가 cmd를 그대로 찍어
        # 원본을 넘기면 실패할 때마다 트레이스백에 DSN 비밀번호가 남는다(실측).
        raise subprocess.CalledProcessError(rc, _masked(cmd))


def run_news_dart() -> None:
    """DART 공시 수집(``collectors.news_dart``, :func:`dart_env` 키 풀) — ``daily_news``·``premarket_news_judgment`` 공용."""
    run_collector([sys.executable, "-m", "collectors.news_dart", "--db", timescale_dsn()], env=dart_env())


def run_news_judge() -> None:
    """기사·공시 LLM 판정(``collectors.news_judge``, :func:`claude_env`) — 트리거 규칙은 각 DAG 에 둔다.

    태스크 재시도(``DEFAULT_TASK_KW`` 의 1회)는 일부러 남긴다. CLAUDE.md §3 의 "create 재시도 금지"는 SDK 가 같은
    요청을 바로 다시 보내는 것(``max_retries``)이다. 제출 응답만 유실된 배치는 원장에 없어서 10분 뒤 재시도든
    다음 정기 런이든 똑같이 한 번 더 낸다 — ``retries=0`` 은 이중 과금을 못 막고 08:45 장전 판정의 복구만 잃는다.
    """
    run_collector([sys.executable, "-m", "collectors.news_judge", "--db", timescale_dsn()], env=claude_env())


def run_price_adjust() -> None:
    """swing-it ``price_adjust`` 로 ``daily_bars_adjusted`` 를 전량 다시 만든다.

    ``daily_price_adjust``·``weekly_price_adjust``·``daily_finalize`` 의 ``rebuild_adjusted`` 태스크가
    이 명령을 한 벌씩 들고 있었다 — swing-it 의 모듈 경로나 마운트 위치가 바뀌면 세 파일을 고쳐야 했다.
    언제 도는지(무엇을 기다리는지)는 각 DAG 가 정하고, 무엇을 띄우는지만 여기 둔다.

    Raises:
        subprocess.CalledProcessError: ``price_adjust`` 가 0 이 아닌 코드로 끝났을 때(:func:`run_collector`).
    """
    run_collector(
        [sys.executable, "-m", "swing_it.price_adjust", "--rebuild-db"],
        # editable install 없이 swing_it 패키지를 찾도록 PYTHONPATH 주입 (src/ 레이아웃).
        # DSN 은 환경변수로만 — argv 에 두면 재계산 6분 내내 ps 에 비밀번호가 보인다(AUDIT M-03). swing_it 의
        # ``--db`` 기본값(``storage.db_default``)이 KR_QUANT_DB 를 읽는다. hide_db_dsn 은 collectors.* 만 바꾼다.
        env={**os.environ, "PYTHONPATH": "/opt/swing-it/src", "KR_QUANT_DB": timescale_dsn()},
        cwd="/opt/swing-it",
    )
