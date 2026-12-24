#!/usr/bin/env bash
# 국내(kr-quant DB)·미국(Sharadar) 시세 데이터를 구글 드라이브에 백업한다.
#
# ticks_full 은 minute_bars/quotes/ticks 를 포함해 34GB 남짓이라 매일 올리면
# 낭비다. 그 셋을 뺀 core 만 매일 올리고, 무거운 통짜는 일요일 한 번만.
# 둘 다 날짜별 파일 이름으로 올리고, prune_old 가 최신 하나만 남긴다(2026-12-11 부터, 아래 보존 참고).
#
# Sharadar 는 성격이 둘로 나뉜다: us.duckdb/us_micro.duckdb 는 daily_sharadar DAG 가
# 매일 통째로 재빌드하므로 그 결과물도 core 처럼 매일 날짜별로 쌓는다. 반대로
# 원본 벌크 zip(*.csv.zip, 수 GB)은 리서치가 손으로 새로 받았을 때만 바뀌므로
# 매일 다시 올릴 이유가 없다 — latest/ 하나만 두고 rclone sync 로 덮어쓴다
# (여기는 날짜별 축적이 아니라 거울 복사다. 바뀐 파일만 다시 올라간다).
#
# ⚠️ 위 Sharadar 단락은 **2026-09-22 부로 자동 경로에서 빠졌다**(아래 case 문 참고).
# 구독 해지로 재빌드가 멈춘 뒤에도 백업만 계속 돌아 같은 파일을 날짜 폴더만
# 바꿔 매일 2.3GB 씩 올리고 있었다. 설명 자체는 구독을 다시 틀 때를 위해 남겨둔다.
#
# 보존: 2026-10-08 부터 prune_old 가 오래된 사본을 지운다(사용자: "똑같은 데이터인데 매일
# 똑같이 올라가는 것들 정리해"). 덤프는 전부 누적 스냅샷이라(DB 에 보존정책이 없다 — 오래된
# 행이 지워지지 않는다) 새 덤프가 옛 덤프의 내용을 다 품는다. 그래서 오래된 날짜본은 이력이
# 아니라 사본이다. 남기는 것은 prune_old 주석 참고(2026-12-11 부터 최신 1개, 휴지통 안 거침).
#
# 이 호스트의 DB 밖 파일(각 레포 data/, ~/of80, ~/data)도 sync_host_files 가 매일 올린다
# — trader 처분(2026-10-07)으로 그것들의 두 번째 사본이 없어졌다.
set -euo pipefail

# 올린 파일을 드라이브가 계산한 md5 로 로컬 파일과 대조한다. 보존이 "최신 1개" 라(prune_old) 옛 사본을
# 지우기 전에 새 사본이 온전히 올라갔는지가 유일한 안전장치다 — 어긋나면 실패로 끝내 prune 까지 가지 않는다.
verify_upload() {  # <로컬 파일> <원격 경로>
  local want got
  want="$(md5sum "$1" | cut -d' ' -f1)"
  got="$(rclone md5sum "$2" | cut -d' ' -f1)"
  if [ -z "$got" ] || [ "$want" != "$got" ]; then
    echo "[$(date '+%F %T')] ⚠️ 업로드 검증 실패 — $2 (local $want, drive ${got:-없음})" >&2
    return 1
  fi
}

# rclone 재시도·속도. 2026-10-14·16·17 ticks-today/full 업로드가 구글 드라이브
# `403 rateLimitExceeded`(분당 쿼리 쿼터)로 죽었다 — 우리 호출량이 아니라, rclone 기본
# OAuth 클라이언트(project 202264815644)를 전 세계 rclone 사용자가 함께 쓰는 탓이다.
# 10-16 실측: 기본 `--retries 3` 이 16:43→17:12→17:40 세 번 다 403 으로 끝났다.
# 분당 쿼터는 매 분 리셋되므로 **1분 쉬고 더 많이 다시 시도**하면 지나간다. 호출 간격도
# 두 배로 늘려(pacer 100ms→200ms) 쿼터를 덜 두드린다. 플래그 대신 환경변수로 두어 아래
# 모든 rclone 호출(copyto·copy·lsf·deletefile·purge·sync)에 같이 걸린다.
# 근본 해법은 rclone 리모트에 **자체 client_id/client_secret** 을 등록하는 것
# (rclone 문서 "Making your own client_id", 브라우저 로그인이 필요해 사람이 한다).
export RCLONE_RETRIES="${RCLONE_RETRIES:-6}"
export RCLONE_RETRIES_SLEEP="${RCLONE_RETRIES_SLEEP:-60s}"
export RCLONE_LOW_LEVEL_RETRIES="${RCLONE_LOW_LEVEL_RETRIES:-20}"
export RCLONE_DRIVE_PACER_MIN_SLEEP="${RCLONE_DRIVE_PACER_MIN_SLEEP:-200ms}"

# 레포 경로는 이 스크립트 위치에서 유도한다 — 2026-09-11 레포를
# ~/Documents/git 에서 ~/git 으로 옮기면서 여기 하드코딩돼 있던 옛 경로가
# 죽었고, 그 바람에 09-12 19:00 백업이 `cd: No such file or directory` 로
# 조용히 실패했다(크론 로그에 한 줄만 남는다). 경로를 다시 옮겨도 안 깨지게.
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REMOTE="gdrive:2.4. 트레이딩/3. stocks 주식/quant-airflow-backup"

cd "$REPO"
# .env 를 통째로 export(set -a)하지 않는다 — KIWOOM_APP_KEY/DART_API_KEY 같은
# 시크릿까지 rclone·gzip·docker 같은 무관한 자식 프로세스에 넘어간다.
# docs/operations.md 는 "수집 subprocess 에만 주입" 이 원칙이다. 필요한
# TIMESCALE_* 는 스크립트 안에서 변수로만 쓴다. 비밀번호는 넘기지 않는다 — 컨테이너 안 로컬 소켓은
# pg_hba 가 `trust` 이고(2026-12-24 확인), -e PGPASSWORD=… 는 덤프 내내 `ps` 에 평문으로 보였다.
. ./.env

DBUSER="$TIMESCALE_USER"
DBNAME="$TIMESCALE_DB"

# 덤프를 뜰 컨테이너 = PRIMARY. 2026-09-13 부터 백업은 simnode 에서만 돈다
# (deploy/crontab.simnode) — 기본값은 simnode 의 PRIMARY 인
# `quant-airflow-timescaledb-replica-1`(docker-compose.replica.yml, 이름만 replica).
# 다른 호스트로 옮기면 `.env` 의 BACKUP_DB_CONTAINER 로 덮어쓴다(daily_health_check.sh
# 도 같은 키를 본다). 이 줄은 `.env` 소싱 **뒤**에 있어야 한다.
CONTAINER="${BACKUP_DB_CONTAINER:-quant-airflow-timescaledb-replica-1}"

# 덤프를 임시로 쓸 위치. **디스크여야 한다** — simnode 의 `/tmp` 는 tmpfs(RAM,
# 31GB)라 ticks_full 통짜 덤프를 거기에 쓰면 RAM 을 먹고, 같은 호스트에서 도는
# PRIMARY DB 의 페이지 캐시를 밀어낸다(전체를 램에 캐시하는 게 DB 를 이 호스트로
# 옮긴 이유였다). `.env` 의 BACKUP_STAGING_PARENT 로 디스크 경로를 준다. 없으면
# 기존대로 mktemp 기본값(/tmp)을 쓴다 — trader 처럼 /tmp 가 디스크인 호스트용.
# 부모 디렉터리는 여기서 만든다. 2026-10-24~31 에 `~/backup-staging` 이 사라져
# mktemp 가 매번 실패했고, 백업이 8일 연속 돌지 않았다(알림은 alerts.log 에만).
if [ -n "${BACKUP_STAGING_PARENT:-}" ]; then mkdir -p "$BACKUP_STAGING_PARENT"; fi
BACKUP_OK_MARKER="${BACKUP_OK_MARKER:-$HOME/logs/quant-airflow/backup_last_ok}"
TMPDIR="$(mktemp -d ${BACKUP_STAGING_PARENT:+-p "$BACKUP_STAGING_PARENT"})"
# 비정상 종료는 사람에게 간다. 2026-09-12 의 `cd: No such file` 처럼 크론 로그에
# 한 줄 남고 끝나던 실패가 이 레포 사고의 전형이었다(spec 2026-10-05). rc 를 **먼저**
# 잡는다 — rm 이 성공하면 $? 가 0 으로 덮인다. 본문은 자기 stdout 을 모을 수 없어
# (크론이 파일로 보낸다) 크론 줄이 넘겨준 BACKUP_LOG 의 꼬리를 읽는다; 없으면 제목만.
# set -e 아래라 트랩 안의 실패가 다시 트랩을 부르지 않게 전부 `|| true` 다.
on_exit() {
  local rc=$?
  rm -rf "$TMPDIR" || true
  if [ "$rc" -ne 0 ]; then
    { [ -n "${BACKUP_LOG:-}" ] && [ -r "$BACKUP_LOG" ] && tail -n 30 "$BACKUP_LOG"; } 2>/dev/null \
      | "$REPO/scripts/alert.sh" error "백업 실패 (rc=$rc, BACKUP_ONLY=${BACKUP_ONLY:-all})" || true
  elif [ "${BACKUP_ONLY:-all}" = "all" ]; then
    # 전체 경로가 끝난 시각 — daily_health_check.sh 의 report_backup_freshness 가 본다.
    date '+%F %T' > "$BACKUP_OK_MARKER" 2>/dev/null || true
  fi
}
trap on_exit EXIT

DATE="$(date +%F)"
DOW="$(date +%u)"
# quote_events — scalp-it 가 2026-09-16 부터 0D 수신 전부를 쌓는다(quotes 의 ~2.7배 행).
HEAVY_TABLES=(minute_bars quotes quote_events ticks)

# ⚠️ TimescaleDB 하이퍼테이블은 실데이터가 부모 테이블이 아니라
# _timescaledb_internal._hyper_*_chunk 에 쪼개져 들어간다. pg_dump 의
# --exclude-table=minute_bars 는 그 청크 이름까지는 안 잡아서, 이걸로만
# 걸러내면 "core" 라면서 무거운 데이터를 그대로 다 퍼오는 사고가 난다
# (실제로 한 번 그렇게 34GB 다 긁을 뻔했다) — 청크 이름을 직접 조회해서 뺀다.
#
# ⚠️⚠️ 그런데 **압축된 청크는 그 목록에 안 나온다.** 압축을 켜면 실데이터가
# _hyper_*_chunk 에서 빠져나와 별도 관계 compress_hyper_*_chunk 로 옮겨가고,
# timescaledb_information.chunks 의 chunk_name 은 여전히 빈 _hyper_*_chunk 만
# 가리킨다. 그래서 위 조회만 쓰면 압축 데이터가 "core" 에 그대로 실린다 —
# 2026-09-13 실측: core 덤프 비압축 9.6GB 중 8.4GB(87%)가 quotes(4.10GB) ·
# ticks(2.28GB) · minute_bars(2.0GB) 의 압축 청크였다. 압축 이전인 09-10 은
# 420MB 였고 09-11 부터 1.84GB 로 뛴 게 이것이다. 에러는 안 난다 — 파일이
# 커질 뿐이라 아무도 안 본다. 압축 청크는 카탈로그를 조인해서 같이 뺀다.
heavy_chunk_excludes() {
  local in_list
  in_list="$(printf "'%s'," "${HEAVY_TABLES[@]}")"
  in_list="${in_list%,}"
  docker exec "$CONTAINER" \
    psql -U "$DBUSER" -d "$DBNAME" -t -A -c "
      SELECT format('%I.%I', chunk_schema, chunk_name)
      FROM timescaledb_information.chunks
      WHERE hypertable_name IN ($in_list)
      UNION ALL
      SELECT format('%I.%I', cc.schema_name, cc.table_name)
      FROM _timescaledb_catalog.chunk c
      JOIN _timescaledb_catalog.hypertable h ON h.id = c.hypertable_id
      JOIN _timescaledb_catalog.chunk cc ON cc.id = c.compressed_chunk_id
      WHERE h.table_name IN ($in_list)"
}

dump_core() {
  local out="$TMPDIR/core-$DATE.sql.gz"
  local excludes=()
  for t in "${HEAVY_TABLES[@]}"; do excludes+=(--exclude-table="$t"); done
  # process substitution(< <(...))의 실패는 set -e 로 안 잡힌다 — 여기서 chunk
  # 조회가 죽으면 while 루프는 그냥 빈 스트림을 본 것처럼 넘어가고, core 덤프가
  # 위 3개 정적 이름만으로 진행돼 실제 청크(_hyper_*_chunk)를 하나도 못 뺀다.
  # 명령 치환으로 바꿔 실패를 여기서 끊는다.
  local chunks
  chunks="$(heavy_chunk_excludes)" || {
    echo "[$(date '+%F %T')] ⚠️ heavy chunk 조회 실패 — core 백업 중단 (안전을 위해)" >&2
    return 1
  }
  while IFS= read -r chunk; do
    [ -n "$chunk" ] && excludes+=(--exclude-table="$chunk")
  done <<< "$chunks"
  docker exec "$CONTAINER" \
    pg_dump -U "$DBUSER" -d "$DBNAME" "${excludes[@]}" | gzip > "$out"

  # **뜬 것을 그 자리에서 검증한다 — 올리기 전에.** 위 제외 목록이 조용히 비거나
  # (조회는 성공했는데 0행) 카탈로그 모양이 바뀌어도 pg_dump 는 성공으로 끝나고
  # 파일만 커진다. 그게 09-11~09-13 에 실제로 일어난 일이고, 3일간 아무 신호도
  # 없었다. 무거운 청크로 들어가는 COPY 가 한 줄이라도 있으면 올리지 않는다.
  # 제외 목록은 `스키마.관계` 로 오고, 덤프의 COPY 대상도 같은 모양이다. 둘 다
  # 스키마를 떼고 관계명만으로 교집합을 본다. `^COPY` 로 못박는 게 중요하다 —
  # 청크 이름은 _timescaledb_catalog.chunk 의 **데이터 행**으로도 덤프에 등장하며
  # 그건 정상이다(카탈로그는 core 에 있어야 한다). 데이터가 실렸는지만 본다.
  local excluded_names copied leaked
  excluded_names="$(printf '%s\n' "$chunks" | sed 's/^[^.]*\.//' | LC_ALL=C sort -u)"
  copied="$(zcat "$out" | awk '/^COPY /{sub(/^[^.]*\./,"",$2); print $2}' | LC_ALL=C sort -u)"
  leaked="$(printf '%s\n' "$copied" | grep -Fxf <(printf '%s\n' "$excluded_names") - || true)"
  if [ -n "$leaked" ]; then
    echo "[$(date '+%F %T')] ⚠️ core 덤프에 제외 대상 청크 데이터가 들어갔다 — 업로드 중단." >&2
    echo "$leaked" | head -5 >&2
    echo "    (압축 청크는 timescaledb_information.chunks 에 안 나온다 — heavy_chunk_excludes 확인)" >&2
    return 1
  fi

  rclone copyto "$out" "$REMOTE/core/core-$DATE.sql.gz"
  verify_upload "$out" "$REMOTE/core/core-$DATE.sql.gz"
  echo "[$(date '+%F %T')] core 백업 완료 — $REMOTE/core/core-$DATE.sql.gz ($(du -h "$out" | cut -f1))"
}

# 그날 틱·호가만 장 마감 뒤에 올린다(평일 16:15 크론, `BACKUP_ONLY=ticks-today`).
# core 는 무거운 4테이블을 빼고 통짜는 일요일에만 뜨므로, 그 사이 DB 디스크가 죽으면
# 최대 6일치 틱·호가가 사라진다 — 키움에서 소급 수집이 안 되는 유일한 데이터다.
# 2026-10-07 trader 처분으로 리플리카(두 번째 사본)가 없어지면서 넣었다. 분봉은 키움에서
# 다시 받을 수 있어 뺀다. 행이 0 이면(휴장일) 올리지 않는다.
#
# ⚠️ ts 는 KST 벽시계를 담은 `timestamp`(시간대 없음)다 — 경계에 `+09`·timestamptz 를 쓰지 않는다. 세션이 UTC 라
# 상한이 그날 15:00 으로 읽혀 2026-10-07~12-24 매일 15:00 이후가 빠졌다(12-24 틱 2,154,686행 중 2,049,517행만 백업).
dump_ticks_today() {
  local t out n total=0
  for t in ticks quotes quote_events; do
    out="$TMPDIR/$t-$DATE.csv.gz"
    docker exec "$CONTAINER" \
      psql -U "$DBUSER" -d "$DBNAME" -v ON_ERROR_STOP=1 -Atc \
      "COPY (SELECT * FROM $t WHERE ts >= '$DATE'::date AND ts < '$DATE'::date + 1) TO STDOUT WITH CSV HEADER" \
      | gzip > "$out"
    n=$(( $(zcat "$out" | wc -l) - 1 ))
    [ "$n" -lt 0 ] && n=0
    total=$(( total + n ))
    if [ "$n" -gt 0 ]; then
      rclone copyto "$out" "$REMOTE/ticks_daily/$DATE/$t.csv.gz"
      verify_upload "$out" "$REMOTE/ticks_daily/$DATE/$t.csv.gz"
      echo "[$(date '+%F %T')] $t $DATE ${n}행 백업 — $REMOTE/ticks_daily/$DATE/$t.csv.gz ($(du -h "$out" | cut -f1))"
    else
      echo "[$(date '+%F %T')] $t $DATE 0행 — 업로드 생략"
    fi
  done
  # 평일인데 틱이 0행이면 수집이 죽은 날이다 — 백업 문제가 아니지만 여기서도 알린다.
  if [ "$total" -eq 0 ] && [ "$DOW" -le 5 ]; then
    echo "[$(date '+%F %T')] ⚠️ 평일인데 오늘 틱·호가가 0행 (휴장일이 아니면 수집 확인)" >&2
  fi
}

dump_full() {
  local out="$TMPDIR/full-$DATE.sql.gz"
  docker exec "$CONTAINER" \
    pg_dump -U "$DBUSER" -d "$DBNAME" | gzip > "$out"
  rclone copyto "$out" "$REMOTE/ticks_full/full-$DATE.sql.gz"
  verify_upload "$out" "$REMOTE/ticks_full/full-$DATE.sql.gz"
  echo "[$(date '+%F %T')] 전체(ticks 포함) 백업 완료 — $REMOTE/ticks_full/full-$DATE.sql.gz ($(du -h "$out" | cut -f1))"
}

SHARADAR_DIR="/home/young/data"

dump_sharadar_duckdb() {
  local dest="$REMOTE/sharadar/duckdb/$DATE"
  local copied=0
  for f in us.duckdb us_micro.duckdb us_micro.duckdb.manifest.json; do
    local src="$SHARADAR_DIR/$f"
    if [ -f "$src" ]; then
      rclone copyto "$src" "$dest/$f"
      copied=$((copied + 1))
    fi
  done
  # 파일이 하나도 없는데 "완료" 를 찍으면 daily_sharadar 재빌드 실패를 백업
  # 성공으로 위장하는 꼴이다("초록불 = 성공 아니다", CLAUDE.md §5).
  if [ "$copied" -eq 0 ]; then
    echo "[$(date '+%F %T')] ⚠️ sharadar duckdb 파일 없음 — daily_sharadar 결과물 확인 필요 (백업 스킵)" >&2
    return 1
  fi
  echo "[$(date '+%F %T')] sharadar duckdb 백업 완료 (${copied}개 파일) — $dest"
}

# 같은 PRIMARY 클러스터의 두 번째 DB — daytrade-it 뉴스 신호(trading_signals)가 쌓인다.
# 2026-10-07 까지는 trader 의 물리 리플리카가 클러스터 통째로(이 DB 포함) 두 번째 사본이
# 었는데, trader 처분으로 그게 없어지자 이 DB 는 사본이 0 이 됐다(위 덤프들은 $DBNAME 만
# 뜬다). 10MB 남짓이라 매일 통째로 뜬다. 하이퍼테이블이 없어 제외 목록·검증이 필요 없다.
GPTQ_DBNAME="${BACKUP_GPTQ_DB:-gptquant}"
dump_gptquant() {
  local out="$TMPDIR/gptquant-$DATE.sql.gz"
  docker exec "$CONTAINER" \
    pg_dump -U "$DBUSER" -d "$GPTQ_DBNAME" | gzip > "$out"
  rclone copyto "$out" "$REMOTE/gptquant/gptquant-$DATE.sql.gz"
  verify_upload "$out" "$REMOTE/gptquant/gptquant-$DATE.sql.gz"
  echo "[$(date '+%F %T')] gptquant 백업 완료 — $REMOTE/gptquant/gptquant-$DATE.sql.gz ($(du -h "$out" | cut -f1))"
}

# DB 밖에 있는 이 호스트의 파일 — 각 레포 data/(daytrade-it 종이매매 장부·판정 기록,
# scalp-it dart.db·매매일지·감지기 로그)와 ~/of80(83~96번 연구의 피처 캐시·학습 모델).
# git 에 없고(gitignore) 2026-10-07 trader 처분 뒤로 이 디스크가 유일한 사본이었다.
#
# `rclone copy` 다(sync 가 아니다): 바뀐 파일만 덮어쓰고 여기서 지운 파일은 드라이브에
# 그대로 둔다 — 실수로 지운 게 다음 날 드라이브에서도 사라지면 백업이 아니다. 날짜 폴더를
# 만들지 않으므로 매일 같은 사본이 쌓이지도 않는다(첫 회 이후는 증분이다).
# 가상환경(~/of80/.rlvenv)은 빼고 대신 pip freeze 를 올린다 — 파일 2만 5천 개를 매일 훑을
# 이유가 없고, 같은 버전으로 다시 만드는 데는 목록이면 된다.
# spec 의 세 번째 칸(선택)은 그 소스에만 붙는 제외 패턴(공백 구분, 소스 루트 기준)이다.
FILES_REMOTE="${BACKUP_FILES_REMOTE:-gdrive:2.4. 트레이딩/3. stocks 주식/simnode-files}"
sync_host_files() {
  local name src rest p
  local -a specs=(
    # dart_snapshots/ 는 리플레이가 scalp-it dart.db(scalp-it-data 로 백업됨)에서 날짜별로 다시 뜨는 캐시다
    # (daytrade-it day_replay.dart_snapshot). 작업 폴더마다 같은 날짜 사본이 생겨 드라이브에 38벌까지
    # 같은 파일이 쌓였다(2026-12-11 md5 대조, 약 0.9GB) — 올리지 않는다.
    "daytrade-it-data|$REPO/../daytrade-it/data|/eval/**/dart_snapshots/**"
    "scalp-it-data|$REPO/../scalp-it/data"
    # swing-it: Opus 정답 라벨(labelset)·프롬프트·판정 작업 파일. 판정 자체는 DB(article_judgments)에도
    # 있다. 쌍 파일(eval/persistence_swing/pairs, 1.1GB)은 DB 에서 다시 만든다 — 바이트 동일 실측(2026-10-08).
    "swing-it-data|$REPO/../swing-it/data"
    "of80|$HOME/of80"
    # portfolio-research 의 실험 좌표·산출물(results·configs·logs·analysis·universe_*.txt). 대부분은 그
    # 레포(공개)에도 있지만 configs 7개·logs·analysis·bin 은 이 디스크에만 있다(2026-10-24 대조) — 그
    # 레포 scripts/backup_essentials.sh 는 외장 디스크용 수동 스크립트라 돈 적이 없다.
    # 스토어(*.duckdb — sharadar/duckdb 판본)·벌크(sharadar/ — sharadar/bulk)는 이미
    # 드라이브에 있고, dartdoc_cache(이 레포 dart_doc_run 의 DART 원문 7.6GB)는 다시 받을 수 있어 뺀다.
    "portfolio-research-data|$HOME/data|/sharadar/** /dartdoc_cache/** /*.duckdb /*.duckdb.* /*.duckdb.tmp/**"
  )
  for spec in "${specs[@]}"; do
    name="${spec%%|*}"; rest="${spec#*|}"; src="${rest%%|*}"
    local -a extra=() pats=()
    # read -a 는 /*.duckdb 같은 패턴을 파일 이름으로 펼치지 않는다(for p in $x 는 펼친다).
    [ "$rest" != "$src" ] && read -ra pats <<< "${rest#*|}"
    for p in "${pats[@]}"; do extra+=(--exclude "$p"); done
    if [ ! -d "$src" ]; then
      echo "[$(date '+%F %T')] ⚠️ $src 없음 — $name 건너뜀" >&2
      continue
    fi
    rclone copy "$src" "$FILES_REMOTE/$name" \
      --exclude ".rlvenv/**" --exclude "__pycache__/**" --exclude "*.pyc" \
      --exclude "eval/persistence_swing/pairs/**" "${extra[@]}" \
      --transfers 8 --checkers 16 --fast-list
    echo "[$(date '+%F %T')] $name 동기화 완료 — $FILES_REMOTE/$name"
  done
  # 그 venv 는 uv 로 만들어 pip 가 없다 — `python -m pip freeze` 가 실패해 이 함수가 rc=1 을 돌려줬고
  # 백업 전체가 실패로 끝났다(2026-10-08 첫 실행). uv 로 뜨고, 목록은 부가물이라 실패해도 백업을 죽이지 않는다.
  if [ -x "$HOME/of80/.rlvenv/bin/python" ]; then
    if "$HOME/.local/bin/uv" pip freeze --python "$HOME/of80/.rlvenv/bin/python" > "$TMPDIR/rlvenv-requirements.txt" 2>/dev/null \
        && [ -s "$TMPDIR/rlvenv-requirements.txt" ]; then
      rclone copyto "$TMPDIR/rlvenv-requirements.txt" "$FILES_REMOTE/of80/.rlvenv-requirements.txt"
    else
      echo "[$(date '+%F %T')] ⚠️ ~/of80/.rlvenv 패키지 목록을 못 떴다 — 파일 업로드는 끝났다" >&2
    fi
  fi
}

# 오래된 사본 정리 — 모든 덤프가 누적 스냅샷이라 새 것이 옛 것을 품는다(헤더 참고).
#   core/         최신 1개
#   ticks_full/   최신 1개
#   ticks_daily/  최신 통짜 날짜 이전 날짜 폴더 전부 (그 통짜가 그날 틱을 이미 품는다)
#   gptquant/     최신 1개
# 2026-12-11 사용자 결정: 되돌리기용 날짜별 사본을 두지 않고 최신만 남긴다(core 7·통짜 2·gptquant 30
# 개가 휴지통까지 합쳐 드라이브 약 150GB 를 같은 내용으로 채웠다). 그 대신 새 사본은 verify_upload 의
# md5 대조를 통과해야 하고, **오늘 업로드가 성공한 뒤에만** 여기 온다(set -e). 남길 개수보다 적게
# 있으면 아무것도 안 지운다(목록 조회가 비면 다 지우는 사고 방지). 옛 사본은 휴지통을 거치지 않고
# 바로 지운다 — 휴지통행이면 30일 동안 같은 덤프 30벌이 용량을 그대로 차지한다.
keep_newest() {  # <원격 폴더> <남길 개수> — 이름순(=날짜순) 오래된 파일부터 지운다
  local dir="$1" keep="$2" files n
  files="$(rclone lsf --files-only "$dir" | LC_ALL=C sort)" || return 1
  n=$(printf '%s\n' "$files" | grep -c . || true)
  [ "$n" -le "$keep" ] && return 0
  printf '%s\n' "$files" | head -n $(( n - keep )) | while IFS= read -r f; do
    rclone deletefile --drive-use-trash=false "$dir/$f"
    echo "[$(date '+%F %T')] 정리: $dir/$f"
  done
}
prune_old() {
  keep_newest "$REMOTE/core" 1
  keep_newest "$REMOTE/ticks_full" 1
  keep_newest "$REMOTE/gptquant" 1
  local latest_full d
  latest_full="$(rclone lsf --files-only "$REMOTE/ticks_full" | LC_ALL=C sort | tail -1 \
    | sed -nE 's/^full-([0-9]{4}-[0-9]{2}-[0-9]{2})\.sql\.gz$/\1/p')"
  [ -n "$latest_full" ] || return 0
  rclone lsf --dirs-only "$REMOTE/ticks_daily" | tr -d / | while IFS= read -r d; do
    if [[ "$d" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] && [[ "$d" < "$latest_full" ]]; then
      rclone purge "$REMOTE/ticks_daily/$d"
      echo "[$(date '+%F %T')] 정리: ticks_daily/$d (full-$latest_full 이 품는다)"
    fi
  done
}

dump_sharadar_bulk() {
  # raw/ 는 sharadar_bulk.py 가 받는 중인 .part 임시본이 섞여 있어 뺀다.
  rclone sync "$SHARADAR_DIR/sharadar" "$REMOTE/sharadar/bulk/latest" \
    --exclude "raw/**" --exclude "README.md"
  echo "[$(date '+%F %T')] sharadar 벌크(latest) 동기화 완료 — $REMOTE/sharadar/bulk/latest"
}

# 한 단계만 다시 돌릴 수 있게 한다(`BACKUP_ONLY=core ./scripts/backup_to_gdrive.sh`).
# 한 단계가 틀려서 다시 올려야 할 때 4.5GB 통짜 덤프까지 같이 다시 뜨면 한 시간이
# 날아간다 — 2026-09-13 에 압축청크 제외 픽스를 core 에만 반영해야 해서 실제로
# 필요했다. 기본값 all 은 크론이 쓰는 기존 동작 그대로다.
case "${BACKUP_ONLY:-all}" in
  core)          dump_core ;;
  gptquant)      dump_gptquant ;;
  files)         sync_host_files ;;
  prune)         prune_old ;;
  sharadar)      dump_sharadar_duckdb ;;
  full)          dump_full ;;
  ticks-today)   dump_ticks_today ;;
  sharadar-bulk) dump_sharadar_bulk ;;
  all)
    dump_core
    dump_gptquant
    # ⚠️ sharadar 두 단계(duckdb·bulk)는 2026-09-22 부터 자동 경로에서 뺐다.
    # 구독 해지(2026-09-14, `daily_sharadar` 가 schedule=None)로 us.duckdb ·
    # us_micro.duckdb 가 더는 재빌드되지 않는데 백업만 매일 돌아, **같은 파일을
    # 날짜 폴더만 바꿔 하루 2.3GB 씩 올리고 있었다.** 09-22 실측(md5):
    #   - us_micro.duckdb: 09-13~09-21 9개 폴더가 전부 4856ecc… 동일(원본 mtime 09-11 17:44)
    #   - us.duckdb:       15개 폴더 전부 8d28be… 동일(원본 mtime 2026-08-12)
    #   - bulk/latest:     14개 파일이 bulk/data_2026_08_11 과 md5 전부 일치
    # 중복 약 29GB 를 09-22 에 지웠다(백업 총량 64GB → 35.7GB). 남긴 것은 고유
    # 판본뿐이다 — duckdb/{2026-09-06,08,09,10,13} · bulk/data_2026_08_11.
    # 날짜 폴더는 **그 판본이 처음 나타난 날**만 남겼다. 그래야 "D 시점 상태" 를
    # 찾을 때 D 이하 최신 폴더를 고르는 방식이 여전히 맞는 판본을 준다.
    #
    # 함수는 지우지 않는다 — 구독을 다시 트면 `BACKUP_ONLY=sharadar` ·
    # `BACKUP_ONLY=sharadar-bulk` 로 손으로 돌릴 수 있고, 아래 두 줄의 주석만
    # 풀면 자동 경로로 돌아온다.
    #   dump_sharadar_duckdb
    #
    # 일요일(요일번호 7)에만 무거운 전체 덤프. $DOW 는 스크립트
    # 시작 시점에 $DATE 와 함께 고정해뒀다 — 여기서 다시 date +%u 를 부르면 앞의
    # 두 덤프가 자정을 넘겨 걸릴 때 $DATE(전날)와 요일 판정(다음날 기준)이 어긋나
    # 주간 전체 덤프가 조용히 스킵되거나 날짜가 안 맞는 파일명으로 올라갈 수 있다.
    if [ "$DOW" = "7" ]; then
      dump_full
      #   dump_sharadar_bulk
    fi
    sync_host_files
    prune_old
    ;;
  *)
    echo "BACKUP_ONLY 값이 이상하다: ${BACKUP_ONLY} (core|gptquant|files|prune|sharadar|full|sharadar-bulk|ticks-today|all)" >&2
    exit 2 ;;
esac
