# `collectors/dart_doc.py` — 코드 리뷰·데이터 흐름 명세

기준 커밋 `18285dc`. 정적 리뷰다(실행하지 않았다). 줄 번호 대신 심볼로 가리킨다.

## 1. 개요

DART 정기보고서 **원문**(`document.xml` zip 안의 dsd XML)에서 분기 순이익(연결 지배지분·연결 합계·별도)과 발행주식총수를 뽑는
**순수 파서**다. 네트워크·DB 를 쓰지 않는다. `fnlttMultiAcnt` 가 2015 사업연도부터만 답해서 2007~2015 를 메우려고 만들었다
(2006~2016 이력 확장, 사용자 승인 2026-10-12, 완료 조건 C — 2016 겹침 97.9%).

| 호출자 | 쓰는 것 |
|---|---|
| `collectors/dart_doc_run.py` | `select_filings`, `parse_report`, `doc_files`, `build_records`, `periodic_years`, `corp_name_index`, `name_candidates`, `resolve_delisted`, `_confirms`, `parent_common_code`, `agrees` |
| `collectors/dart_shares.py` `fetch_originals` | `doc_files`, `parse_blocks`, `report_body_start`, `extract_shares` |
| DAG | 없음(수동 백필 전용) |

산출은 `dart_doc_run load` 를 거쳐 `earnings_dart_doc`(034, PK `(code, period, knowledge_date)`)에 들어간다. 기간·단위 의미:

| 항목 | 규약 |
|---|---|
| `period` | `YYYYQn` 달력 분기, **12월 결산사만**(`select_filings`) |
| 값 | Q1~Q3 = 3개월, Q4 = 사업연도 전체. 3개월 열이 없으면 같은 기준의 누적 차분(`derived`) |
| 단위 | 원. 표마다 단위 표기를 읽고 못 읽으면 버린다 |
| `knowledge_date` | 그 공시 접수번호 앞 8자리(`ReportResult.knowledge_date`). 정정은 정정본 접수일로 별도 레코드 |
| 기준 | `ctrl`(지배기업 소유주 귀속)·`cfs`(연결 합계, 비지배 포함)·`ofs`(별도). `netinc` = `earnings` 정의(cfs→ofs), `netinc_ctrl` = ctrl→cfs→ofs |

## 2. 인터페이스

모듈 상수·자료형과 공개 함수:

```python
@dataclass Cell(text, tag="td", colspan=1, rowspan=1, acode="")
@dataclass Table(rows: list[list[Cell]])
@dataclass Block(kind: "title"|"text"|"table", text="", table=None)
@dataclass NICandidate(fs, kind, total_3m, total_cum, ctrl_3m, ctrl_cum, unit, file, flags, total_prior, ctrl_prior, prior_note)
@dataclass NetIncome(cfs_3m, cfs_cum, ctrl_3m, ctrl_cum, ofs_3m, ofs_cum, src, flags, cfs_prior, ctrl_prior, ofs_prior, prior_note)
@dataclass Shares(common, preferred, total, asof, method, asof_inferred=False)
@dataclass ReportResult(rcept_no, year, q, ni, shares, kisu, is_correction=False, ytd_start=None)  # .knowledge_date
QUARTER_END; MAX_ABS_NI = 1e14; BASES = ("ctrl", "cfs", "ofs")

decode_document(raw) -> str                 parse_blocks(xml) -> list[Block]          grid(table) -> list[list[Cell|None]]
parse_number(text) -> float|None            unit_multiplier(text) -> int|None          date_ranges(text) -> list[(date, date)]
period_from_report_nm(nm) -> (y, q)|None    is_correction(nm) -> bool                  select_filings(items) -> {period: {...}}
period_end(y, q) -> date                    cover_period_start(blocks, pend)           cover_kisu(blocks)
norm_label(text) -> str                     is_total_ni(label) -> bool                 financial_section(blocks) -> (start, end)
extract_ni_candidates(blocks, pend, q, *, kisu, file, main) -> list[NICandidate]
choose_net_income(cands, *, q_is_cum) -> NetIncome
extract_shares(blocks, pend=None) -> Shares|None
report_body_start(blocks) -> int            doc_files(zip_bytes) -> [(name, xml)]      parse_report(files, rcept_no, y, q) -> ReportResult
basis_order(ni, *, controlling_first) -> tuple[str, ...]
assemble_quarters(reports, *, controlling_first) -> {period: (netinc, basis, flags)}
normalize_corp_name(name)  corp_name_index(rows)  name_candidates(code, names, index)  periodic_years(items, *, dec_only)
resolve_delisted(code, candidates, items_by_corp, traded_years) -> (corp|None, status)
parent_common_code(code, name) -> str|None  agrees(value, ref, tol=0.005) -> bool
build_records(code, reports: {period: [ReportResult]}) -> list[dict]
```

비공개: `_ws`, `_Parser`, `_mkdate`, `_cover_text`, `_core`, `_loss_only`, `_attribution_rows`, `_ctrl_row`, `_header_rows`, `_context_text`,
`_heading`, `_heading_text`, `_current_columns`, `_prior_columns`, `_cell_num`, `_iter_ni_tables`, `_doc_kisu`, `_reconcile_units`,
`_share_cols`, `_shares_from_voting_table`, `_basis_values`, `_confirms`. 정규식 상수 다수(§4 에서 각 함수와 함께).

## 3. 데이터 흐름 명세

```
list.json 항목들 ──select_filings──▶ {period: 원본 rcept_no, 정정 목록, original_missing}
                                        │ (dart_doc_run 이 document.xml zip 을 받는다)
zip bytes ──doc_files──▶ [(본문.xml, xml), (첨부_NNNNN.xml, xml), …]   utf-8 → 실패 시 cp949
           ──parse_report(files, rcept_no, y, q)──────────────────────────────────────────────┐
   본문: parse_blocks → report_body_start(정오표 건너뜀) → cover_kisu·cover_period_start(ytd_start)   │
         → extract_shares → extract_ni_candidates(main=True, 재무 절 안 요약표만)                    │
   첨부: 본문에 cfs·ofs 손익계산서가 다 있으면 중단, 아니면 없는 기준의 is/cf 후보만 보탬            │
   → choose_net_income(cands, q_is_cum = q∈{1,4}) → NetIncome                                    │
   → ReportResult(rcept_no, y, q, ni, shares, kisu, ytd_start)  ◀────────────────────────────────┘
{period: [원본, 정정…]} ──build_records──▶ 레코드 dict (공시 한 건 = 한 행)
```

### 3.1 표 → 후보(`extract_ni_candidates`)

1. `_doc_kisu` 로 날짜가 확인되는 표의 당기 기수를 먼저 찾는다(표지 기수 오기 대비), 없으면 표지 기수.
2. 본문이면 `financial_section`(III. 재무에 관한 사항, 표가 가장 많은 구간) 밖의 **요약표**는 버린다(최대주주 요약재무 오인 방지).
3. `_iter_ni_tables`: 총 순이익 행(`is_total_ni`, 없으면 중단사업 없는 표의 계속사업이익 행)이 있는 표마다 표 종류(`is`·`cf`·`summary`·`div`)와
   연결/별도(`fs`)를 표 앞 제목(`_heading`)·표 머리 회사 표기·귀속 행·절 제목 순으로 정한다.
4. 단위: `div` 는 행 라벨의 `(백만원)`, 그 밖은 표 머리 → 표 앞 3블록 → 표 앞 전체. 단위가 없으면 그 표를 버린다.
5. 기간: `_current_columns` 가 당기 열을 고르고 날짜·`YYYY년 M월말`·기수로 검증한다. 검증 못 한 표(`unverified_period`)는 버리고,
   손익·현금흐름 본표는 반드시 `verified*` 여야 한다.
6. 값: 부호(괄호·△·손실 라벨) × 단위. 지배지분은 같은 손익계산서의 귀속 행에서만, `ctrl + 비지배 ≈ 합계`(0.5% 또는 단위 2 이내)일 때만.
7. 손익계산서면 `_prior_columns` 로 전년 동기 비교 열(Q1~Q3 3개월, Q4 연간)도 읽는다.

### 3.2 후보 → 기준별 값(`choose_net_income`)

`_reconcile_units`(본표 단위 오기를 요약·배당표와 대조, 1e14 초과일 때만 고침) → 기준(cfs·ofs)마다 단위 충돌이면 그 기준 버림 →
1e14 초과 후보 버림 → 정렬(종류 is<cf<summary, 날짜 검증 우선, 작은 단위 우선) → 3개월은 손익계산서에서만, 누적은 첫 후보 →
지배지분은 합계를 고른 **같은 표**에서만 → 전년 동기는 3개월 값을 낸 손익계산서(Q1·Q4 는 누적 손익계산서)의 비교 열.

### 3.3 레코드(`build_records`) — 적재 단위

| 필드 | 값 |
|---|---|
| `code`·`period`·`knowledge_date`(`YYYY-MM-DD`)·`rcept_no`·`is_correction` | 공시 |
| `ytd_start` | 누적 시작일이 1월 1일이 아닐 때만(설립 첫해) |
| `{ctrl,cfs,ofs}_q`·`_ytd`·`_q_derived` | `_basis_values` — 3개월 없으면 같은 기준·같은 누적 시작일의 직전 분기 누적 차분. Q4 `_q` = 연간 − 3분기 누적 |
| `netinc`·`basis`·`derived` | `basis_order(controlling_first=False)` 첫 값 — Q4 는 `_ytd`, 그 밖은 `_q` |
| `netinc_ctrl`·`basis_ctrl`·`derived_ctrl` | `controlling_first=True` |
| `{b}_prior_q`, `netinc_prior`, `netinc_ctrl_prior`, `prior_basis_note` | 같은 표 비교 열. 그 분기 값이 차분이면 NULL, 사정은 note |
| `src`, `flags`, `shares{common, preferred, total, asof, asof_inferred, method}` | 출처·플래그·주식수 |

직전 분기 차분은 **그 공시 접수번호 이하**의 직전 분기 판 중 마지막 것(PIT). 같은 (period, knowledge_date) 는 늦은 접수번호가 이긴다.
순이익이 하나도 없는 정정본, 또는 순이익도 주식수도 없는 원본은 내지 않는다.

## 4. 함수별 상세

### 문서 → 블록
- **`Cell`·`Table`·`Block`**: 자료형. `Cell.acode` = dsd 의 `ACODE` 속성(`ISU_STK3` 등).
- **`decode_document(raw)`**: utf-8, 실패 시 `cp949(errors="replace")` — 깨진 글자는 `�` 로 남는다(라벨 매칭 실패 → 값 없음, 안전한 쪽).
- **`_ws(s)`**: NBSP → 공백, 연속 공백 하나로, strip.
- **`_Parser`**(HTMLParser): 셀 태그 `td·th·te·tu`. 중첩 표는 스택으로, 바깥 표 안의 텍스트는 셀에만 쌓는다. `TITLE` 은 표 밖에서만 블록.
  `p`·`br` 는 셀 안이면 공백, 표 밖이면 텍스트 블록 경계. `colspan`/`rowspan` 은 양의 정수만(아니면 1). `close()` 가 닫히지 않은 표를 닫는다.
  엣지: 표 안 `TITLE` 은 무시된다. 빈 행은 버린다.
- **`parse_blocks(xml)`**: `&cr;` 엔티티를 공백으로 바꾼 뒤 파싱.
- **`grid(table)`**: colspan·rowspan 을 펼친 2차원 격자. 펼친 자리는 같은 `Cell` 객체(동일성으로 "번진 칸" 을 가린다 — `_cell_num`·`extract_shares`).
  엣지: 행마다 길이가 다를 수 있다(호출부가 `c < len(g[r])` 를 본다).

### 숫자·단위·날짜
- **`parse_number(text)`**: `￦`·`=====`·`-----` 제거, 은행 양식 `"A (B)"` 는 A, `-`·빈칸 → None, `"0"` → 0.0. 음수: `(…)`·`△▲Δ∆-−–` 접두·`(-)`.
  `원`·`주` 접미 허용. 날짜·문장 → None. **소수부는 정규식 그룹 밖이라 버려진다**(§6 D-1).
- **`unit_multiplier(text)`**: `단위 : 백만원` 류 → 원=1·천원=1e3·백만원=1e6·억원=1e8·십억원=1e9. 달러·엔·위안 등은 정규식에 잡히지만
  `_UNIT_MULT` 에 없어 None(값을 버린다 — 외화 재무제표 제외).
- **`_mkdate`**: 잘못된 날짜는 None. **`date_ranges(text)`**: `YYYY.MM.DD 부터|~ … 까지` 쌍 목록.
- 정규식: `_RANGE_RE`·`_ASOF_RE`(… 현재)·`_BASEDATE_RE`(기준일 :)·`_KISU_RE`(제 N (당) 기)·`_YM_RE`(YYYY년 M월말).

### 보고서 메타
- **`period_from_report_nm(nm)`**: 앞 대괄호 접두 허용, 종류·기준월이 12월 결산 분기와 맞을 때만 (연, 분기).
- **`is_correction(nm)`**: `[` 로 시작하면 정정 — `[첨부추가]` 도 정정으로 본다(§6 D-3).
- **`select_filings(items)`**: 비12월 사업보고서가 있는 해와 그 전해는 통째로 뺀다(6월 결산사 분기보고서 오인 방지, 001080). period 마다 접수번호순,
  대괄호 없는 첫 판 = 원본(`rcept_dt` = 접수번호 앞 8자리), 없으면 첫 판 + `original_missing=True`. 나머지는 `corrections`.
- **`period_end(y, q)`**, **`_cover_text(blocks)`**(앞 12블록 글), **`cover_period_start(blocks, pend)`**(표지 `사업연도 … 부터 pend 까지` 의 시작일),
  **`cover_kisu(blocks)`**(앞 12블록의 첫 `제 N 기`).

### 순이익 표
- **`_ENUM_RE`·`norm_label(text)`**: 공백 제거, `[…]` 괄호 벗김, 번호(로마자·숫자·가나다·기호) 최대 3겹 제거.
- **`_TOTAL_NI_RE`·`_EXCLUDE`·`_core`·`is_total_ni(label)`**: 주당·포괄·계속·중단·차감전·법인세·귀속·지배·소수·누계가 들어가면 아니다.
  괄호주를 중첩까지 벗긴 뒤 `(연결)(총)(당기|당분기|…)순(이익|손실|손익)` 이면 총 순이익.
- **`_loss_only(label)`**: `손실` 만 있으면 그 행 값은 음수로 강제.
- **`_attribution_rows(labels, i_ni)`**: 총 순이익 행 뒤 45행 안에서 지배·비지배 귀속 행. `주당` 에서 멈춤, 총포괄 귀속 블록은 건너뜀,
  옛 K-GAAP `총당기순이익 → 외부주주지분 → 연결당기순이익` 은 비지배 뒤 합계 행을 지배로.
- **`_ctrl_row`**: 위 함수의 첫 값(현재 호출처 없음 — 데드코드 후보, §6 D-5).
- **`NICandidate`**: 한 표의 현재 기간 값(원).
- **`_header_rows(g)`**: 첫 열 밖에 숫자가 처음 나오는 행 앞까지가 머리.
- **`_context_text(blocks, idx, max_blocks=8)`**: 표 앞 최대 8블록 글(8행 넘는 큰 표를 만나면 멈춤), 가까운 것이 뒤.
- **`_HEADING_RE`·`_QUAL_RE`·`_PARTICLE_RE`·`_heading(context)`**: 가장 가까운 표 이름. 조사가 바로 붙은 일치(문장 속 언급)는 뺀다.
  `요약` 이 앞에 붙은 손익·현금흐름은 `summary`. `fsword`(재무제표) 는 소제목 — `연결` 이면 cfs 아니면 ofs. 수식어 없으면 `fs=None`.
- **`_heading_text(blocks)`**: 300자 넘는 문단은 앞 80·끝 160자만.
- **`_PERIODISH_RE`·`_current_columns(g, hdr, context, pend, q, kisu)`**: 값 열(주석·비고·구분·과목 열 제외) → 모든 열에 걸친 표제 줄 건너뜀 →
  `전…` 아닌 첫 묶음 = 당기(연속 구간만) → 기간 검증(날짜 범위 끝의 연·월 > `YYYY년 M월` > 기수 > `당기` 라벨; 아무것도 없으면 `…현재` 날짜·연도로
  배제만 하고 `unverified_period`) → Q1·Q4 는 묶음 그대로, Q2·Q3 는 하위 머리의 `3개월`·`누적`, 없으면 다른 머리 둘이면 (첫, 둘째),
  하나면 범위 시작 월로 3개월/누적 판정(`single_col_assumed_cum`). 날짜의 **일**은 보지 않는다(회사 오타 대비).
- **`_prior_columns(g, hdr, context, pend, q, cur_last)`**: 당기 묶음 뒤 첫 묶음을 전년 동기로 — (전년, 같은 달) 날짜 끝 + 시작일이 전년 1/1 또는 분기 첫날
  (제1기 예외), 또는 `YYYY년 M월`, 또는 기수 = 당기−1, 또는 머리가 `전…`. Q2·Q3 는 3개월 비교 열만(누적만 있으면 `prior_no_3m`).
- **`_cell_num(g, r, cols)`**: `cols` 중 첫 숫자 칸, 라벨이 colspan 으로 번진 자리는 건너뜀.
- **`_FIN_START_RE`·`_FIN_END_RE`·`financial_section(blocks)`**: §3.1-2. 못 찾으면 문서 전체.
- **`_SUBSECTION_RE`·`_SUBSIDIARY_RE`·`_COMPANY_RE`·`_CONT_NI_RE`**: 절 제목·종속회사·회사 표기·계속사업이익 라벨.
- **`_iter_ni_tables(blocks, span)`**: §3.1-3. 3행 미만 표, 머리뿐인 표, 종류 없음, 재무 절 밖 요약표는 건너뜀. `fs` 추론 우선순위는 코드 주석의 실측 사례 순.
  ofs 면 귀속 행을 지운다. 같은 문서에서 `연결 …손익계산서` 를 본 뒤의 수식어 없는 손익계산서는 별도.
- **`_doc_kisu(blocks, pend)`**: §3.1-1.
- **`extract_ni_candidates(...)`**: §3.1. `cf`·`div` 는 누적만(Q1·Q4 면 3개월 = 누적). 지배지분 플래그: `ctrl_eq_total`(비지배 없음/`-`),
  `ctrl_eq_total_nci_deducted`(옛 K-GAAP), `ctrl_missing`, `ctrl_inconsistent`.
- **`MAX_ABS_NI = 1e14`**: 2007~2015 최대의 약 3배. **`NetIncome`**: 기준별 결과.
- **`_KIND_RANK`·`_SCALES`·`_reconcile_units(cands)`**: 요약표 단일 열이 배당표 누적과 안 맞으면 버림(`summary_ambiguous_dropped`) →
  본표 누적이 요약·배당과 ±2% 안이면 통과 → 1e14 초과일 때만 10^±3·10^±6 배수로 고침(`unit_rescaled`) → 상한 안 불일치는 요약과면 `unit_conflict`
  (그 기준 버림), 배당과만이면 `div_unit_mismatch`(표시만).
- **`choose_net_income(cands, *, q_is_cum)`**: §3.2. 플래그는 `cfs_…`·`ofs_…` 접두로 합친다.

### 주식의 총수
- **`Shares`**: 보통·우선·합계·기준일·방법(`acode`|`label`|`voting`)·`asof_inferred`(기준일 못 찾음 — 분기말로 채우지 않는다).
- **`_share_cols(g, upto)`**: 머리 행에서 열 → 보통주·우선주·종류·합계.
- **`extract_shares(blocks, pend)`**: 첫 번째로 `ACODE=ISU_STK3` 행(없으면 라벨 `발행주식의총수`, `발행할`·`현재까지` 제외)이 있는 표. 같은 셀이 번진 자리는 한 번만.
  ACODE 경로는 열 이름이 없으면 첫 값 = 보통주, 그다음 = 우선주, `SUM_` = 합계. 합계가 없으면 보통+우선. 기준일은 표 앞 4블록 + 표 첫 두 행의 `…현재`·`기준일 :`.
  못 찾으면 `_shares_from_voting_table`. `pend` 는 쓰지 않고 넘기기만 한다.
- **`_shares_from_voting_table(blocks, pend)`**: `의결권 현황` 표의 `발행주식총수` 행들 — 종류(보통주·우선주·종류주식)별 첫 숫자.
  숫자가 없으면 **0** 으로 넣는다(§6 D-2). 기준일은 `…현재`·`기준일`·아무 날짜 순.

### 보고서 단위 조립
- **`ReportResult`** / **`.knowledge_date`**: 접수번호 앞 8자리 → `YYYY-MM-DD`.
- **`_ERRATA_RE`·`_COVER_RE`·`report_body_start(blocks)`**: 앞 6블록에 `정정신고` 제목이 있으면, 그 뒤 첫 `사업|반기|분기 보고서` 표지 문단부터(122690 정오표 사고). 못 찾으면 0.
- **`doc_files(zip_bytes)`**: zip 의 모든 파일을 본문(이름에 `_` 없음) 먼저, 이름순. zip 이 아니면 `BadZipFile`(호출부가 잡는다).
- **`parse_report(files, rcept_no, year, q)`**: §3 그림. `ytd_start` 는 표지에서 읽고, 없거나 연도가 다르거나 분기 첫날(제1기 아님)이면 1월 1일.
- **`basis_order(ni, *, controlling_first)`**: ctrl 우선이면 `(ctrl, cfs, ofs)`. 아니면 본표(is·cf)가 있는 기준 먼저, cfs→ofs.
- **`assemble_quarters(reports, *, controlling_first)`**: `{period: ReportResult}`(판 하나) → `(값, 기준, 플래그)`. Q1·Q4 누적(Q1 은 3개월로 폴백),
  Q2·Q3 는 3개월 → 같은 기준 차분. `build_records` 이전의 조립기 — 운영 경로(`dart_doc_run`)는 `build_records` 를 쓴다(§6 D-5).

### 폐지 종목 → 고유번호
- **`_CORP_NOISE_RE`·`normalize_corp_name(name)`**: (주)·㈜·주식회사·공백·구두점 제거, NFKC, 대문자.
- **`corp_name_index(rows)`**: 정규화 이름 → corpCode 행들.
- **`name_candidates(code, names, index)`**: 같은 이름이고 `stock_code` 가 비었거나 같은 코드인 법인만.
- **`_ANY_REPORT_RE`·`periodic_years(items, *, dec_only)`**: 정기보고서가 있는 사업연도(dec_only 면 `select_filings` 기준).
- **`_confirms(code, items, traded_years)`**: 그 법인 목록에 같은 `stock_code` 가 있거나, 거래 연도(또는 전해)의 정기보고서가 있으면 확인.
- **`resolve_delisted(...)`**: 확인 후보가 정확히 하나면 매핑(`confirmed`·`confirmed_among_n`), 둘 이상 `ambiguous`, 없으면 `unconfirmed`.
- **`_CLASS_SHARE_RE`·`parent_common_code(code, name)`**: 끝자리 0 아닌 6자리 + 이름이 `우`·`신`·`전환` 으로 끝나면 `code[:5]+"0"`.
- **`agrees(value, ref, tol)`**: 둘 다 있고 같거나 상대오차 0.5% 이내(사용자 승인 합격 정의).

### 레코드
- **`_basis_values(rr, prev, b)`**: Q1 또는 그 분기 안 설립이면 누적 = 그 분기. Q2·Q3 3개월이 있으면 그것. 아니면 같은 기준·같은 `ytd_start` 의 직전 분기 누적 차분.
- **`build_records(code, reports)`**: §3.3.

## 5. 불변식·규약

- **틀린 값보다 없는 값**: 단위 못 읽음·기간 검증 실패·지배+비지배≠합계·1e14 초과·단위 충돌은 전부 None 이나 그 기준 탈락.
- **기준을 섞지 않는다**: 차분은 같은 기준·같은 누적 시작일끼리. 지배지분은 합계와 같은 표에서만.
- **point-in-time**: `knowledge_date` = 그 공시 접수일. 차분의 직전 분기는 그 접수번호까지 알려진 판. 정정은 따로 레코드.
- **12월 결산만**: 비12월 결산사의 해(와 전해)는 제외 — `earnings` 의 회계분기 라벨 행과 같은 뜻을 만들지 않는다.
- 순수 함수 — 부작용 없음(파일·네트워크·DB 없음).

## 6. 발견 사항

AUDIT_MASTER 에 이 파일 항목은 없다.

| ID | 등급 | 심볼 | 내용 |
|---|---|---|---|
| D-1 (신규) | Low | `parse_number`·`_NUM_RE` | 소수부 `(?:\.\d+)?` 가 이름 붙은 그룹 `n` **밖**이라 버려진다: `"12.5"` → 12.0, `"0.5"` → 0.0(None 이 아니라 0 — NULL≠0 쪽 위험). 억원·십억원 단위 표나 소수 한 자리로 적은 요약표에서 최대 1단위(1억·10억 원) 절삭이 생긴다. `agrees` 0.5% 바와 견주면 소형사에서 불일치 원인이 될 수 있다. 테스트 `test_parse_number` 에 소수 사례가 없다. |
| D-2 (신규) | Low | `_shares_from_voting_table` `vals[kind] = int(num or 0)` | 종류 칸은 있는데 숫자가 없는 행이면 그 종류 주식수를 **0** 으로 넣는다 — `common=0` 이 `Shares` 로 나간다(NULL≠0). `dart_shares.original_value` 는 `≤0` 을 걸러 무해하지만 `build_records` → `earnings_dart_doc.shares_common` 에는 0 이 실릴 수 있다. 우선주가 `-` 인 행의 0 은 의미상 맞을 수 있으나 보통주 0 은 "모름" 이다. |
| D-3 (신규) | Low | `is_correction`, `select_filings` | `[첨부추가]` 접두를 정정으로 본다. `dart_filing_dates.classify`(2026-12-06)는 같은 접두를 "원본 그 자체(접수번호·접수일 동일)" 로 고쳤다 — 두 모듈의 규약이 갈린다. 영향: 원본 이름이 `[첨부추가]…` 로 바뀐 분기는 `original_missing=True`, `dart_doc_run` 이 `is_correction=True` 로 적재하고, `build_records` 는 순이익 없이 주식수만 있는 그 판을 "정정본" 으로 보고 **내지 않는다**. `knowledge_date` 자체는 원본 접수번호라 맞다. `test_select_filings_prefers_original_and_lists_corrections` 가 지금 동작을 고정한다. |
| D-4 (신규) | Info | `decode_document` | cp949 디코딩이 `errors="replace"` — 잘못 판정된 utf-8/cp949 혼합 문서는 조용히 `�` 가 된다. 라벨 매칭 실패로 값이 빠지는 쪽이라 안전하나, 산출률 하락의 원인이 로그에 안 남는다. |
| D-5 (신규) | Info | `_ctrl_row`, `assemble_quarters` | 운영 경로(`dart_doc_run`)에서 부르지 않는다(`assemble_quarters` 는 테스트만, `_ctrl_row` 는 호출처 없음). `build_records`·`_basis_values` 와 차분 규칙이 다르다(`ytd_start` 비교 없음) — 둘 중 하나만 고쳐 어긋날 위험. 지울지 판단 필요. |

## 7. 테스트 커버리지

`tests/test_dart_doc.py`(842줄)가 거의 모든 분기를 실측 사례(종목코드·연도 주석)로 고정한다:
디코딩·숫자·단위, `period_from_report_nm`·`select_filings`(비12월 제외 포함), 블록·격자, 연결/별도·지배지분 판정(요약표에서 안 빌림·합계 일치·
`-` 비지배·K-GAAP 라벨·옛 외부주주 양식), K-GAAP 전년 연결표 거부, 2칸 머리, 단위 오기 교정·충돌, 재무 절 밖 요약표 무시, `assemble_quarters`,
주식수 세 경로·기준일 없음 표시, `doc_files` 순서, `agrees`, `is_total_ni` 양·음 사례, 기수 2행 머리, 문장 속 표 이름, 정정본 별도 레코드·PIT 차분·
같은 날 두 판·빈 정정, 설립 첫해, 일 오타, 소문자 l 로마자·계속사업이익, 전년 동기(3개월·연간·누적만·결산기 변경), 폐지 매핑 함수들,
`reparse_prior_rows`(캐시만).
`tests/test_dart_shares.py` 의 `original_value` 사례가 `Shares` 를 쓴다.

빈 곳: `parse_number` 소수(D-1), `_shares_from_voting_table` 의 숫자 없는 행(D-2), `[첨부추가]` 단독 원본 분기(D-3 — 지금 테스트는 정정 취급을 단언),
`report_body_start` 가 표지를 못 찾는 경우(0 반환), `doc_files` 의 zip 아닌 입력.
