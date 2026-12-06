# scripts/hero_style.py — 코드 리뷰·데이터 흐름 명세

기준 커밋 18285dc · 정적 리뷰(실행 안 함) · 감사 ID: L-10

## 1. 개요

- 역할: README 히어로 이미지의 공통 matplotlib 스타일. light·dark 팔레트(`P`), 범주 색 순서(`SERIES`), 글꼴 등록, rcParams 적용, 두 모드로 한 번씩 그려 PNG 두 장을 저장하는 `render_both`, 그림 아래 출처 한 줄 `caption`.
- 호출: `scripts/make_hero.py` 가 `from hero_style import caption, render_both` 로 쓴다(그 스크립트가 자기 디렉터리를 `sys.path` 에 넣는다). 스케줄 없음, 운영 경로 밖.
- 상태: 살아 있다(문서 자산 도구).

## 2. 구조

| 항목 | 내용 |
|---|---|
| import 부작용 | `matplotlib.use("Agg")` — 화면 없는 환경에서 그리기. import 순서상 pyplot 전에 둔다 |
| 공개 이름 | `P`(모드별 색 dict), `SERIES`, `apply(mode)`, `render_both(draw, out_dir, name, figsize, ncols, nrows, **subplot_kw)`, `caption(fig, text, p)` |
| 내부 | `_font()` |
| 계약 | `draw(fig, ax_or_axes, p)` 콜백 — `p` 는 현재 모드 팔레트. 산출 파일 이름 `<name>-light.png`·`<name>-dark.png`. README 의 `<picture>` 삽입 형식은 모듈 docstring 에 있다 |

## 3. 데이터 흐름 명세

| 구분 | 대상 |
|---|---|
| 읽는 것 | 시스템 글꼴 파일(`/usr/share/fonts/**/NotoSansKR*`·`NotoSansCJK*`, `~/.local/share/fonts/**/NotoSansKR*`) |
| 쓰는 것 | `out_dir/<name>-{light,dark}.png`(기본 `docs/images`) |
| DB·외부 | 없음 |

## 4. 함수별 상세

### `_font()`
- 패턴별로 글꼴 파일을 찾아 `fontManager.addfont` — 실패는 삼킨다. 등록된 이름 중 Inter → IBM Plex Sans → Noto Sans KR → Noto Sans CJK KR → DejaVu Sans 순 첫 번째를 돌려준다. `apply` 가 모드마다 부르므로 두 번 훑는다(비용 작음). 글꼴이 없는 머신에서 돌리면 DejaVu 로 떨어져 한글이 두부(□)가 된다 — 지금 그림 텍스트는 영어라 영향 없다.

### `apply(mode)`
- 팔레트를 골라 rcParams(글꼴·크기·배경·축·격자·선·범례·저장 dpi 200·`bbox=tight`)를 갱신하고 팔레트를 돌려준다. 전역 rcParams 를 바꾸므로 같은 프로세스의 다른 그림에도 남는다(도구 스크립트라 무해).

### `render_both(...)`
- `out_dir` 생성 → light·dark 순으로 `apply` → `subplots` → `draw` → 저장 → 닫기. 경로 목록 반환.

### `caption(fig, text, p)`
- 그림 좌하단 밖(`y=-0.02`)에 `ink3` 색 9.5pt 한 줄. `bbox=tight` 저장이 이 바깥 글자를 포함한다.

## 5. 불변식·규약

- 모듈 docstring 의 시각 규칙(범주 색 고정 순서, 이중 y축 금지, 글자는 ink 색 등)이 이 파일의 규약이다.
- 데이터를 다루지 않는다 — §6 공개 경계와 무관.
- `matplotlib` 의존은 이 파일과 `make_hero.py` 뿐이다(L-10 — 런타임 이미지에 들어 있을 이유가 약하다).

## 6. 발견 사항

| ID | 등급 | 내용 | 근거(심볼) |
|---|---|---|---|
| L-10 | Low(인용) | `matplotlib` 이 런타임 요구사항에 있지만 쓰는 곳은 README 그림 도구뿐이다 | 모듈 import |
| 관찰 | — | 모듈 docstring 예시는 `from hero_style import render_both, P` 인데 실제 사용처는 `caption` 도 가져다 쓴다. 문서 결함은 아니다 | docstring |

결함 없음.

## 7. 테스트 커버리지

- 테스트 없음. `make_hero.py --from-csv` 연기 테스트 하나가 이 모듈 전체를 지난다(그 문서 참고).
