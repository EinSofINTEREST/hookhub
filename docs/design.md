# hookhub v1 설계

hookhub 는 변경 감지기다. GitHub 를 폴링해 변경 (코멘트 · 리뷰 · PR 상태 · CI 완료) 을 공통 이벤트로 바꾸고, 구독 (필터 + 콜백) 에 따라 전달한다. 전달 방식은 두 가지다: 서명한 웹훅 POST, 또는 로컬 CLI (`hookhub tail`) 의 stdout 한 줄. v1 의 범위는 GitHub 폴링 소스 하나, SQLite 저장, 루프백 HTTP API 를 가진 단일 상주 데몬 (Rust) 이다. 주 사용 사례는 Claude Code 세션이 PR 을 올린 뒤 CI 완료 · 리뷰 코멘트를 이벤트로 받아 깨어나는 것이다. 작성 2026-12-02.

이 문서는 hookhub 의 첫 설계 문서다. 각 절의 "검토한 대안" 에 버린 안과 그 이유를 남기고, 본문은 최종 결정만 적는다. 결정자는 끝의 "결정 요약" 표에 있다.

## 목차

- [전체 데이터 흐름](#전체-데이터-흐름)
- [1. 폴링 전략](#1-폴링-전략)
- [2. 공통 이벤트 스키마](#2-공통-이벤트-스키마)
- [3. 수신 어댑터 인터페이스](#3-수신-어댑터-인터페이스)
- [4. 커서와 재시작](#4-커서와-재시작)
- [5. 구독 모델과 등록 API](#5-구독-모델과-등록-api)
- [6. 전달 보장](#6-전달-보장)
- [7. 로컬 스트림 형태](#7-로컬-스트림-형태)
- [8. 저장 (SQLite) 스키마](#8-저장-sqlite-스키마)
- [9. 설정, 비밀, 상주](#9-설정-비밀-상주)
- [10. 크레이트 구조, 런타임, 테스트](#10-크레이트-구조-런타임-테스트)
- [v1 에서 하지 않는 것](#v1-에서-하지-않는-것)
- [문서 배치](#문서-배치)
- [구현 전에 확인할 것](#구현-전에-확인할-것)
- [결정 요약](#결정-요약)
- [추가 의존성 후보](#추가-의존성-후보)
- [구현 순서](#구현-순서)

구현은 다음 선례를 따랐다. Rust 골격 · 품질 게이트는 AgentWiki, 설정 위치 · env 우선 · 클라이언트 `token_file` · `127.0.0.1` 기본 bind 는 VirtualMem, 상태 디렉토리 (`~/.local/state/<name>`) 와 상주 데몬 + 짧은 CLI 구성은 codex-relay, 가짜 외부 서버를 axum 으로 띄우는 테스트 (`spawn_fake`) 는 AgentWiki 의 선례를 따른다.

표기: **[미확인]** = 설계가 기대는 미확인 전제. "[구현 전에 확인할 것](#구현-전에-확인할-것)" 절의 S 번호와 대응한다.

---

## 전체 데이터 흐름

```text
                 ┌──────────────── hookhub daemon (systemd user service, DB 를 여는 유일한 프로세스) ─────────────┐
 GitHub REST ◀──▶│ source::github                                                                                │
 (fine-grained   │   watched repos = config.repos ∪ repos named by subscriptions                                 │
  read-only PAT, │   repo target (adaptive 10s..120s): issues/comments?since · pulls/comments?since ·            │
  ETag/304)      │                                     pulls?sort=updated · actions/runs?created>=day            │
                 │   PR target  (adaptive 10s..120s, open PRs): pulls/{n}/reviews · commits/{head}/check-runs     │
                 │        │ Batch{events, cursors, seen}      → synthetic: pull_request.merged · checks_completed │
                 │        ▼                                                                                      │
                 │ store::commit() ── one SQLite tx: INSERT OR IGNORE events(dedup_key) + cursors + seen          │
                 │        │ Notify                                                                               │
                 │        ├──────────────────────────────┐                                                       │
                 │        ▼                              ▼                                                       │
                 │ delivery::webhook               api (axum, 127.0.0.1:8790, Bearer token)                      │
                 │  one task per webhook sub        /v1/subscriptions · /v1/events · /v1/dead-letters · /v1/status│
                 │  filter → POST (Standard         /v1/subscriptions/{name}/events?after=&wait=  (long-poll)     │
                 │  Webhooks sig) → retry → DLQ                                                                  │
                 └───────┬──────────────────────────────────────▲────────────────────────────────────────────────┘
                         │ HTTPS POST                           │ HTTP (loopback) + Authorization: Bearer
                   webhook receivers            ┌───────────────┴──────────────────────────────┐
                                                │ hookhub CLI (same binary, API client only)    │
                                                │  sub add/ls/rm · dlq · show · status · secret │
                                                │  tail NAME: long-poll → stdout line → flush   │
                                                │            → next poll after=<last seq> (ack) │
                                                └───────────────┬──────────────────────────────┘
                                                                │ stdout, 1 line = 1 event
                                                      Claude Code Monitor (≤30 min, re-arm)
```

---

## 1. 폴링 전략

### 결정
**리소스별 목록 (`since`/정렬 + ETag) + PR 단위 조회, 대상마다 적응형 주기 10초 ~ 2분.** Events API · Notifications API · GraphQL 은 쓰지 않는다.

**감시 저장소 집합** `watched = config.github.repos ∪ { 활성 구독의 resource 가 특정하는 저장소 }`
- 구독의 `resource` 가 `github/{owner}/{repo}/…` 이고 owner · repo 두 마디에 glob 문자 (`*` `?` `[`) 가 없을 때만 그 저장소를 특정한 것으로 본다. 특정하지 못하는 구독 (`resource` 없음, `github/EinSofINTEREST/*`) 은 감시 집합에 아무것도 더하지 않고 이미 감시 중인 저장소의 이벤트만 받는다 — API 가 PUT 응답의 `warnings` 로 알린다 ([5. 구독 모델과 등록 API](#5-구독-모델과-등록-api)).
- 자동 추가 상한: `|watched| ≤ github.max_repos` (기본 30). 넘기는 PUT 은 409 `repo_limit`. 상한은 개수만 제한하고 소유자 허용 목록 (`auto_watch_owners`) 은 두지 않는다.
- 구독 생성 · 삭제 · TTL 만료 때마다 집합을 다시 계산한다. **들어온 저장소는 baseline** ([4. 커서와 재시작](#4-커서와-재시작)), **빠진 저장소는 그 저장소의 cursors · seen 행을 지운다** — 다시 들어오면 baseline 부터 (오래된 커서로 밀린 이벤트를 새 구독에 쏟지 않게).
- 토큰이 접근하지 못하는 저장소 (fine-grained PAT 의 저장소 선택 밖 → 404) 는 그 저장소 대상만 멈추고 `status` 와 해당 구독의 `last_error` 에 적는다.
- PR 대상 (리뷰 · check run 조회) 의 범위는 감시 저장소의 열린 PR 전부다. 구독이 특정한 PR 만으로 좁히지 않는다 (저장소 단위 webhook 구독도 리뷰 · checks 를 받을 수 있어야 하므로).

**감지 대상별 엔드포인트**
| 감지 대상 (kind, [2절](#2-공통-이벤트-스키마)) | 엔드포인트 | 주기 단위 | 커서 | 판정 |
|---|---|---|---|---|
| `issue_comment.created/edited` | `GET /repos/{o}/{r}/issues/comments?since=<hw>&sort=updated&direction=asc&per_page=100` | 저장소 | ETag + high-water `updated_at` | `html_url` 에 `/pull/` 있는 것만 (S4 확인). 새 id → created, 아는 id + 새 `updated_at` → edited |
| `pull_request_review_comment.created/edited` | `GET /repos/{o}/{r}/pulls/comments?since=<hw>&sort=updated&direction=asc&per_page=100` | 저장소 | 같음 | 같음 |
| `pull_request.opened/closed/reopened`, 합성 `pull_request.merged` | `GET /repos/{o}/{r}/pulls?state=all&sort=updated&direction=desc&per_page=50` | 저장소 | ETag + high-water `updated_at` (hw 이전을 만날 때까지 페이지) | seen 의 이전 상태와 비교. 결과로 "열린 PR 목록 (번호 · head sha)" 을 갱신 → PR 대상 생성 · 제거 |
| `workflow_run.completed` | `GET /repos/{o}/{r}/actions/runs?status=completed&created=>=<오늘-2일>&per_page=100` | 저장소 | ETag (날짜 창이라 하루 동안 URL 고정, S8 확인) | 새 (`id`,`run_attempt`) → completed. PR 연결은 `pull_requests[]`, 비면 `head_sha` ↔ 열린 PR head (S5) |
| `pull_request_review.submitted` | `GET /repos/{o}/{r}/pulls/{n}/reviews` | PR (열린 PR 전부) | PR 별 ETag | 새 review id (state ≠ PENDING) → submitted |
| `check_run.completed`, 합성 `checks_completed` | `GET /repos/{o}/{r}/commits/{head_sha}/check-runs?filter=latest&per_page=100` (status 필터 없이 전부. `filter=latest` 는 GitHub 기본값을 명시한 것 — 재실행으로 대체된 옛 check run 을 빼야 재실행이 성공했을 때 결론이 성공이 된다) | PR (열린 PR 전부) | head sha 별 ETag | 새로 completed 가 된 check run id → `check_run.completed`. 전체 상태로 `checks_completed` 판정 ([2절](#2-공통-이벤트-스키마)). **fine-grained PAT 로 읽을 수 있는지 [미확인] S10** |
| 합성 `checks_completed` 의 추가 조건 | `GET /repos/{o}/{r}/actions/runs?head_sha={head_sha}&per_page=100` (check run 이 전부 completed 로 성립했을 때만) | PR (열린 PR 전부) | head sha 별 ETag | 그 head sha 의 workflow run 가운데 `status != completed` 가 있으면 불성립 ([2절](#2-공통-이벤트-스키마)) |
| 리뷰 스레드 resolved | v1 제외 | — | — | GraphQL 전용, 조건부 요청 없음 |

**적응형 주기** — 주기는 **대상** 마다 둔다: 저장소 대상 (목록 4종을 한 묶음으로) 과 PR 대상 (리뷰 + check run 한 묶음). 엔드포인트마다 두지 않는다 (상태 수만 늘고 신호는 같다).
| 규칙 | 내용 |
|---|---|
| 범위 | `poll.min_secs` (기본 10) ~ `poll.max_secs` (기본 120) |
| 빨라짐 (즉시 min 으로) | 그 대상에서 새 이벤트가 나옴 · 저장소 대상의 목록에서 그 PR 의 변화 (코멘트 · `updated_at` · head sha 변경) 가 보임 → 해당 PR 대상도 min 으로 |
| 고정 | 그 PR head 에 진행 중 (`queued`/`in_progress`) check run 이 있으면 min 에 고정 (CI 완료가 임박) |
| 상한 제한 | 활성 구독이 그 대상을 특정하면 (PR resource → PR 대상, 저장소 resource → 저장소 대상) 주기 상한 30초 |
| 느려짐 | 변화 없는 폴링 (304 또는 새 이벤트 0) 마다 주기 × 1.5 → 10 · 15 · 22 · 34 · 51 · 76 · 114 · 120 (조용해지고 약 5분 뒤 2분) |
| 실행 | 우선순위 큐 (다음 예정 시각) + 요청 직렬 (GitHub 권장). 밀리면 예정 시각이 자연히 뒤로 간다 |

**rate limit 예산** (S3 실측: 304 는 core `used` 를 늘리지 않음 → 비용 = 200 응답 수 = 실제 변화 수)
- 조용한 상태 (저장소 10, 열린 PR 20, 전부 2분): 요청 (10×4 + 20×2)/2분 = 40/분 · 2,400/h, **대부분 304 → core 소모 ≈ 0**. secondary limit (REST 900 포인트/분) 대비 40/분.
- 바쁜 상한 (모든 대상이 10초, 모든 응답이 200): 요청 80/10초 = 480/분 → core 28,800/h 로 5,000 을 넘는다. 현실에서 모든 대상이 계속 바뀌지는 않지만, 상한이 예산보다 크므로 보호 장치가 필수다.
- 현실적 바쁜 경우: CI 가 도는 PR 5개 (10초, check-runs 가 job 진행마다 200) + 나머지 조용 → 5 × 6/분 × 60 ≈ 1,800/h + 조용한 부분 ≈ 0.
- 보호 장치 (`x-ratelimit-remaining` / `limit`, 304 응답의 헤더도 갱신에 쓴다):
  | 잔량 | 동작 |
  |---|---|
  | > 50% | 정상 |
  | 20% ~ 50% | `min_secs` 를 30초로 올림 |
  | < 20% | 모든 대상 `max_secs` 고정 + 경고 로그 · `status` 에 표시 |
  | 403/429 (primary · secondary) | `retry-after` 가 있으면 그만큼, 없으면 `x-ratelimit-reset` 까지 GitHub 소스 전체 정지, 그 뒤 지수 백오프 (1분부터) |
- 직렬 실행의 한계: 대상 80개가 모두 10초면 한 바퀴 (요청당 ~200ms) 가 16초라 실제 주기가 늘어난다. 이 규모에선 허용. 열린 PR 이 50개를 넘으면 동시 2~4 요청으로 올린다.

### 근거
- Events API 의 문서상 지연 (30초 ~ 6시간) 은 주 사용 사례 (PR 을 올린 Claude Code 세션이 CI · 리뷰를 기다림) 를 직접 깬다.
- `since`/정렬 커서를 새 데이터가 있을 때만 전진시키면 URL 이 고정되어 304 가 된다 ([4. 커서와 재시작](#4-커서와-재시작)) — 그래서 10초 주기도 변화가 없으면 무료다.
- 적응형은 "변화가 몰리는 곳만 빠르게" 를 신호 세 개 (새 이벤트 · 진행 중 CI · 활성 구독) 로 표현한다.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| 조직/저장소 Events API 중심 | 지연 30초~6시간, check run 없음, 300개 · 30일 상한 |
| GraphQL 일괄 | 조건부 요청이 없어 변화 없어도 매번 포인트, 머지 · 닫힘 · 코멘트 증분이 쿼리 설계로 넘어와 구현량 최대 |
| Events + 리소스 혼합 | 두 경로 유지 + Events 지연 상속 |
| 고정 30초 | 조용한 저장소에도 요청 수가 4배 (secondary limit 여유 감소), 바쁜 PR 에는 느림 (저장소 소유자 결정) |
| 고정 1~2분 · "고정 60초 + 구독 PR 20초" | CI · 리뷰 대기에 1~2분 지연 (저장소 소유자 결정) |
| 지정 목록만 감시 | Claude Code 세션이 새 저장소에 PR 을 올릴 때마다 설정 수정 필요 (저장소 소유자 결정) |
| 조직 전체 감시 | 무관한 저장소까지 폴링 · 토큰 권한 확대 (저장소 소유자 결정) |
| 엔드포인트 단위 주기 | 상태 4배, 신호 (같은 PR · 저장소의 변화) 는 공유됨 |
| 단순 2단 주기 (min / max 만) | 구독된 대상의 상한 · 진행 중 CI 고정 · rate 잔량 단계를 표현하지 못함 |
| 자동 추가에 소유자 허용 목록 (`auto_watch_owners`) | 설정 항목만 늘고 `max_repos` 상한으로 충분 |
| 구독이 특정한 PR 만 PR 대상으로 | 저장소 단위 webhook 구독이 리뷰 · checks 를 못 받음 |

---

## 2. 공통 이벤트 스키마

### 결정
```json
{
  "id": "3f9c1e0a7b2d4c6e8f0a1b2c3d4e5f60",
  "seq": 1042,
  "source": "github",
  "kind": "github.pull_request_review.submitted",
  "resource": "github/EinSofINTEREST/hookhub/pr/12",
  "occurred_at": "2026-12-02T09:10:11Z",
  "detected_at": "2026-12-02T09:10:40.123Z",
  "actor": { "login": "alice", "type": "User", "association": "MEMBER" },
  "summary": "alice CHANGES_REQUESTED on EinSofINTEREST/hookhub#12",
  "url": "https://github.com/EinSofINTEREST/hookhub/pull/12#pullrequestreview-99",
  "data": { "review_id": 99, "state": "CHANGES_REQUESTED", "body": "...", "body_truncated": false }
}
```
- `seq`: SQLite `INTEGER PRIMARY KEY AUTOINCREMENT`. 전역 단조 — **구독 커서와 순서** 에 쓴다.
- `id`: `hex(sha256(dedup_key))` 앞 32자. **공개 식별자** — 전달 JSON 과 웹훅 `webhook-id` 헤더에 싣는다. 같은 객체 상태는 폴링 · 나중의 push 어느 쪽으로 와도 같은 id.
- `actor`: 행위자가 사람 · 봇으로 특정되는 이벤트에만 채운다. `type` 은 GitHub `user.type` (`User` · `Bot` · …), `association` 은 응답의 `author_association`. 그 밖은 `null` (아래 표). 구독 필터의 `exclude_actors` · `min_association` · 허용 봇이 이 필드를 쓴다 ([5. 구독 모델과 등록 API](#5-구독-모델과-등록-api)).
- `summary`: hookhub 가 만든 짧은 문장. **외부 작성 가능 텍스트 (PR 제목 · 본문 · check 출력) 를 넣지 않는다** — 작성자 필터를 통과한 이벤트의 `data.body` 만 외부 텍스트를 싣는다.
- **actor 가 `null` 인 이벤트의 `data` 에는 저장소 밖 사람이 고르거나 만들 수 있는 문자열을 싣지 않는다** (브랜치 이름 · 워크플로 이름 · login). 이 이벤트들은 작성자 필터를 건너뛰므로, 거기에 실린 텍스트는 외부 작성자 차단을 우회한다. 그래서 `pull_request.closed/merged/reopened` 의 `data` 는 `number` · `head_sha` · `draft`, `workflow_run.completed` 는 `run_id` · `run_attempt` · `conclusion` · `head_sha` · `event` · `workflow_id`, `check_run.completed` 는 `check_run_id` · `conclusion` · `head_sha` · `app_id` 만 담는다. 뺀 값은 `raw` 에 남아 `?raw=true` 로만 조회된다.
- `data.body` 는 4 KiB 에서 자르고 `body_truncated` 표시. 원본 JSON 은 `events.raw` 에 저장만 하고 전달하지 않는다 (`GET /v1/events/{id|seq}?raw=true` 로만).
- `resource`: 경로형 — PR 에 연결되면 `github/{o}/{r}/pr/{n}`, 아니면 `github/{o}/{r}`. check run · `checks_completed` 는 PR head sha 로 조회하므로 PR 을 안다. workflow run 은 `pull_requests[]` (pull_request · pull_request_target run 에서만 채워짐, S5) 가 비면 `head_sha` 를 열린 PR head 와 대조한다.

**kind = `<source>.<GitHub webhook 이벤트 이름>.<action>` + 합성 kind**
| kind | 원천 | actor | dedup_key |
|---|---|---|---|
| `github.issue_comment.created` | issues/comments (PR 만) | 작성자 (+association) | `github:issue_comment:{id}:{updated_at}` |
| `github.issue_comment.edited` | 같음, 아는 id 의 새 `updated_at` | 작성자 | 같은 꼴 |
| `github.pull_request_review_comment.created` / `.edited` | pulls/comments | 작성자 | `github:pull_request_review_comment:{id}:{updated_at}` |
| `github.pull_request_review.submitted` | pulls/{n}/reviews | 리뷰어 | `github:pull_request_review:{id}` |
| `github.pull_request.opened` | pulls 목록 (처음 본 PR) | PR 작성자 | `github:pull_request:{o}/{r}#{n}:opened:{created_at}` |
| `github.pull_request.closed` | pulls 목록 (`closed_at` 새로 생김 + **미머지**) | `null` (목록에 닫은 사람 없음) | `…:closed:{closed_at}` |
| `github.pull_request.merged` (합성) | pulls 목록 (`merged_at` 새로 생김) | `null` | `…:merged:{merged_at}` |
| `github.pull_request.reopened` | pulls 목록 (closed → open) | `null` | `…:reopened:{updated_at}` |
| `github.check_run.completed` | check-runs | `null` | `github:check_run:{o}/{r}#{n}:{id}` (재실행은 새 id. 같은 head 를 가리키는 PR 이 둘이면 PR 마다 하나) |
| `github.workflow_run.completed` | actions/runs | `null` (`triggering_actor` 는 data 에만) | `github:workflow_run:{id}:{run_attempt}` |
| `github.checks_completed` (합성) | check-runs 전체 상태 | `null` | `github:checks_completed:{o}/{r}#{n}@{head_sha}:{max_check_run_id}` |

- 머지 때는 `merged` 하나만 낸다 (`closed` 는 "머지 없이 닫힘" 만 뜻한다). webhook 의 `closed` + `merged=true` 와 다른 점을 문서에 적고, 나중의 webhook 수신 어댑터도 같은 규칙으로 변환한다 (dedup_key 가 같아 폴링과 합쳐진다).
- CI 관련 이벤트의 actor 를 `null` 로 두는 이유: workflow run 의 `actor` 는 보통 푸시한 본인이라 `exclude_actors=@me` 기본값에 걸려 "내 PR 의 CI 완료" 가 사라진다. PR 머지도 같은 이유로 `merged_by` 를 채우지 않는다.
- **`checks_completed` 정의** — PR 대상 폴링마다 head sha 의 check run 전체를 본다.
  1. "전부" = 그 head sha 에 보고된 check run 전체 (앱 무관). 레거시 commit status 는 v1 에서 보지 않는다.
  2. 조건: check run ≥ 1 개 **그리고** 전부 `status = completed` **그리고** 그 head sha 의 workflow run 이 모두 완료 (`actions/runs?head_sha=` 에 `status != completed` 인 run 이 없다, run 0개도 성립) **그리고** 같은 조건이 **연속 두 번의 폴링** 에서 성립 (워크플로가 시차를 두고 시작할 때 너무 일찍 내지 않도록 — 한계는 S12). 폴링 간격은 강제하지 않는다 — **보이는** workflow run 이 끝나지 않은 동안은 내지 않는다. 두 번의 폴링 모두에서 아직 보이지 않는 워크플로는 막지 못한다 (한계).
  3. 한 번만: dedup_key 에 `max_check_run_id` 가 들어가므로 같은 집합으로는 다시 나지 않는다. PR 번호도 들어가므로 같은 head 를 가리키는 열린 PR 이 둘이면 PR 마다 하나씩 난다.
  4. 재실행: 재실행된 job 은 새 check run id 를 만들므로 max id 가 바뀌고, 다시 전부 끝나면 **한 번 더 낸다**. 새 커밋 푸시 (head sha 변경) 도 새 이벤트.
     - 한계: 새 커밋이 올라오면 이전 head 의 check 는 더 보지 않는다 — 새 head 를 인지하기 전 마지막 폴링 뒤에 끝난 이전 head 의 완료 이벤트는 나가지 않는다.
     - 한계: 같은 id 의 check run 이 completed 에서 다시 진행 중으로 돌아갔다가 완료되면 (재실행 때 새 id 를 만들지 않는 앱) 이벤트는 다시 나가지 않는다.
  5. `data`: `{ "head_sha", "total", "counts": {"success":7,"failure":1,"skipped":2,…}, "conclusion": "failure" }` — `conclusion` 은 failure · timed_out · cancelled · action_required · startup_failure 가 하나라도 있으면 `failure`, 아니면 `success` (neutral · skipped 는 성공 취급).
- 수정은 별도 action (`edited`, `updated_at` 이 키에 들어가 수정마다 새 이벤트). 구독자가 kind 로 거른다.

**다른 소스 예시** (스키마 수용 확인)
| 소스 | kind | resource | actor | dedup_key |
|---|---|---|---|---|
| Notion 폴링 | `notion.page.updated` | `notion/page/{page_id}` | `{login: <user id>, type: "User", association: null}` 또는 `null` | `notion:page:{id}:{last_edited_time}` |
| Google Docs (Drive changes 폴링 · push) | `gdocs.document.updated` | `gdocs/document/{file_id}` | `null` 또는 수정자 | `gdrive:file:{id}:{version}` |

`association` 이 없는 소스의 이벤트는 `min_association` 필터를 통과한다 ([5절](#5-구독-모델과-등록-api) 의 null 규칙).

### 근거
- `source` 접두사를 kind 에 넣으면 `github.**` 한 glob 으로 소스 단위 구독이 되고, Notion 자체 웹훅 이름 (`page.*`, `comment.created` 등) 과 충돌하지 않는다. 접두사 뒤는 GitHub webhook 이름 그대로라 GitHub 문서와 대응이 1:1.
- `id` 를 dedup_key 해시로 두면 저장 없이도 재계산 가능하고, 재시도 · 재수신에도 같다 (Standard Webhooks 의 `webhook-id` 요건).

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| `github.pr.review.submitted` 같은 자체 명명 | GitHub 문서와 이름이 어긋나 매핑표가 필요 (저장소 소유자 결정) |
| kind 에 소스 접두사 없음 (`pull_request.opened`) | Notion 등 다른 소스의 webhook 이름과 충돌 가능, 소스 단위 glob 이 안 됨 — `source` 필드 필터를 따로 둬야 함 |
| 머지 때 `closed` + `merged` 둘 다 | "닫힘" 구독자가 머지마다 두 줄을 받고, "머지 없이 닫힘" 을 glob 으로 고를 수 없음 |
| 원본 payload 전달 | GitHub 스키마가 외부 계약이 되고 Monitor 줄이 커짐 |
| 요약만 (data 없음) | 콜백마다 GitHub 재호출 |
| 공개 id 로 seq 만 | 데몬 DB 를 다시 만들면 seq 가 재사용되어 수신자 중복 제거가 깨짐 (저장소 소유자 결정으로 해시 id 병행) |
| UUID/ULID | 크레이트 추가, 재계산 불가 |
| `checks_completed` 를 1회 성립 즉시 내기 / 쿨다운 시간 기반 | 시차를 두고 시작하는 워크플로에서 너무 일찍 나거나 (즉시), 시간 상수가 늘어남 (쿨다운) — 2회 연속 성립이 가장 단순하게 완화 |
| CI · 상태 변경 이벤트에 actor 를 채우기 (workflow run `actor` · `merged_by`) 하고 필터 적용 | 본인 머지 · 본인 푸시 CI 가 `@me` 제외에 걸려 사라짐 |

---

## 3. 수신 어댑터 인터페이스

### 결정 — 어댑터는 커서의 **의미** 를, 코어는 커서의 **저장과 원자성** 을 맡는다
```rust
// src/source/mod.rs
pub struct Batch {
    pub events: Vec<NewEvent>,                     // dedup_key 포함, id 는 코어가 계산
    pub cursors: Vec<(String, serde_json::Value)>, // (key, opaque value)
    pub seen: Vec<SeenUpdate>,                     // (object_key, version)
}

#[derive(Clone)]
pub struct SourceCtx { /* store handle, source id, shutdown watch, notify, watched-set watch */ }
impl SourceCtx {
    pub async fn cursor(&self, key: &str) -> anyhow::Result<Option<serde_json::Value>>;
    pub async fn seen(&self, object_key: &str) -> anyhow::Result<Option<String>>;
    /// events + cursors + seen 를 한 트랜잭션으로. 실패하면 아무것도 저장되지 않는다.
    pub async fn commit(&self, batch: Batch) -> anyhow::Result<CommitStats>;
    /// 감시 저장소 집합과 구독이 특정하는 대상 (적응형 상한 · 자동 추가용). 바뀌면 깨어난다.
    pub fn targets(&self) -> tokio::sync::watch::Receiver<Targets>;
    /// 저장소가 감시 집합에서 빠질 때 그 저장소의 cursors · seen 를 지운다.
    pub async fn forget(&self, key_prefix: &str) -> anyhow::Result<()>;
    pub fn shutdown(&self) -> tokio::sync::watch::Receiver<bool>;
}

pub trait Source: Send + 'static {
    fn id(&self) -> &str; // "github"
    fn run(self, ctx: SourceCtx) -> impl Future<Output = anyhow::Result<()>> + Send;
}

pub trait Poller: Send + 'static {
    fn id(&self) -> &str;
    /// 예정 시각이 된 대상 하나를 폴링하고, 그 대상의 다음 대기 시간을 돌려준다 (적응형 · rate limit 반영).
    fn poll(&mut self, target: &PollTarget, ctx: &SourceCtx)
        -> impl Future<Output = anyhow::Result<Duration>> + Send;
    /// 현재 폴링할 대상 목록 (감시 집합 · 열린 PR 에서 계산).
    fn targets(&self, ctx: &SourceCtx) -> Vec<PollTarget>;
}

pub struct Polling<P: Poller>(pub P);
impl<P: Poller> Source for Polling<P> { /* 우선순위 큐 (next_due) 스케줄러, 오류 → 대상별 백오프, shutdown */ }
```
- 나중의 push 소스 (GitHub 웹훅 수신 · Google push 채널) 는 `Source::run` 안에서 axum 라우트 (또는 공용 라우터가 채널로 넘긴 요청) 를 받아 `ctx.commit`. dedup_key 가 객체 정체성이라 폴링과 병행해도 하나로 합쳐진다.
- `dyn` 불필요 (`main` 에서 구체 타입으로 spawn), trait 안 `async fn`/RPITIT 로 `async-trait` 불필요.
- 적응형 스케줄러는 `Polling` 이 공통으로 갖고, "변화가 있었나" 판단과 대상 목록은 `Poller` 가 준다 — Notion 폴링도 같은 스케줄러를 쓴다.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| `poll_once` 하나만 (코어가 스케줄) | push 소스용 trait 가 따로 필요 |
| `run` 만 (어댑터가 루프) | 어댑터마다 스케줄 · 백오프 · 종료 처리 복제 |
| 어댑터가 커서를 직접 저장 | 이벤트 저장과 커서 전진이 다른 트랜잭션 → 크래시 시 누락 |

---

## 4. 커서와 재시작

### 결정
- 커서 키 (어댑터가 정하는 opaque JSON, 코어가 `cursors(source,key)` 에 저장): `repo:{o}/{r}:issue_comments` → `{ "etag": "...", "hw": "2026-12-02T09:10:11Z" }`, 같은 꼴로 `review_comments` · `pulls` · `runs`, `pr:{o}/{r}#{n}:reviews` → `{etag}`, `sha:{o}/{r}@{sha}:checks` → `{etag}`. 저장소 단위 키는 모두 `repo:{o}/{r}` 또는 `pr:{o}/{r}#` · `sha:{o}/{r}@` 로 시작해 `forget` 이 접두사로 지운다.
- **`hw` 는 GitHub 응답의 `updated_at` 최대값** (서버 시각) 만 쓴다. 로컬 시계는 `since` 에 쓰지 않는다. 시각 형식은 `2026-12-02T08:56:02Z` 고정 (S3 확인) 이라 문자열 비교로 순서가 맞다.
- **새 데이터가 있을 때만 `hw` 전진** → 변화가 없으면 URL · ETag 가 같아 304.
- `since` 는 **경계 포함** (S2 확인) — hw 의 객체가 다시 오지만 `seen(object_key → version)` 대조와 `dedup_key UNIQUE` 로 흡수된다. 같은 초의 여러 갱신도 누락되지 않는다.
- 재시작: 커서 · seen · events 가 한 트랜잭션이라 마지막 커밋 지점부터 잇는다. `pulls` 는 `updated_at < hw` 를 만날 때까지 페이지 (상한 10페이지, 넘으면 경고 + 그 지점을 hw 로). **`actions/runs` 창은 "오늘 −2일" 이라 다운타임이 2일을 넘으면 그 사이 run 은 놓친다** (한계, 경고 로그).
- **baseline**: 커서가 없는 저장소 (첫 기동 · 감시 집합에 새로 들어옴) 는 목록을 한 번 받아 seen · 커서만 채우고 이벤트를 내지 않는다. 진행 중이던 run · check run 은 "진행 중" 으로 기록되므로 이후 완료는 이벤트가 된다. 이미 전부 끝난 head 의 `checks_completed` 는 baseline 에서 seen 으로만 기록 (내지 않음).
- **구독 시작 시점의 한계**: 새 구독은 생성 시점 `max(seq)` 부터 받으므로, 구독 직전에 끝난 CI 는 받지 못한다. 사용 문서에 "Monitor 를 건 뒤 현재 상태를 한 번 확인" 패턴을 적는다. 구독 시작 시 과거 이벤트를 받는 `--backlog` 옵션은 v1 에 두지 않는다.
- seen 은 `seen_at` 30일 지난 행을 지운다 (열린 PR 은 갱신마다 새로워져 남는다).

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| 로컬 시계 기준 `since = now - overlap` | URL 이 매번 바뀌어 304 불가, 시계 차이 노출 |
| 첫 기동 backfill N시간 | 기동 · 저장소 추가 때마다 오래된 이벤트 폭주 |
| 감시에서 빠진 저장소의 커서 보존 | 다시 들어올 때 오래된 커서로 밀린 이벤트가 새 구독에 쏟아짐 |
| 구독 시작 시 과거 이벤트를 받는 `--backlog 10m` 옵션 | 구독 · 커서 의미가 복잡해지고, "Monitor 를 건 뒤 현재 상태 확인" 한 번으로 해결됨 |

---

## 5. 구독 모델과 등록 API

### 결정 — 필터
```json
"filter": {
  "kinds": ["github.pull_request_review.*", "github.checks_completed"],   // glob 목록, OR. 생략 = 전부
  "resource": "github/EinSofINTEREST/hookhub/pr/12",                      // glob 하나. 생략 = 전부
  "actors": [],                                    // 비어 있지 않으면 actor.login 이 이 중 하나여야 함
  "exclude_actors": ["@me"],                       // 기본값 ["@me"]
  "min_association": "COLLABORATOR",               // 기본값
  "allowed_bots": ["github-actions[bot]"]          // 생략 = 설정 github.allowed_bots
}
```
- glob: `*` = 구분자 (`.` · `/`) 를 넘지 않음, `**` = 넘음. 필드 간 AND, 목록 안 OR.
- **`@me`** = 토큰 소유자 로그인. 데몬이 기동 시 `GET /user` 로 `meta.github_login` 에 저장하고 **매칭 시점에** 치환한다 (코드 · 설정에 사용자 이름을 넣지 않는다).
- **actor 가 `null` 인 이벤트** (`pull_request.closed/merged/reopened`, `check_run`, `workflow_run`, `checks_completed`, actor 없는 다른 소스) 는 `exclude_actors` 와 `min_association` 을 **통과**하고, `actors` 가 비어 있지 않으면 **탈락**한다.
- **작성자 연관 순위** (높은 순): `OWNER` > `MEMBER` > `COLLABORATOR` > `CONTRIBUTOR` > `FIRST_TIME_CONTRIBUTOR` > `FIRST_TIMER` > `NONE`. `MANNEQUIN` 과 모르는 값은 `NONE` 으로 본다 (모르면 막는다). `actor.association` 이 없는 (null) actor 는 통과.
- **판정 순서** (actor 가 있을 때): ① `exclude_actors` 에 걸리면 탈락 ② `actor.type == "Bot"` 이면 `allowed_bots` 에 login 이 있을 때만 통과 (연관 순위 무시) ③ 사람은 `association ≥ min_association` 일 때 통과 ④ `actors` 조건.
  - 기본값의 효과: 외부 작성자 (CONTRIBUTOR 이하 · NONE) 의 코멘트 · 리뷰 · PR 열림은 전달되지 않는다. 본인 (`@me`) 의 코멘트도 오지 않는다 (자기 루프 방지의 대가).
  - 막힌 이벤트도 저장은 된다 — 기본값을 푼 구독은 받는다.
- 구독별 해제: `min_association: "NONE"` (외부 작성자 허용), `exclude_actors: []` (본인 포함), `allowed_bots` 지정.
- 설정의 `github.allowed_bots` 기본값은 빈 목록이다 (봇 코멘트도 기본 차단). 리뷰 봇을 쓰는 구독은 구독별 `allowed_bots` 나 설정으로 허용한다.
- 생성 시 `cursor_seq = max(events.seq)` → 과거 이벤트를 받지 않는다.

### 결정 — loopback HTTP API + 토큰
모든 경로는 `/v1` 아래, `Authorization: Bearer <token>` 필수, 본문 JSON.
| 메서드 · 경로 | 용도 | 성공 | 주요 오류 |
|---|---|---|---|
| `GET /v1/status` | `version` · `github_login` · `subscriptions` (개수) · `watched_repos` · `max_seq` | 200 | 401 |
| `GET /v1/subscriptions` · `GET /v1/subscriptions/{name}` | 목록 · 하나 (커서 · last_used · last_error) | 200 | 404 |
| `PUT /v1/subscriptions/{name}` | 생성 (멱등). 같은 정의 200, 다른 정의 409, `?replace=true` 면 교체 (커서 유지) | 201 · 200 | 400 · 409 (`conflict` · `repo_limit`) |
| `DELETE /v1/subscriptions/{name}` | 삭제 (감시 집합 재계산) | 204 | 404 |
| `GET /v1/subscriptions/{name}/events?after=<seq>&wait=<초>&limit=<n>` | stream 구독 long-poll, `after` 가 ack ([7. 로컬 스트림 형태](#7-로컬-스트림-형태)) | 200 | 404 · 409 (webhook 구독) |
| `GET /v1/events/{id 또는 seq}?raw=true` | 이벤트 하나 | 200 | 404 |
| `GET /v1/dead-letters?subscription=<name>` | dead letter 목록 | 200 | 404 |
| `POST /v1/dead-letters/{id}/retry` · `POST /v1/dead-letters/retry?subscription=<name>` | 재전송 (백그라운드, [6절](#6-전달-보장)) | 202 `{"queued": n}` | 404 |

```json
// PUT /v1/subscriptions/claude-pr-12  — 생략한 필터 필드는 기본값
{ "filter": { "kinds": ["github.pull_request_review.submitted", "github.checks_completed"],
              "resource": "github/EinSofINTEREST/hookhub/pr/12" },
  "sink": { "type": "stream" },          // 또는 {"type":"webhook","url":"https://…","secret_file":"/home/u/.config/hookhub/hook-a.secret"}
  "ttl_secs": 7200 }                     // null = 영구
// 201
{ "name": "claude-pr-12",
  "filter": { "kinds": [...], "resource": "...", "actors": [], "exclude_actors": ["@me"],
              "min_association": "COLLABORATOR", "allowed_bots": ["github-actions[bot]"] },   // 기본값을 채워 돌려준다
  "sink": {"type":"stream"}, "ttl_secs": 7200, "cursor_seq": 1041,
  "watches": ["EinSofINTEREST/hookhub"],          // 이 구독이 감시 집합에 더한 저장소
  "warnings": [], "created_at": "…", "last_used_at": "…", "last_error": null }
// warnings 예: "resource does not name a single repository; only already-watched repositories match"
// 오류 (모든 4xx/5xx 공통)
{ "error": { "code": "conflict", "message": "subscription 'claude-pr-12' exists with a different definition; use replace" } }
```
- 오류 `code`: `unauthorized` 401 · `not_found` 404 · `conflict` 409 · `repo_limit` 409 · `invalid_request` 400 (모르는 JSON 필드 · 모르는 `min_association` 값 · 잘못된 glob 포함) · `unavailable` 503 · `internal` 500. 메시지에 토큰 · 비밀 · URL 쿼리를 넣지 않는다.
- webhook `secret_file`: 등록 시 존재 · 0600 · `whsec_` 형식을 검사 (실패 400), 전달 때마다 읽는다. DB 에는 경로만.
- **API 토큰**: 데몬이 첫 기동 시 `/dev/urandom` 32바이트 → hex 64자를 `${XDG_STATE_HOME:-~/.local/state}/hookhub/api-token` 에 0600 으로 만든다 (없을 때만). 경로는 `api.token_file` 로 바꿀 수 있다. 파일이 있는데 0600 이 아니면 데몬 · CLI 모두 거부. 회전 = 파일 삭제 후 재시작. 비교는 상수 시간. CORS 헤더를 내지 않는다.
- **bind · 포트**: `api.bind = "127.0.0.1"`, `api.port = 8790`. 루프백 (`127.0.0.0/8` · `::1`) 이 아니면 기동 거부. 포트 충돌 시 기동 실패 (조용히 옮기지 않음).
- **데몬이 꺼져 있을 때**: `sub` · `show` · `dlq` · `status` 는 stderr `hookhub: daemon not reachable at http://127.0.0.1:8790 (is 'hookhub daemon' running?)` + 종료 코드 3, 재시도 없음. `tail` 은 재시도 ([7절](#7-로컬-스트림-형태)).
- **CLI 종료 코드**: 0 성공 · 1 데몬 오류 (5xx) 나 그 밖의 전송 실패 (`src/client.rs` 의 `Error::Failed`; `tail` 은 이 경우 재시도) · 2 인자 · 설정 오류 · 3 데몬 연결 불가 · 4 API 4xx (메시지 그대로) · 5 인증 실패 (401). `hookhub daemon` 은 기동 실패에 2, 기동 뒤 실행 중 실패에 1 을 쓴다.
- **CLI-데몬 버전**: 경로 버전 `/v1` 이 호환 경계 (깨지는 변경은 `/v2` 추가). CLI 는 `status.version` 이 자기와 다르면 stderr 경고 한 줄.

**CLI 표면** (`daemon` 과 `secret new` 를 뺀 나머지는 API 의 얇은 래퍼)
```text
hookhub daemon [--check-config]    # 설정만 검증하고 종료 (오류면 종료 코드 2)
hookhub sub add NAME (--stream | --webhook URL --secret-file PATH)
                [--kind GLOB]... [--resource GLOB] [--actor LOGIN]...
                [--exclude-actor LOGIN]... [--include-self]          # --exclude-actor 는 기본 @me 에 더함, --include-self 는 @me 를 뺌
                [--min-association OWNER|MEMBER|COLLABORATOR|CONTRIBUTOR|FIRST_TIME_CONTRIBUTOR|FIRST_TIMER|NONE]
                [--allow-bot LOGIN]... [--no-default-bots]           # 설정의 allowed_bots 에 더함 / 설정값을 쓰지 않음
                [--ttl DURATION] [--replace]
hookhub sub ls | sub rm NAME
hookhub show (ID | SEQ) [--raw] | status | dlq ls [--sub NAME] | dlq retry (ID | --sub NAME)
hookhub secret new PATH            # whsec_ 비밀을 0600 파일로 생성 (데몬 불필요)
hookhub tail NAME [--create [<sub add 의 필터 옵션>] [--ttl DURATION]] [--format json|line] [--once]
```

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| CLI 가 SQLite 직접 사용 (IPC 없음) | 스키마가 프로세스 간 계약이 되고, 다른 머신 · curl 에서 쓸 수 없음 (저장소 소유자 결정) |
| Unix socket 로컬 API | 자체 프로토콜 · curl 확인 불편, 나중의 웹훅 수신 HTTP 서버와 별개 경로 |
| 설정 파일의 정적 구독 | 설정 · API 두 등록 경로의 원본 동기화 필요 |
| 표현식 필터 언어 | 의존성 · 문법 문서화, 수십 개 구독에 과함 |
| 외부 작성자 이벤트를 표시만 하고 전달 · 본문 없이 전달 | 외부 텍스트가 세션을 깨우거나 (표시만) 행동 근거가 사라짐 (본문 없음) (저장소 소유자 결정) |
| 자기 루프를 서명 문구로 구분 · 별도 봇 계정 | 문구는 위조 · 누락 가능, 봇 계정은 계정 · 토큰 관리 추가 (저장소 소유자 결정) |
| 사용자가 API 토큰을 만들어 지정 | 첫 실행 마찰만 늘고 보안 이득 없음 (같은 0600 파일) |
| 매 기동 새 API 토큰 | 재시작마다 tail 이 401 |
| 구독이 특정하지 못하는 glob 을 위해 소유자 전체 감시 | 조직 전체 감시를 버린 결정과 같은 이유 |
| 모르는 · `MANNEQUIN` association 을 통과시킴 | 모르는 작성자를 열어 두는 것은 외부 텍스트 차단 목적에 반함 — `NONE` 으로 취급해 막는다 |
| `allowed_bots` 기본값을 `["github-actions[bot]"]` 등으로 채움 | 리뷰 봇 사용 여부에 따라 달라지므로 기본은 빈 목록 (봇 코멘트도 차단), 필요한 구독 · 설정이 명시 |

---

## 6. 전달 보장

### 결정
- **구독별 커서** (`subscriptions.cursor_seq`). 커서를 쓰는 것은 언제나 데몬: webhook 은 워커가 2xx 뒤에, stream 은 API 핸들러가 long-poll 의 `after` 로 (`cursor_seq = max(cursor_seq, after)`).
- webhook 구독마다 tokio 태스크 하나: `loop { 첫 이벤트 (seq > cursor && filter); POST; 2xx → cursor = seq; 실패 → 재시도 }`. 커밋 후 `Notify` 로 깨운다. 워커 관리는 저장소의 구독 목록 기준 대조다 — 구독이 바뀐 뒤 (PUT · DELETE · TTL 만료) 알림을 받은 매니저가 저장된 구독 목록과 실행 중인 워커를 맞춰 시작 · 교체 · 정지한다. 구독 정의 (싱크 · 필터) 가 바뀌면 진행 중인 POST 도 중단하고 새 워커가 시도 횟수 0 부터 시작한다. 전달 성공은 구독 TTL 을 연장하지 않는다 (`last_used_at` 은 stream 구독의 long-poll 만 갱신).
- **at-least-once**, 수신자는 `webhook-id` (= 이벤트 `id`) 로 중복 제거.
- 순서: 한 구독 안에서 seq 순으로 시도, 재시도 소진 이벤트는 dead letter 로 빼고 다음으로 진행. `seq` 순서는 첫 전달에만 해당한다 — `dlq retry` 로 다시 보낸 dead letter 는 그 뒤의 이벤트보다 늦게 도착한다.
- 재시도: 요청 타임아웃 10초, 4xx (408 · 429 제외) 는 즉시 dead letter, 그 밖 (5xx · 연결 실패) 은 1s · 2s · 4s … 상한 5분, 최대 8회, `Retry-After` 존중. `Retry-After` 는 초 단위만 읽고 (HTTP 날짜 형식은 무시) 상한 5분을 넘지 않는다. 3xx 는 따라가지 않고 재시도 대상이다. 비밀 파일을 읽지 못하거나 형식이 틀린 경우도 재시도 대상이다 (회전 중인 파일을 기다린다). 시도 횟수는 메모리 (재시작 시 0).
- **서명 — Standard Webhooks** (명세 확인 S11):
  ```text
  content-type: application/json
  webhook-id: <event id, 32 hex — 재시도에도 같음>
  webhook-timestamp: <unix seconds, 시도마다 새로>
  webhook-signature: v1,<base64(HMAC-SHA256(key, "{webhook-id}.{webhook-timestamp}.{body}"))>
  ```
  `key` = 비밀 파일의 `whsec_` 뒤 base64 를 디코드한 바이트. 본문은 [2절](#2-공통-이벤트-스키마) 의 이벤트 JSON (raw 제외).
- **base64**: 표준 알파벳 + 패딩 인코드 (서명) 와 디코드 (비밀) 를 `src/base64.rs` 에 직접 구현 (약 50줄, RFC 4648 §10 테스트 벡터 + 잘못된 문자 · 길이 거부). `hookhub secret new` 는 `/dev/urandom` 32바이트를 인코드해 `whsec_…` 0600 파일을 만든다.
- 느린 구독자 격리: 구독마다 독립 태스크.
- dead letter: `dead_letters` 테이블, API `/v1/dead-letters…` → CLI `dlq`. 재전송은 백그라운드로 한 번에 한 요청씩 시도한다 — 성공하면 행을 삭제하고, 실패하면 그 행을 제자리 갱신한다 (id 유지, `attempts` +1, `last_error` · `failed_at` 갱신). 재전송 중에 구독 정의가 바뀌었거나 행이 바뀌었으면 (삭제되거나 같은 id 를 다른 행이 차지) 아무것도 쓰지 않는다 (성공했어도 행은 그대로). API 는 202 `{"queued": n}` 을 돌려준다. 재전송 큐 길이에는 상한이 없다.
- **필터에 걸러진 이벤트는 ack 없이 지나간다**: webhook 워커와 long-poll 핸들러는 스캔하다가 필터에 맞지 않는 이벤트를 만나면 `cursor_seq` 를 그 seq 까지 전진시킨다 (전달할 것이 없으므로 유실이 아니다). 맞는 이벤트 앞에서 멈추고, 그 이벤트는 2xx · ack 뒤에만 넘어간다. 그래서 맞는 이벤트가 오지 않는 구독도 아래의 보존 삭제를 막지 않는다.
- 보존: events · dead_letters · seen 30일, 시간당 1회 삭제. 어떤 구독의 `cursor_seq` 보다 큰 이벤트는 지우지 않는다. dead letter 가 가리키는 이벤트도 그 dead letter 가 남아 있는 동안 지우지 않는다 (재전송에 본문이 필요하다). 성공 이력은 로그만.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| 이벤트 × 구독 `deliveries` 팬아웃 | 행 관리 비용, 성공 이력은 요구에 없음 |
| 메모리 큐 | 재시작 유실 |
| 소진 시 구독 정지 | 수신자 하나가 이후 전부를 막음 (필요해지면 `on_exhausted = "pause"`) |
| GitHub 식 `X-Hookhub-Signature-256` (본문만 HMAC, hex) | 재전송 공격 방어 (timestamp) 가 없고 수신자가 쓸 표준 검증 라이브러리가 없음 (저장소 소유자 결정) |
| `base64` 크레이트 | 인코드 · 디코드 각 수십 줄에 의존성 추가 — 입력이 자기 비밀 파일뿐이라 직접 구현으로 충분 (후보로만 기록, [추가 의존성 후보](#추가-의존성-후보)) |
| 비밀 생성 명령 없이 문서에 `openssl rand -base64 32` 안내만 | 비밀 형식 (`whsec_` 접두사 · 0600 파일) 을 사용자가 직접 맞춰야 하므로 `hookhub secret new` 를 둔다 |

---

## 7. 로컬 스트림 형태

### 결정 — `hookhub tail` + long-poll, 다음 요청의 `after` 가 ack
```text
tail 루프:
  start: --create 면 PUT /v1/subscriptions/{name} (같은 정의 200, 다르면 409 → 종료 코드 4)
  after = None                      # 첫 요청은 저장된 cursor_seq 부터
  loop:
    resp = GET /v1/subscriptions/{name}/events?after={after}&wait=25&limit=100   (클라이언트 타임아웃 35s)
    for e in resp.events: print(format(e)); stdout.flush()
    after = 마지막으로 출력한 seq (없으면 유지)
```
- 서버: ① `after` 가 있으면 `cursor_seq = max(cursor_seq, after)` 커밋 + `last_used_at = now` ② `seq > cursor_seq && filter` 를 `limit` 만큼 — 이때 맞는 이벤트가 없으면 스캔한 마지막 seq 까지, 있으면 첫 맞는 이벤트 직전까지 `cursor_seq` 를 전진시킨다 (걸러진 이벤트는 ack 가 필요 없다) ③ 없으면 `Notify` 또는 `wait` (상한 60초) 까지 대기 후 재조회 (대기 중 DB 를 잡지 않음) ④ 응답.
- **무유실 (at-least-once)**: 커서는 "다음 요청을 보냈다 = 직전 배치를 출력 · flush 했다" 일 때만 전진. Monitor 가 만료로 tail 을 죽이면 마지막 배치는 ack 되지 않아 재무장한 tail 이 다시 받는다 (중복 ≤ 한 배치). 재무장 공백의 이벤트는 DB 에 남는다.
- 한 구독에 tail 둘은 막지 않는다 (둘 다 받고 커서는 큰 쪽) — 문서에 "구독 하나에 tail 하나".
- TTL: 요청마다 `last_used_at` 갱신, `wait` 25초 < TTL. 데몬이 1분마다 `last_used_at + ttl_secs < now` 인 구독을 지운다 (감시 집합 재계산).
- **데몬 장애 시**: 연결 실패면 1s → 2s … 상한 15초로 재시도. 연속 실패가 60초를 넘으면 stdout 에 상태 줄 한 번 (`line`: `hookhub-status daemon-unreachable since=<시각> url=http://127.0.0.1:8790`, `json`: `{"status":"daemon_unreachable","since":"…","url":"http://127.0.0.1:8790"}` — `seq` 없는 객체로 이벤트와 구분), 복구되면 `daemon-reachable` 한 줄. 401 (종료 5) · 404 (`--create` 면 다시 PUT, 아니면 종료 4) · 409 (종료 4) 는 즉시 끝낸다 (stderr 메시지).
- 줄 형식: 기본 `--format json` ([2절](#2-공통-이벤트-스키마) 의 이벤트 JSON 한 줄). Monitor 에는 `--format line`:
  ```text
  #1042 github.pull_request_review.submitted EinSofINTEREST/hookhub#12 alice(MEMBER) CHANGES_REQUESTED: <body 첫 120자, 개행은 공백>
  #1043 github.issue_comment.created EinSofINTEREST/hookhub#12 bob(COLLABORATOR): <body 첫 120자>
  #1044 github.checks_completed EinSofINTEREST/hookhub#12 failure 7/10 success, 1 failure, 2 skipped
  #1045 github.pull_request.merged EinSofINTEREST/hookhub#12
  ```
  상세는 `hookhub show 1042` (또는 id).
- `--once`: 쌓인 것을 받아 출력하고 ack 요청 (`after=<last>&wait=0&limit=0`) 뒤 종료.
- **Claude Code 연동** (Monitor 명령 한 줄, 만료 뒤 같은 명령으로 재무장; `@me` 제외와 COLLABORATOR 이상은 기본값이라 옵션이 없다):
  ```text
  hookhub tail claude-pr-12 --create --resource 'github/EinSofINTEREST/hookhub/pr/12' --kind 'github.pull_request_review.submitted' --kind 'github.issue_comment.created' --kind 'github.pull_request_review_comment.created' --kind 'github.checks_completed' --kind 'github.pull_request.merged' --kind 'github.pull_request.closed' --ttl 2h --format line
  ```
  이 구독이 저장소를 감시 집합에 더하므로 설정에 없는 저장소도 된다. Monitor 를 건 뒤 `gh pr checks` 로 현재 상태를 한 번 확인한다 (구독 전에 끝난 CI 대비, [4. 커서와 재시작](#4-커서와-재시작)). PR 이 끝나면 `hookhub sub rm claude-pr-12` (잊어도 TTL 2시간 뒤 삭제). check run 단위 알림은 job 수만큼 오므로 "CI 완료" 는 `checks_completed` 하나로 받는다.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| SSE 스트림 + 클라이언트 ack | axum `Sse` 가 `Stream` 을 받아 `futures-util`/`tokio-stream` 필요, ack 는 어차피 별도 요청이라 무유실 이득 없음, 얻는 것은 수십 ms 지연뿐 |
| 서버가 보내는 즉시 커서 전진 (ack 없음) | Monitor 만료 (최대 30분마다 반드시 발생) 가 정확히 유실 조건 |
| Unix socket · JSONL 파일 + `tail -F` · SQLite 직접 읽기 | 각각 `nc` 필터 필요 · 재시작 시 유실/전체 재출력 · DB 공유 ([5절](#5-구독-모델과-등록-api) 에서 기각) |
| 데몬 장애 시 일정 시간 뒤 종료 (코드 3) | 짧은 재시작에도 watch 가 끊기고 Claude 가 재무장을 반복 |

---

## 8. 저장 (SQLite) 스키마

### 결정 — rusqlite (`bundled`) + `PRAGMA user_version` 내장 마이그레이션, DB 는 데몬만 연다
```sql
-- src/store/migrations/0001_init.sql (include_str!, user_version 0 → 1)
CREATE TABLE events (
  seq               INTEGER PRIMARY KEY AUTOINCREMENT,
  id                TEXT NOT NULL UNIQUE,          -- hex(sha256(dedup_key))[..32]
  dedup_key         TEXT NOT NULL UNIQUE,
  source            TEXT NOT NULL,
  kind              TEXT NOT NULL,
  resource          TEXT NOT NULL,
  actor_login       TEXT,                          -- actor 가 null 이면 세 열 모두 NULL
  actor_type        TEXT,                          -- 'User' | 'Bot' | …
  actor_association TEXT,                          -- GitHub author_association 원문
  occurred_at       TEXT NOT NULL,                 -- '2026-12-02T08:56:02Z'
  detected_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  summary           TEXT NOT NULL,
  url               TEXT,
  data              TEXT NOT NULL,                 -- JSON
  raw               TEXT                           -- 원본 JSON, 전달하지 않음
);
CREATE INDEX events_detected ON events(detected_at);

CREATE TABLE subscriptions (
  id           INTEGER PRIMARY KEY,
  name         TEXT NOT NULL UNIQUE,
  filter       TEXT NOT NULL,   -- JSON {kinds, resource, actors, exclude_actors, min_association, allowed_bots} — 기본값을 채워 저장
  sink         TEXT NOT NULL,   -- JSON {"type":"stream"} | {"type":"webhook","url":..,"secret_file":..}
  watches      TEXT,            -- resource 가 특정한 'owner/repo' (없으면 NULL) — 감시 집합 계산용
  cursor_seq   INTEGER NOT NULL,
  ttl_secs     INTEGER,         -- NULL = 영구
  last_used_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  last_error   TEXT,
  created_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE dead_letters (
  id         INTEGER PRIMARY KEY,
  sub_id     INTEGER NOT NULL REFERENCES subscriptions(id) ON DELETE CASCADE,
  event_seq  INTEGER NOT NULL,
  attempts   INTEGER NOT NULL,
  last_error TEXT NOT NULL,
  failed_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE cursors (
  source TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (source, key)
);

CREATE TABLE seen (   -- 상태 비교용 스냅샷: PR 상태, 코멘트 updated_at, check run status, checks_completed 의 "1차 성립" 표시 등
  source TEXT NOT NULL, object_key TEXT NOT NULL, version TEXT NOT NULL,
  seen_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
  PRIMARY KEY (source, object_key)
);

CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);  -- github_login
```
- 감시 집합은 테이블로 두지 않는다 — `config.repos ∪ DISTINCT subscriptions.watches` 를 계산한다 (원본 하나).
- 적응형 주기 상태 (대상별 현재 주기 · 다음 예정) 는 메모리. 재시작하면 모든 대상이 `min_secs` 부터 (304 라 비용 없음).
- 시각 계산 (TTL · 보존 · runs 창) 은 SQL `strftime` / `date('now','-2 days')` — `chrono`/`time` 불필요.
- 연결: 데몬 안의 연결 하나를 `Arc<Mutex<Connection>>` 로, 모든 접근은 `spawn_blocking`. PRAGMA `journal_mode=WAL`, `synchronous=NORMAL`, `foreign_keys=ON`. 두 번째 데몬은 `daemon.lock` ([9절](#9-설정-비밀-상주)) 에서 막혀 DB 를 열지 않는다.
- 마이그레이션: `user_version` 이 코드보다 크면 기동 거부, 작으면 순서대로 적용. DB 파일 0600, 상태 디렉토리 0700.
- CLI-데몬 버전 불일치는 DB 가 아니라 API (`/v1` + 버전 경고, [5절](#5-구독-모델과-등록-api)) 에서 다룬다.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| sqlx | 초당 수 건 규모에서 비동기 이점 없음, 컴파일 시 검사는 CI 부담 |
| 마이그레이션 크레이트 | `user_version` + SQL 목록으로 충분 |
| 연결 풀 | 단일 프로세스 · 저부하에서 Mutex 하나로 충분 (조회가 느려지면 읽기 전용 연결 하나 추가) |
| actor 를 JSON 한 열로 | 필터 · 조회에 쓰는 값이라 열이 단순 |
| 감시 집합 테이블 | 구독과 원본이 둘이 되어 동기화 필요 |

---

## 9. 설정, 비밀, 상주

### 결정 — 설정
`${HOOKHUB_CONFIG}` → `${XDG_CONFIG_HOME:-~/.config}/hookhub/config.toml`, 상태 `${XDG_STATE_HOME:-~/.local/state}/hookhub/`. **모르는 키는 거부** (`#[serde(deny_unknown_fields)]`), 범위 밖 값 · 루프백 아닌 bind 도 기동 실패.
```toml
[github]
repos = ["EinSofINTEREST/hookhub", "EinSofINTEREST/codex-relay"]  # 항상 감시. 비어도 됨 (구독이 더한다)
token_file = "~/.config/hookhub/github-token"   # 0600 아니면 기동 거부
# token_command = ["gh", "auth", "token"]       # 명시했을 때만 실행, token_file 과 동시 지정은 거부
allowed_bots = []                               # 구독의 allowed_bots 기본값, 예: ["github-actions[bot]"]
max_repos = 30                                  # 감시 집합 상한, 1..200

[github.poll]
min_secs = 10    # 5..60
max_secs = 120   # min_secs..600

[api]
bind = "127.0.0.1"   # 127.0.0.0/8 · ::1 만
port = 8790          # 1024..65535
# token_file = "~/.local/state/hookhub/api-token"   # 기본값, 없으면 데몬이 0600 으로 생성

[store]
# path = "~/.local/state/hookhub/hookhub.db"

[retention]
days = 30
```
- 설정 파일은 데몬과 CLI 가 같이 읽고, CLI 는 `[api]` 만 쓴다. CLI 쪽은 env `HOOKHUB_API_URL` · `HOOKHUB_API_TOKEN_FILE` 이 우선 (VirtualMem 의 `VMEM_CLIENT_*` 선례). CLI 실행에 GitHub 토큰은 필요 없다.
- GitHub API 기준 URL 은 설정 키로 두지 않는다 — 테스트는 lib 의 클라이언트 생성자에 가짜 서버 주소를 넘긴다.

### 결정 — GitHub 토큰
- **읽기 전용 fine-grained PAT 를 hookhub 전용으로 발급**, 파일에 두고 경로만 설정한다. 출처 순서: env `HOOKHUB_GITHUB_TOKEN` → `github.token_file` (첫 줄, 0600 검사) → `github.token_command` (명시했을 때만) → 없으면 기동 실패.
- 발급 시 권한 (Repository permissions, 모두 **Read-only**; 저장소 접근은 대상 소유자의 저장소 선택 또는 전체):
  | 권한 | 쓰는 엔드포인트 |
  |---|---|
  | Metadata (필수 기본) | 저장소 조회 |
  | Pull requests | `pulls`, `pulls/{n}/reviews`, `pulls/comments` |
  | Issues | `issues/comments` (PR 코멘트도 이 경로) |
  | Actions | `actions/runs` (fallback 시 `actions/runs/{id}/jobs`) |
  | (Checks 권한 없음) | `commits/{sha}/check-runs` — fine-grained PAT 의 권한 목록에 Checks 가 없다. 이 권한 없이도 **공개 저장소** 에서는 읽힌다 (S10, 2026-12-03 실호출). 비공개 저장소는 미확인 |

  `GET /user` 는 토큰 소유자 조회라 별도 권한이 필요 없다 (2026-12-03 실호출로 확인). 조직이 fine-grained PAT 의 만료 기간을 제한하면 (예: 366일 이하만 허용) 그 조직 저장소의 모든 요청이 403 이 된다 — 원인은 응답 본문의 `message` 에만 있고 hookhub 는 이를 "token cannot read this target" 으로만 기록한다.
- 저장소 선택 밖의 저장소를 구독이 가리키면 404 → 해당 대상만 멈추고 `status` · 구독 `last_error` 에 "token cannot read owner/repo" 로 드러낸다.
- 비밀 비노출: GitHub 토큰 · API 토큰 · webhook 비밀은 `Secret(String)` (`Debug`/`Display` = `"***"`). 요청 · 응답 헤더를 로그에 찍지 않는다 (API 는 경로 · 상태만 로그). webhook URL 은 `scheme://host` 만 로그.
- 단일 인스턴스: 상태 디렉토리 `daemon.lock` 에 `std::fs::File::try_lock`.

### 결정 — 데몬 기동 · 종료
- **기동 순서** (`src/cli/daemon.rs`): 설정 로드 → 잠금 (`daemon.lock`) → GitHub 토큰 해석 (`token_command` 는 두 번째 데몬이 잠금에서 막힌 뒤에야 실행된다) → 저장소 열기 → `GET /user` 로 로그인을 `meta.github_login` 에 저장 (실패하면 이전 기동에서 저장한 로그인이 있을 때 경고 후 그 값으로 계속, 없으면 기동 실패) → API 토큰 (없으면 생성) → bind → 소스 · 전달 · 정리 (TTL 1분 · 보존 1시간 주기) 태스크 기동. 기동 실패는 종료 코드 2.
- **종료** (SIGTERM · SIGINT): 대기 중인 long-poll 은 종료 신호에 즉시 빈 200 으로 답한다. 진행 중인 GitHub 폴링과 webhook POST 는 마친다 (POST 는 요청 타임아웃 10초 안). 그 밖의 열린 API 요청은 최대 10초 기다린다. 그 뒤에도 남은 API 연결은 프로세스가 끝날 때 닫힌다.
- `github.token_command` 의 stderr 는 데몬 로그로 간다 (stdout 첫 줄이 토큰).
- 태스크 (API · 소스 · 전달 · 정리) 하나가 끝나면 데몬이 나머지를 멈추고 오류로 종료한다 (종료 코드 1).

### 결정 — 상주: systemd user 서비스 + linger (설치는 사용자가 한다)
`hookhub daemon` 은 포그라운드 실행 (로그 stderr → journald, SIGTERM/SIGINT 에 위 순서로 종료 — axum graceful shutdown). hookhub 는 unit 을 설치하지 않는다. 문서 (`README.md` · `docs/design.md`) 에 싣는 절차:
```ini
# ~/.config/systemd/user/hookhub.service
[Unit]
Description=hookhub change detector
After=network-online.target

[Service]
ExecStart=%h/.cargo/bin/hookhub daemon
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```
```text
systemctl --user daemon-reload
systemctl --user enable --now hookhub
sudo loginctl enable-linger "$USER"   # 시스템 설정 변경 — 사용자가 직접 실행. 로그아웃 뒤에도 서비스 유지
loginctl show-user "$USER" -p Linger  # Linger=yes 확인
journalctl --user -u hookhub -f       # 로그
```

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| 환경변수만으로 설정 | 저장소 목록 · 구간 값 표현이 어색 |
| `gh auth token` 재사용 (자동 폴백) | 쓰기 권한 토큰을 상주 데몬이 쥠, 모르는 토큰으로 동작 (저장소 소유자 결정 — 명시 opt-in 만 남김) |
| 설정 파일에 토큰 평문 | 비밀 평문 |
| classic PAT (`repo`) | 쓰기 권한 포함 (저장소 소유자 결정) |
| user 서비스만 (linger 없음) | 로그아웃 시 종료 (저장소 소유자 결정) |
| 수동 실행 | 재부팅 · 터미널 종료에 취약 (저장소 소유자 결정) |
| hookhub 가 unit 자동 설치 | 시스템 설정 변경은 사용자가 직접 |

---

## 10. 크레이트 구조, 런타임, 테스트

### 결정 — 단일 크레이트 (`lib` + `bin`), reqwest 직접, AgentWiki 골격 선례
```text
Cargo.toml            edition 2024, rust-version 1.99, publish = false,
                      [lints.rust] unsafe_code = "forbid", [lints.clippy] all = warn   (AgentWiki 선례)
rust-toolchain.toml   channel 1.99.1, components clippy · llvm-tools-preview · rustfmt, profile minimal
Makefile              check = fmt lint test; fmt = cargo fmt --all --check; lint = cargo clippy --all-targets -- -D warnings;
                      test = cargo nextest run; coverage = cargo llvm-cov nextest --fail-under-lines $(COVERAGE_MIN=70)
.github/workflows/ci.yml             fmt · lint · coverage (taiki-e/install-action 으로 nextest · llvm-cov, SHA 고정)
.github/workflows/ci-convention.yml  PR 제목 · 커밋 · 연결 이슈 · 브랜치 이름 검사 — 이미 있음 (별도 작업, Aaestro 구성 기준)
src/
  main.rs                 clap 진입점 → cli
  lib.rs
  config.rs               TOML 로드 · 검증 · Secret · 토큰 파일 권한 · API 토큰 생성
  base64.rs               표준 base64 인코드 · 디코드 (Standard Webhooks)
  event.rs                Event/NewEvent · kind 상수 · id 계산 · Filter (glob · @me · association 순위 · 봇)
  store/mod.rs            open · migrate · commit(Batch) · 구독 · 감시 집합 · 커서 · forget · dead letter · 보존 · TTL
  store/migrations/0001_init.sql
  source/mod.rs           Source · Poller · Polling · SourceCtx · Batch
  source/schedule.rs      적응형 주기 계산 (순수 함수)
  source/github/client.rs reqwest + ETag + rate limit 단계 + 백오프
  source/github/poll.rs   저장소 대상 diff → NewEvent (순수 함수 위주)
  source/github/pr.rs     PR 대상 (리뷰 · check run) diff, checks_completed 판정
  source/github/mod.rs
  delivery/mod.rs
  delivery/webhook.rs     구독별 워커 · Standard Webhooks 서명 · 재시도 · dead letter · 워커 매니저
  api/mod.rs              axum Router · Bearer 인증 · ApiError → JSON
  api/{status,subscriptions,events,dead_letters,token}.rs   token = API 토큰 생성 · 로드
  client.rs               CLI 용 API 클라이언트 (설정 [api] · env · 종료 코드 매핑 · 버전 경고)
  cli/{daemon,sub,tail,show,dlq,status,secret}.rs   daemon 외에는 client.rs 만 사용
tests/
  common/fake_github.rs   axum 가짜 GitHub
  common/fake_receiver.rs axum 가짜 webhook 수신자
  common/mod.rs           임시 DB · 데몬 구성요소 기동 헬퍼
  api.rs · cli.rs · daemon.rs · delivery.rs · check_config.rs · github_{client,poll,pr}.rs   통합 테스트
  smoke.rs                #[ignore] 실호출 스모크 (수동)
```
- 컨벤션 검사 워크플로 (`ci-convention.yml`) 와 PR 템플릿은 이 구현과 별도 작업으로 저장소에 이미 들어온다 (Aaestro 의 구성을 기준으로 한 것). Rust 품질 검사 (`ci.yml`) · `Makefile` · `rust-toolchain.toml` 은 AgentWiki 의 Cargo 설정 · Makefile · CI 구성을 따라 [구현 순서](#구현-순서) 의 U1 이 넣는다.
- 모듈 경계: `cli` (daemon 제외) → `client` → HTTP → `api` → `store` · `delivery`. `cli/daemon.rs` 만 조립한다. `pub(crate)` 로 지킨다.
- `unsafe_code = "forbid"` 와 충돌 없음 (`/dev/urandom` 은 `std::fs` 로 읽는다).
- 로컬 도구: 로컬에서 `make check` · `make coverage` 를 돌리려면 `cargo-nextest` 와 `cargo-llvm-cov` 가 필요하다 (CI 는 install-action 으로 `cargo-nextest 0.9.151` · `cargo-llvm-cov 0.9.1` 을 설치한다).

**의존성** (저장소 소유자 승인 목록 + axum, wiremock 제외)
| 크레이트 | 기능 | 이유 |
|---|---|---|
| tokio | `macros`, `rt-multi-thread`, `net`, `time`, `sync`, `signal` | 런타임 · 타이머 · Notify · watch · 시그널 |
| axum 0.8 | 기본 기능 (AgentWiki 선례) | loopback API · long-poll · graceful shutdown · 테스트 가짜 서버 |
| reqwest 0.13 | `default-features = false`, `["rustls"]` (AgentWiki 선례 — 응답은 바이트로 읽어 serde_json 으로 푼다) | GitHub · webhook 전달 · CLI 의 API 클라이언트 |
| serde (`derive`) + serde_json | | 이벤트 · 커서 · API 본문 |
| toml | | 설정 |
| rusqlite | `bundled` | 저장 |
| clap | `derive` | CLI |
| hmac + sha2 | | webhook 서명 · 이벤트 id |
| tracing + tracing-subscriber | `env-filter` | 데몬 로그 |
| anyhow | | 애플리케이션 오류 (API 오류는 `ApiError` enum + `IntoResponse`) |

dev-dependencies 는 `tokio` 의 `test-util` 기능 하나뿐이다 (가짜 서버는 axum · tokio, 클라이언트는 reqwest — 본 의존성 재사용).
넣지 않는 것: wiremock, octocrab, sqlx, chrono/time, uuid/ulid, async-trait, globset, tokio-util, tower, tempfile, rand/getrandom, base64, futures-util/tokio-stream.

**테스트 전략** (`cargo nextest run`, 커버리지 라인 70% 게이트)
1. 단위: glob · Filter 판정 순서 (exclude → 봇 → association → actors, null actor 규칙, 모르는 association = NONE) · `@me` 치환 · kind/dedup_key/id · PR 상태 diff · `checks_completed` 판정 (0개 · 일부 진행 · 전부 완료 1회 · 2회 연속 성립 · 재실행 max id 변경) · 적응형 주기 계산 (×1.5, 상한 30초, 진행 중 고정, rate 단계) · base64 RFC 4648 벡터 · Standard Webhooks 서명 (명세 예제 벡터, S11) · 설정 거부 (모르는 키 · 범위 · 루프백 아닌 bind · 0644 파일 · token_file+token_command).
2. store: 임시 DB 로 `commit` 원자성, dedup, 커서 역행 방지, 보존이 밀린 구독 이벤트를 남김, 필터에 맞지 않는 이벤트만 쌓인 구독은 커서가 전진해 보존을 막지 않음, dead letter 가 가리키는 이벤트는 보존 기간이 지나도 남김, TTL 정리, 감시 집합 계산과 `forget`.
3. **가짜 GitHub (axum, `tests/common/fake_github.rs`)**: `Arc<Mutex<FakeState>>` 로 저장소별 코멘트 · PR · run · check run 목록을 들고, 응답 본문 해시를 ETag 로 주며 `If-None-Match` 가 같으면 304, 받은 요청 (경로 · 쿼리 · 헤더) 을 기록, rate limit 헤더 · 403 + `retry-after` 를 상태로 주입 (AgentWiki `spawn_fake` 꼴). 시나리오:
   baseline 200 (이벤트 0) → 같은 요청에 `If-None-Match` 가 실리고 304 (이벤트 0, 주기 증가) → 코멘트 추가 → 200 (created 1, 주기 min) → `since` 경계 재수신 (이벤트 0) → 수정 (edited 1) → PR 머지 (merged 1, closed 0) → 외부 작성자 (NONE) 코멘트는 저장되지만 기본 구독에 안 감 → 본인 코멘트는 기본 구독에 안 감 → check run 3개 중 2개 완료 (check_run.completed 2, checks_completed 0) → 3개 완료 두 번 연속 (checks_completed 1) → 재실행 (새 id) 완료 (checks_completed 1 더) → 구독이 새 저장소를 가리킴 (그 저장소 baseline, 이벤트 0) → 구독 삭제 (그 저장소 요청 중단 · 커서 삭제) → 403 + `retry-after` (그 시간 동안 요청 0).
4. **API** (임시 DB + `127.0.0.1:0` 실제 서버, reqwest): 토큰 없음 · 틀린 토큰 401 JSON; PUT 201 → 같은 정의 200 → 다른 정의 409 → replace 200 (커서 유지) → DELETE 204 → 404; 기본값이 채워진 필터 응답; 모르는 필드 · 모르는 association 400; 저장소를 특정 못 하는 resource 의 warning; `max_repos` 초과 409 `repo_limit`; webhook 구독 events 409.
5. **long-poll · tail 무유실**: 이벤트 3개 → 받기 → ack 없이 반복 시 같은 3개 → ack 후 빈 응답 · 대기 → 대기 중 커밋 시 즉시 반환. tail 프로세스: 서버를 내렸다 올려도 종료하지 않고 이어 출력, 연속 실패 임계 (테스트에선 짧게) 초과 시 상태 줄 1회.
6. **가짜 수신자 (axum, `tests/common/fake_receiver.rs`)**: 응답 상태 순서 (500, 500, 200) 를 상태로 주고 받은 요청을 기록. 3번째 시도로 전달 · 커서 전진 · 세 요청의 `webhook-id` 동일 · `webhook-signature` 를 테스트 쪽에서 재계산해 일치; 계속 500 → dead letter 1행 + 다음 이벤트 진행; 지연 응답 수신자가 다른 구독을 막지 않음; 4xx 즉시 dead letter; API 로 재전송.
7. 실호출 스모크 (`#[ignore]`, 수동, CI 제외): 실제 fine-grained PAT 로 설정된 저장소 1개에 엔드포인트 1회씩 — 응답 필드 존재, 304 시 `used` 불변, check-runs 읽기 가능 여부 (S10). 결과 원문을 PR 본문에.

### 검토한 대안
| 안 | 버린 이유 |
|---|---|
| 워크스페이스 (AgentWiki 처럼) | 바이너리 하나 · 개발자 한 명 규모에서 크레이트 경계 이득 없음. 골격 · 게이트 선례만 따른다 |
| octocrab | 임의 엔드포인트 조건부 요청 API 불확실, 0.x 변동, 엔드포인트 6개뿐 |
| wiremock | 승인 목록에서 빠짐 (저장소 소유자 결정). axum 가짜 서버가 상태 기반 시나리오 (ETag 계산 · 순서 응답) 를 더 직접 표현 |
| axum `default-features = false` 최소 기능 | 기능 이름 확인 부담만 늘고 이득 작음 — 형제 저장소 선례 (기본 기능) 를 따른다 |
| reqwest `json` 기능 | 선례처럼 바이트 + serde_json 으로 충분 |

---

## v1 에서 하지 않는 것
- 웹훅 **수신** (GitHub · Google push), 루프백 밖 API 노출 (0.0.0.0 · TLS · 원격 클라이언트). 루프백 HTTP API 는 있다.
- SSE · WebSocket 스트림 (long-poll 만).
- Notion · Google Docs 어댑터 (인터페이스 · 스키마만 수용).
- 리뷰 스레드 resolved/outdated, 리뷰 edited · dismissed, 코멘트 삭제, 라벨 · 리뷰 요청 · 푸시 이벤트, 이슈 (PR 아닌) 코멘트, 레거시 commit status, PR 을 닫은 · 머지한 사람 (actor).
- Events API · Notifications API · GraphQL.
- 조직 전체 감시, 저장소 와일드카드 설정.
- 명령 실행 · 클라우드 작업 API · repository_dispatch · 메신저 · MCP · 큐 전달기.
- 설정 파일의 정적 구독, 표현식 필터 언어, 다중 사용자 · 다중 API 토큰, 분산 · 다중 인스턴스, 플러그인 로딩.
- 전달 성공 이력 테이블, 이벤트 backfill · 구독 시작 시 과거 이벤트 (`--backlog`).
- systemd unit · linger 자동 설치 (문서 절차만), 패키징 · 릴리스 자동화, Windows 지원.

**알려진 한계** (구현 후 확인된 것, v1 에서 고치지 않는다)
- webhook 의 dead letter 기록과 구독 커서 전진이 한 트랜잭션이 아니다. 그 사이에 데몬이 죽으면 같은 이벤트를 한 번 더 전달하고 dead letter 가 한 행 더 생긴다 (중복이며 유실은 없다).
- dead letter 재전송 큐 길이에 상한이 없다.
- 종료 상한 (열린 API 요청 10초) 뒤에도 남은 API 연결은 프로세스가 끝날 때 닫힌다.
- 데몬이 노출하지 않는 것: 대상별 폴링 주기 · 마지막 폴링 · 마지막 오류 · rate limit 잔량은 `status` 에 없다 (폴링 문제는 데몬 로그에 남는다). 이는 v1 에서 하지 않는 것이다.
- 실제 SIGTERM 경로의 자동 테스트가 없다 (종료 신호를 주입하는 테스트만 있다).

---

## 문서 배치
영어 `README.md` (설치 · 빠른 시작 · systemd 절차 · Monitor 사용 예) 와 한국어 `docs/design.md` (이 문서) 단일로 둔다. 외부 사용자 · 기여자가 생기면 `docs/en` + `docs/ko` 이중을 다시 정한다.

---

## 구현 전에 확인할 것
설계가 기대는 전제를 구현 전에 실호출 · 명세 확인으로 점검한 표다. "확인됨" 은 2026-12-02 에 실호출로 확인한 항목이고, "미확인" 은 실호출 스모크 등으로 확인하며 안 될 때의 대안을 함께 적었다.
| ID | 확인할 것 | 결과 / 상태 | 설계 반영 · 안 될 때 |
|---|---|---|---|
| S1 | 리뷰 제출이 PR `updated_at` 을 갱신하는가 | 표본 1건에서 갱신 관찰 (리뷰 08:55:55Z → PR 08:56:02Z) — **단정 불가** | v1 은 의존 안 함 (PR 대상이 리뷰를 직접 조회). 확인되면 조용한 PR 의 리뷰 조회를 생략하는 최적화 근거 |
| S2 | `since` 경계 | 확인됨 (2026-12-02, 실호출): **포함** | [4절](#4-커서와-재시작) seen 대조, 테스트 3 |
| S3 | 6개 엔드포인트 ETag · 304 무료 · 시각 형식 | 확인됨 (2026-12-02, 실호출): 200 = +1, 304 = +0, `…Z` 형식 | [1절](#1-폴링-전략) 예산 · [4절](#4-커서와-재시작) 문자열 비교 |
| S4 | PR 코멘트 판별 | 확인됨 (2026-12-02, 실호출): `html_url` 의 `/pull/` (30건 중 PR 27 · 이슈 3) | [1절](#1-폴링-전략) |
| S5 | run · check run 의 `pull_requests[]` | 확인됨 (2026-12-02, 실호출): workflow run 은 pull_request · pull_request_target run 만 채워짐, check run (PR head 조회) 13/13 | [2절](#2-공통-이벤트-스키마) resource 연결 규칙 |
| S6 | reqwest 0.13 TLS 기능 | AgentWiki 가 `default-features = false, features = ["rustls"]` (0.13.5) 로 빌드 중 — 선례로 해소, U1 빌드에서 재확인 | — |
| S7 | Monitor 만료 시 종료 방식과 직전 출력 전달 | **미확인** | 결과와 무관 (ack 가 다음 요청이라 최악은 한 배치 중복) |
| S8 | runs 같은 날 ETag | 확인됨 (2026-12-02, 실호출): 304 | [1절](#1-폴링-전략) |
| S9 | axum 기능 이름 | 기본 기능 사용으로 해소 (AgentWiki 선례) | — |
| S10 | **fine-grained PAT 로 `commits/{sha}/check-runs` 를 읽을 수 있는가** (권한표에 check runs 엔드포인트 없음). 함께: Issues 권한으로 `issues/comments` (PR 코멘트 포함), `GET /user` | **공개 저장소에서 확인됨 (2026-12-03, `make smoke`)** — 권한 Metadata · Pull requests · Issues · Actions 읽기뿐인 fine-grained PAT (Checks 권한은 발급 화면에 없다) 로 `check-runs` 3건을 읽었고, `issues/comments` · `pulls/comments` · `pulls` · `actions/runs` · `GET /user` 도 읽혔으며 304 는 `used` 를 늘리지 않았다 (54 → 54). **비공개 저장소는 미확인** (공개 저장소의 check run 은 권한 없이도 읽힐 수 있다) | 비공개 저장소에서 안 되면: `check_run.completed` 를 v1 에서 빼고, `checks_completed` 를 **Actions 기준** 으로 만든다 — `GET /repos/{o}/{r}/actions/runs?head_sha={sha}` (Actions 권한) 의 run 이 ≥1 개이고 전부 `completed` 이며 2회 연속 성립. 필요하면 run 별 `GET …/actions/runs/{id}/jobs` 로 job 집계 (`data.counts`). 한계: Actions 밖 앱 (외부 CI · 리뷰 봇) 의 check 는 보이지 않는다. dedup_key 는 `…@{sha}:{max(run_id*1000+run_attempt)}` 꼴로 재실행을 구분 |
| S11 | Standard Webhooks 명세 (standardwebhooks.com): 헤더 이름 · 서명 입력 `{id}.{timestamp}.{body}` · `v1,` 접두사 · `whsec_` 비밀 · 키 길이 권장 · 여러 서명 공백 구분 · 명세의 테스트 벡터 | **확인됨 (2026-12-02)** — 명세 원문과 참조 구현 (`standardwebhooks` 1.0.1) 에서 헤더 이름 · 서명 입력 · `v1,` 접두사 · `whsec_` 비밀 (뒤의 표준 base64 를 디코드한 바이트가 키, 권장 24~64 바이트) · 여러 서명의 공백 구분을 확인했다 | 참조 구현의 테스트 벡터를 단위 테스트로 고정. 수신자 허용 오차 300초는 명세가 아니라 참조 구현의 값 |
| S12 | `needs:` 로 기다리는 job · 지연 시작 워크플로가 시작 전에 check run 으로 (queued) 보이는가 | **미확인** | 안 보이면 `checks_completed` 가 이를 수 있다 — 2회 연속 성립으로 완화. 부족하면 연속 성립 간격을 30초로 늘리거나 `actions/runs?head_sha=` 의 미완료 run 을 추가 조건으로 — **workflow run 완료 조건을 더해 완화한다** (2절 `checks_completed` 정의 2번. 두 번의 폴링 모두에서 아직 보이지 않는 워크플로는 막지 못한다) |
| S13 | fine-grained PAT 의 저장소 선택 밖 저장소 요청이 404 인가 403 인가 | **미확인** | 둘 다 "token cannot read" 로 같은 처리 — 코드에서 두 상태를 같은 분기로 |

---

## 결정 요약
결정자: `설계 (AI 제안)` 는 설계 과정에서 제안해 채택한 항목, `저장소 소유자` 는 저장소 소유자가 직접 정한 항목이다.
| # | 내용 | 결정자 |
|---|---|---|
| 1 | 폴링 = 리소스별 목록 + PR 단위 조회, Events · Notifications · GraphQL 미사용 | 설계 (AI 제안) |
| 2 | 리뷰 스레드 resolved 제외 | 설계 (AI 제안) |
| 3 | edited 를 별도 action 으로 방출 | 설계 (AI 제안) |
| 4 | 원본 payload 는 저장만 | 설계 (AI 제안) |
| 5 | `Source::run` + `Polling<Poller>`, 커서 원자성은 코어 | 설계 (AI 제안) |
| 6 | baseline, runs 창 2일 (초과 다운타임 시 run 누락은 한계) | 설계 (AI 제안) |
| 7 | 데몬-CLI = loopback HTTP API + 토큰, axum 채택 | 저장소 소유자 |
| 8 | 정적 구독 없음 — 등록 경로는 API 하나 | 설계 (AI 제안) |
| 9 | 같은 이름 · 다른 정의 409, `replace` 로만 교체 | 설계 (AI 제안) |
| 10 | 소진 시 dead letter 후 진행, 8회 · 상한 5분 | 설계 (AI 제안) |
| 11 | 보존 30일, 밀린 구독 보호 | 설계 (AI 제안) |
| 12 | Monitor 에 `--format line` 권장, 기본 `json` | 설계 (AI 제안) |
| 13 | rusqlite + `user_version` | 설계 (AI 제안) |
| 14 | GitHub 토큰 출처 env → 0600 `token_file`, `gh auth token` 은 명시 시만 | 저장소 소유자 |
| 15 | 의존성: tokio · reqwest(rustls) · serde · serde_json · toml · rusqlite(bundled) · clap · hmac · sha2 · tracing · tracing-subscriber · anyhow · axum (wiremock 제외) | 저장소 소유자 |
| 16 | 단일 크레이트, reqwest 직접 | 설계 (AI 제안) |
| 17 | 문서: 영어 README + 한국어 `docs/design.md` 단일 | 저장소 소유자 |
| 18 | tail = long-poll + 다음 요청의 `after` 가 ack | 설계 (AI 제안) |
| 19 | 데몬 장애 시 tail 은 재시도 계속 + 60초 초과 시 상태 줄 1회 | 설계 (AI 제안) |
| 20 | API 토큰은 데몬이 첫 기동 시 생성, 상태 디렉토리 0600 | 설계 (AI 제안) |
| 21 | 기본 포트 8790 | 설계 (AI 제안) |
| 22 | 루프백 아닌 bind 거부 | 설계 (AI 제안) |
| 23 | CLI 는 같은 config 의 `[api]` + env 우선 | 설계 (AI 제안) |
| 24 | `/v1` 경로 버전 + 버전 불일치 경고 | 설계 (AI 제안) |
| 25 | 한 구독에 tail 둘은 막지 않고 문서 안내 | 설계 (AI 제안) |
| 26 | CLI 종료 코드 0 · 2 · 3 · 4 · 5 (구현 중 1 = 데몬 5xx · 전송 실패 · 데몬의 기동 뒤 실패를 더함) | 설계 (AI 제안) |
| 27 | 감시 범위 = 설정 저장소 ∪ 구독이 가리키는 저장소 (구독이 사라지면 빠짐) | 저장소 소유자 |
| 28 | GitHub 토큰 = hookhub 전용 읽기 전용 fine-grained PAT | 저장소 소유자 |
| 29 | 외부 작성자 기본 차단 (`min_association = COLLABORATOR` + 허용 봇), 구독별 해제 가능 | 저장소 소유자 |
| 30 | 자기 루프 방지 = `exclude_actors` 기본 `@me` (본인 코멘트도 오지 않음) | 저장소 소유자 |
| 31 | 적응형 폴링 10초 ~ 2분 | 저장소 소유자 |
| 32 | 상주 = systemd user 서비스 + linger (linger 는 사용자가 직접) | 저장소 소유자 |
| 33 | kind = GitHub webhook 이벤트 이름 + 합성 (`pull_request.merged`, `checks_completed`) | 저장소 소유자 |
| 34 | 이벤트 id = `sha256(dedup_key)` 앞 32 hex, 커서 · 순서는 `seq` | 저장소 소유자 |
| 35 | 웹훅 서명 = Standard Webhooks | 저장소 소유자 |
| 36 | 테스트 가짜 GitHub · 수신자는 axum 으로 직접, wiremock 제외 | 저장소 소유자 |
| 37 | Rust 골격 = AgentWiki 선례 (edition 2024, Makefile fmt · clippy · nextest · llvm-cov 70%) | 저장소 소유자 |

위 결정 외에 세부 선택 (kind 의 소스 접두사, 머지 시 `merged` 만 방출, `checks_completed` 정의, actor 없는 이벤트, 모르는 association 취급, `max_repos` 상한, 빠진 저장소의 커서 삭제, 적응형 세부 규칙, base64 직접 구현, `hookhub secret new`, `allowed_bots` 기본 빈 목록, backlog 없음, 저장소 대상 · PR 대상 두 종류, 열린 PR 전부를 PR 대상으로) 은 각 절 본문에 확정 서술로, 버린 대안은 각 절의 "검토한 대안" 에 있다.

---

## 추가 의존성 후보
저장소 소유자 확인 대상이며, 현재 설계에는 필요 없다.
| 크레이트 | 필요해지는 경우 | 현재 대체 |
|---|---|---|
| `base64` | 직접 구현 대신 크레이트를 쓰기로 바꿀 때 | `src/base64.rs` 직접 구현 |
| `getrandom` (AgentWiki 의 의존성 선례) | Windows 지원 · `/dev/urandom` 없는 환경 | `/dev/urandom` 직접 읽기 |
| `futures-util` 또는 `tokio-stream` | SSE 스트림을 도입할 때 | long-poll |
| `tower` (dev) | 소켓 없이 `Router::oneshot` 테스트를 원할 때 | `127.0.0.1:0` 실제 소켓 + reqwest |
| `tempfile` (dev) | 임시 디렉토리 정리가 번거로울 때 | `std::env::temp_dir` + 고유 이름 + 정리 |

---

## 구현 순서
PR 하나 = 한 단위. 완료 조건은 지금은 통과하지 못하는 문장으로 적었다. 전체 진행은 #3 (hookhub v1 구현) 이 추적한다. 현재 모든 단위가 구현되었다 (이슈 #4 ~ #13; #13 = U9 는 진행 중).
| # | 이슈 | 단위 | 내용 | 완료 조건 (지금 통과하지 못하는 문장) | 의존 |
|---|---|---|---|---|---|
| U1 | #4 | 골격 · 설정 | AgentWiki 선례대로 `Cargo.toml` (edition 2024 · lints) · `rust-toolchain.toml` · `Makefile` · Rust 품질 검사 CI (`ci.yml` fmt/lint/coverage; `ci-convention.yml` 과 PR 템플릿은 별도 작업으로 이미 있음), clap 하위 명령 틀, `config.rs` (모르는 키 · 범위 · 루프백 bind · 0600 · token_file/token_command 배타), README 갱신 | `make check` 가 통과하고, `hookhub daemon --check-config` 가 모르는 키 · 0644 토큰 파일 · `api.bind = "0.0.0.0"` 에 각각 종료 코드 2 로 끝난다 | — |
| U2 | #5 | 저장 · 이벤트 모델 | `store` (마이그레이션 · `commit` · 커서 · seen · 구독 · 감시 집합 · `forget` · dead letter · 보존 · TTL), `event.rs` (kind · dedup_key · id · Filter 판정 · glob · `@me` · association 순위 · 봇), `base64.rs` | `commit` 중간 실패 시 커서 불변, 같은 dedup_key 두 번에 이벤트 1개, 외부 작성자 (NONE) · `@me` 이벤트가 기본 필터에 탈락하고 actor null 이벤트는 통과하는 테스트가 통과한다 | U1 |
| U3 | #7 | API 서버 | axum Router, Bearer 인증 · API 토큰 생성, 오류 형식, `status` · 구독 CRUD (기본값 채움 · warnings · `repo_limit`) · `events/{id\|seq}` · long-poll | `127.0.0.1:0` 서버가 토큰 없는 요청에 401 JSON, 다른 정의 PUT 에 409, `max_repos` 초과에 409 `repo_limit` 를 주고, ack 없이 반복한 long-poll 이 같은 이벤트를 다시 준다 | U2 |
| U4 | #6 | GitHub 클라이언트 + 가짜 GitHub | reqwest, ETag (커서에서 주입), rate limit 단계 · 대기 계산, 403/429, 404/403 "읽을 수 없음" 처리, `GET /user`; `tests/common/fake_github.rs` | 가짜 GitHub 에 대한 두 번째 요청이 `If-None-Match` 를 싣고 304 를 "변화 없음" 으로, 잔량 15% 헤더를 "max 주기 고정" 으로 돌려준다 | U1 (**U2 · U3 와 병렬** — `source/github/client.rs` · `tests/common` 만) |
| U5a | #8 | 스케줄러 · 저장소 대상 | `Polling` 적응형 스케줄러, 감시 집합 변화 (baseline · forget), 코멘트 · 인라인 코멘트 · PR 상태 (merged 합성) · workflow runs | 가짜 GitHub 시나리오에서 baseline 0건 → 304 시 주기 증가 → 새 코멘트 1건 · 주기 min → 경계 재수신 0건 → edited 1건 → 머지 시 merged 1건 · closed 0건 → 구독 삭제 시 그 저장소 요청이 멈춘다 | U2, U4 |
| U5b | #10 | PR 대상 | 열린 PR 리뷰, check runs, `checks_completed` 합성, 진행 중 CI 고정 · 구독 상한 30초. **S10 은 스모크 (`tests/smoke.rs`) 에서 확인, S12 는 미확인인 채 workflow run 완료 조건으로 완화** | check run 3개 중 2개 완료 시 checks_completed 0건, 3개 완료가 두 번 연속이면 1건, 재실행 완료 시 1건 더 나온다 (S10 실패 시 같은 문장을 Actions run 기준으로) | U5a |
| U6 | #9 | CLI 클라이언트 · tail | `client.rs`, `sub` (기본값 해제 옵션) · `show` · `status` · `secret new`, `tail` (long-poll · ack · json/line · `--create` · `--once` · 재연결 · 상태 줄) | 데몬이 없을 때 `hookhub sub ls` 가 종료 코드 3, 테스트 서버를 내렸다 올려도 `tail` 이 종료하지 않고 다음 이벤트를 출력한다 | U3 (**U4 → U5a → U5b 와 병렬** — `client.rs` · `cli/` 만) |
| U7 | #11 | 데몬 조립 · 상주 문서 | `daemon`: 단일 인스턴스 락, `GET /user` → meta, 소스 · API · 정리 태스크 조립, graceful shutdown; README 에 systemd unit · linger 절차 | 실행 중 두 번째 `hookhub daemon` 이 락 오류로 끝나고, SIGTERM 에 열린 long-poll 이 응답을 받은 뒤 종료하며, TTL 지난 구독이 삭제되고 그 저장소 폴링이 멈춘다 | U5b, U6 |
| U8 | #12 | webhook 전달 | 구독별 워커 · 레지스트리, Standard Webhooks 서명, 재시도 · `Retry-After`, dead letter, `/v1/dead-letters` API, `dlq` CLI; `tests/common/fake_receiver.rs`. **착수 전 S11 명세 확인** | 가짜 수신자가 500 두 번 뒤 200 이면 3번째 시도로 전달되고 세 요청의 `webhook-id` 가 같으며 서명이 재계산과 일치한다; 계속 500 이면 dead letter 1행 + 다음 이벤트 전달 | U7 |
| U9 | #13 | 스모크 · 문서 마감 | `#[ignore]` 실호출 스모크, README 빠른 시작 · Monitor 예, `docs/design.md` 최신화, 커버리지 70% 확인 | 스모크가 실제 저장소 1개에서 304 + `used` 불변과 check-runs 읽기 결과를 보이고 그 원문이 PR 에 있으며, `make coverage` 가 통과한다 | U8 |

- 병렬 가능 쌍: **U4 ∥ (U2 → U3)**, **U6 ∥ (U5a → U5b)** — 파일이 겹치지 않는다. 나머지는 직렬.
- 확인 순서: S11 은 U8 전에 명세 원문 · 참조 구현으로 확인했다 (확인됨). S10 · S13 은 U9 의 실호출 스모크 (`tests/smoke.rs`) 에서 확인한다 (S13 은 선택 입력). S12 는 스모크가 보지 않아 미확인으로 남고 workflow run 완료 조건으로 완화했다.
