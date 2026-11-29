![Vyane — 오픈소스 멀티 모델 라우팅 엔진](assets/readme-hero.webp)

# Vyane

**하나의 Rust CLI로 코딩 에이전트와 모델 API를 실행하세요.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

여러 코딩 에이전트나 모델 제공자를 사용하는 개발자를 위한 도구입니다. 실행 대상에 이름을 붙이고, 하나 또는 여러 대상에 작업을 보내고, 결과와 시도 기록을 함께 보관할 수 있습니다. 코딩 작업에는 Claude Code나 Codex CLI를 사용하고, 텍스트 응답은 모델 API를 직접 호출해 받을 수 있습니다.

> **개발 초기 단계입니다.** 18개 크레이트 Rust 워크스페이스(`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0)의 소스 설치만 제공하며 API가 불안정합니다. 일부 기능은 부분 구현 상태이거나 CLI에 연결되지 않은 라이브러리 모듈이거나 아직 없습니다. 네이티브 세션 재개와 재시작 후 자동 재실행은 미완성입니다. [현재 제약](docs/PROJECT-STATUS.md)을 확인하세요.

## 실행 모습 확인

[터미널 데모 실행](docs/EXAMPLES.md): 설치한 CLI가 단일 작업을 실행하고, 두 대상에 동시에 요청한 뒤, 의도적으로 발생시킨 기본 대상 오류에서 복구합니다. 로컬 HTTP 테스트 응답을 사용하므로 키가 필요 없고 실제 모델을 호출하지 않습니다.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## 세 가지 활용법

| 원하는 작업 | 명령 | 결과 |
| --- | --- | --- |
| 선택한 에이전트나 모델로 작업 실행 | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | 결과 하나와 로컬 실행 기록. 코딩 하네스는 별도 설치와 설정이 필요합니다. |
| 같은 프롬프트의 답변 비교 | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | 동시 실행 후 개별 결과 반환. 답변 평가는 사용자가 합니다. |
| 호출 실패 시 설정한 대체 대상 시도 | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | 허용된 오류에 대해 순서대로 대체 대상을 시도하고 각 시도를 기록합니다. 세션 인계는 아닙니다. |

## 빠른 시작

**1. 소스에서 설치합니다.** stable Rust/Cargo(최소 Rust 1.88)와 C/C++ 빌드 도구가 필요합니다. CI는 Linux, macOS, Windows 빌드와 테스트를 검증합니다. Windows에서는 [MSVC 설정 및 기능 경계](docs/WINDOWS.md)를 따르세요. Windows의 전체 기능 동등성은 보장하지 않습니다.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

예상 버전은 `vyane 0.1.0`입니다. 바이너리는 현재 저장소 안에 설치되므로 PATH의 기존 `vyane`을 덮어쓰지 않습니다. 이 셸을 계속 열어 두세요.

**2. 키 없이 첫 결과를 확인합니다.** 포함된 예제는 라우팅을 미리 보기만 하며 모델 요청을 보내지 않습니다.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

`offline` 프로필과 JSON의 `"selection_key": "offline"`을 확인하세요. 엔드포인트는 의도적으로 유효하지 않으므로 작업을 보내지 마세요.

**3. 자신의 실행 대상을 연결합니다.** [제공자 설정](docs/QUICKSTART.md#configure-a-real-target)을 마친 뒤 [세 가지 예제](docs/EXAMPLES.md)를 실행하세요. 모델 접근 권한과 자격 증명은 직접 제공해야 하며 실제 호출에는 제공자 요금이 발생할 수 있습니다. 오프라인 미리보기는 실제 제공자의 작동을 검증하지 않습니다.

## 현재 가능한 기능

### CLI에 연결된 활성 런타임

| CLI 및 연결된 런타임에서 사용할 수 있는 기능 | 제약 |
| --- | --- |
| 단일 실행, 다중 대상 요청, 명시적 장애 전환, 스트리밍(`dispatch`, `broadcast`, `--stream`) | 직접 HTTP 호출은 모델 텍스트를 반환하며 로컬 파일을 첨부하거나 셸 도구를 제공하지 않습니다. 커널 재시도·활성 감시 제어(`Dispatcher::dispatch_with_options`)와 서비스 계층의 호출자 제외·재시도 분류 도우미는 선택적 Rust API로 제공되며 기본 CLI 실행 동작은 바꾸지 않습니다. |
| Claude Code 및 Codex CLI 어댑터와 BatBadBut 안전 실행 | CLI 하위 프로세스 방식이며 Codex App Server RPC나 Claude Agent SDK 직접 통합은 없습니다. 바이너리 탐색과 실행은 `vyane_core::binaries`에 위임됩니다(Windows `PATHEXT` 실행 확장자 검증, 스크립트 호스트 및 암묵적 현재 디렉터리 차단, 순수 전달 `.cmd`/`.bat` 심 해제, 안전하지 않은 배치 실행 사전 거부). CLI와 접근 권한은 직접 준비하고 샌드박스 적용은 하네스에 위임합니다. |
| 프로필 기반 라우팅, 로컬 실행 기록, 원장 아카이브 및 단가 출처 보기 | `route`, `check`, `history`(`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive`(월별 `.jsonl.gz` 로테이션), `export`, `clean`, `feedback`. 라우팅은 설정에 따르며 답변 품질을 보장하지 않습니다. `--provenance`는 읽기 전용이며 저장된 `cost_usd`를 변경하지 않습니다. |
| Windows 프로세스 트리 격리, `localipc` 데몬 종료 및 `securefile` 권한 | Windows에서 하네스 실행과 `vyane goal verify`(`cmd:` 검증)는 `JobObject` 프로세스 트리(`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`)와 대소문자 비구분 `EnvPolicy` 정제 환경에서 동작합니다. `vyane task`는 Windows PID 생성 시각 지문과 단일 핸들 정확 종료를 사용합니다. `vyane daemon start`/`stop`은 인증된 루프백 데이터그램 IPC(`vyane_core::localipc`)로 정상 종료하며 지문 기반 폴백을 갖습니다. 세션 저장소(`FsSessionStore`), 데몬 제어 파일 및 SQLite 저장소(`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`)는 `vyane_core::securefile` 비공개 DACL과 심볼릭 링크/정션 미추적 검사를 적용합니다. Linux 고정 작업 디렉터리나 Bubblewrap 네이티브 샌드박스 등 Windows 전체 기능 동등성은 보장하지 않습니다. [Windows 제약](docs/WINDOWS.md)을 참고하세요. |
| CLI, REST, MCP 및 로컬 워크플로·목표·수신함 진입점 | `vyane serve`(Bearer 인증 루프백 REST), `vyane mcp`(stdio 도구 12개)와 `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a`(로컬 SQLite 수신함), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans`, `vyane acp`(고정 응답 stdio 스텁). 지원하는 작업은 진입점마다 다릅니다. [CLI 가이드](docs/CLI-GUIDE.md)를 참고하세요. |

### 명시적 어댑터와 미연결 라이브러리 모듈

아래 기능은 18개 크레이트 Rust 워크스페이스에 병합·컴파일·단위 테스트되었지만, **바로 쓸 수 있는 CLI 명령이나 자동 라우팅 풀이 아닙니다**:

| 크레이트 / 모듈 | 라이브러리 기능과 연결 경계 |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | 호출자가 직접 구성하는 명시 전용 CLI 어댑터: `GrokBuildHarness`(git 작업 트리 외부 비공개 임시 UTF-8 LF 프롬프트 파일 전송, `Write`/`Full`의 `--always-approve`, `ReadOnly` 실행 전 거부 포함 Windows 네이티브 지원), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness`(Linux Bubblewrap 읽기 전용 뷰 한정), `GenericCliHarness`. 기본 CLI 프로필, `route`, `auto` 실행, 장애 전환, 브로드캐스트 풀에서 제외됩니다. |
| `vyane-router::{dag, decompose}` | Kahn 위상 정렬 의존성 웨이브 플래너, 작업 분해 JSON 파서 및 병합 프롬프트 빌더. 미연결 라이브러리 전용이며 `vyane route`, 워크플로, CLI에서 호출하지 않습니다. |
| `vyane-ledger::{audit, directory_lock}` | 소유자 범위·링크 미추적 JSONL 감사 로거(실행·보안 스캔·장치 이벤트) 및 `fs4` 체크아웃 쓰기 잠금. 미연결 라이브러리 전용이며 CLI, 데몬, `JsonlLedger`에서 호출하지 않습니다. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | 로컬 할당량 표본 및 API 등가 USD 윈도 추정 원장, 구독료 기간 배분 및 연속 갱신 실패 추적기. 미연결 라이브러리 전용이며 `vyane quota-snapshot`, 라우팅, 비용 집계, CLI에서 호출하지 않습니다. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | SHA-256 낙관적 동시성 TOML 프로필 원자 기록기(`.bak-*` 백업 및 `securefile` 원자 교체), 4계층 활성화 플래너, 초기 설정 템플릿, 선형 시간 프롬프트/자격 증명 스캐너(마스킹 포함), fail-closed JSON 정책 규칙 엔진(`ceiling ∩ role`). 미연결 라이브러리 전용이며 `vyane-service`나 CLI에 연결되지 않았습니다. |

상주 실행, 영속 워크플로와 로컬 목표 관리는 계속 개발 중입니다. 네이티브 실행은 매번 새로 시작하며 세션을 유지하지 않습니다. 네이티브 승인·세션 재개와 재시작 후 자동 재실행은 아직 지원하지 않습니다. owner 필드와 루프백 인증은 악의적인 동일 사용자 또는 다중 사용자 접근을 격리하지 않습니다. 이 기능으로 개발하기 전에 [상태와 제한](docs/PROJECT-STATUS.md)을 읽어 주세요.

## 더 알아보기

- [문서 사이트](https://docs.zleo.ai/vyane/open-source) · [아키텍처와 대상 모델](docs/ARCHITECTURE.md) · [설정 참조](profiles.example.toml) · [CLI, REST, MCP 가이드](docs/CLI-GUIDE.md)
- [Windows 빌드와 제약](docs/WINDOWS.md) · [기능 매트릭스와 재현 가능한 증거](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [로드맵](docs/ROADMAP.md)
- [변경 이력](docs/CHANGELOG.md) · [버전과 릴리스 정책](docs/RELEASING.md)

<details>
<summary>검증 현황</summary>

[공개 기능 매트릭스](docs/parity/ORIGINAL-VYANE-PARITY.md)는 8개 영역의 53개 기능을 추적합니다. 구현 완료 7개, 부분 구현 25개, 미구현 10개, 의도적 차이 또는 결정 대기 9개, 계획 단계 2개입니다. [민감 정보를 제거한 매니페스트](docs/parity/fixtures/v1/manifest.json)에는 5개 모음의 44개 사례가 있으며 정규화 후 일치 30개, 미해결 차이 14개입니다. 제한된 범위의 검사이며 전체 시스템의 동등성 비율이 아닙니다.

</details>

기존 비공개 Python Vyane 시스템의 기능을 Rust로 공개 구현한 프로젝트입니다. 그대로 대체할 수는 없으며 명령, 설정, 저장된 세션과 워크플로를 각각 검토한 후 이전해야 합니다. 문서화된 이전 절차 없이 상태 디렉터리를 공유하지 마세요. 공개 프로젝트에 기여할 때 비공개 소스 접근은 필요하지 않습니다.

## 기여와 도움 요청

예제를 실행하거나, 재현 가능한 문제를 보고하거나, 번역을 개선하거나, 문서에 기록된 기능 부족을 해결할 수 있습니다. [Issues](https://github.com/zleo-ai/vyane-rs/issues)와 [열린 PR](https://github.com/zleo-ai/vyane-rs/pulls)을 확인하고 [CONTRIBUTING.md](CONTRIBUTING.md)와 [AGENTS.md](AGENTS.md)를 읽어 주세요. 소스 리비전과 민감 정보를 제거한 출력을 포함하되 키, 비공개 프롬프트, 개인 경로는 제외하세요. 취약점은 [SECURITY.md](SECURITY.md)에 따라 보고해 주세요.

## 라이선스

[MIT](LICENSE-MIT) 또는 [Apache-2.0](LICENSE-APACHE) 중 선택할 수 있습니다. 기여에도 같은 조건이 적용됩니다.

---

소스 기준: `a409e89` · 워크스페이스: `0.1.0` (18개 크레이트, MSRV Rust 1.88) · 갱신: 2026-11-29. 영어판이 기준입니다. 이 번역은 기계 보조 초안이며 원어민의 검토를 기다리고 있습니다. [번역 범위와 검토 상태](docs/TRANSLATING.md)를 참고하세요. 로드맵의 이정표는 공개된 릴리스를 뜻하지 않습니다.
