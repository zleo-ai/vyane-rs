> [!IMPORTANT]
> **本仓库已正式迁移至 [eosphor-ai/vyane](https://github.com/eosphor-ai/vyane)，当前仓库已归档为只读。**
> 所有后续开发、Issue 与 PR 均在 `https://github.com/eosphor-ai/vyane` 进行；本仓库仅作为 2026 年 7 月起早期演进的只读历史档案保留。

![Vyane — 开源多模型路由引擎](assets/readme-hero.webp)

# Vyane

**用一个 Rust CLI 调用编程代理和模型 API。**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

如果你同时使用多个编程代理或模型服务，Vyane 可以让你给目标起好名字，把任务交给其中一个或多个，并集中保留结果和尝试记录。编程任务可交给 Claude Code 或 Codex CLI，也可以直接调用模型 API 获取文本回答。

> **开发早期。** 目前仅支持从源码安装，工作区包含 18 个 Rust crate（`0.1.0`，MSRV Rust 1.88，MIT OR Apache-2.0）；API 尚不稳定，部分能力仍处于部分实现、未接线库模块或缺失状态。原生会话恢复和重启后自动重放尚未完成。请先了解[当前边界](docs/PROJECT-STATUS.md)。

## 看看它怎么运行

[运行终端演示](docs/EXAMPLES.md)：安装后的 CLI 先执行单个任务，再向两个目标广播，最后在模拟的主目标故障后切换成功。演示使用本地 HTTP 夹具，不需要密钥，也不调用真实模型。

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## 三个用途

| 你想要…… | 使用 | 得到什么 |
| --- | --- | --- |
| 指定代理或模型执行任务 | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | 一份结果和本地运行记录。编程代理需要另行安装和配置。 |
| 比较同一问题的不同回答 | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | 并发执行并分别返回结果，由你判断答案。 |
| 调用失败时尝试配置好的备用目标 | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | 对符合条件的错误按顺序切换，记录每次尝试。这不是会话接力。 |

## 快速开始

**1. 从源码安装。** 需要 stable Rust/Cargo（最低 Rust 1.88）和 C/C++ 构建工具链。CI 覆盖 Linux、macOS 和 Windows 的构建与测试；在 Windows 上请先查看 [MSVC 环境配置与功能边界](docs/WINDOWS.md)，目前不声明完整的 Windows 全功能等价支持。

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

预期版本为 `vyane 0.1.0`。二进制文件位于当前仓库内，不会覆盖 PATH 中已有的 `vyane`。请保留这个终端会话。

**2. 不用密钥，先得到一个结果。** 内置示例只预览路由，不发送模型请求。

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

检查是否出现 `offline` 配置，以及 JSON 中的 `"selection_key": "offline"`。示例地址故意无效，不要向它派发任务。

**3. 接入自己的目标。** 按[服务商配置说明](docs/QUICKSTART.md#configure-a-real-target)完成设置，再试[三个示例](docs/EXAMPLES.md)。模型访问权限和凭据由你提供，真实调用可能产生服务商费用。离线预览不验证真实服务是否可用。

## 现在能做什么

### 已接线 CLI 与活跃运行时

| CLI 与已接线运行时中可用的能力 | 边界 |
| --- | --- |
| 单目标执行、多目标广播、显式故障切换和流式输出（`dispatch`、`broadcast`、`--stream`） | 直接 HTTP 调用返回模型文本，不会自动附加本地文件，也不提供终端工具。内核重试与活性监管控制（`Dispatcher::dispatch_with_options`）以及服务层调用方自派发排除/重试分类辅助均为显式启用的 Rust API，不改变默认 CLI 派发行为。 |
| Claude Code 和 Codex CLI 适配器及防批处理垫片（BatBadBut）启动 | 通过 CLI 子进程接入，未接入 Codex App Server RPC 或直接的 Claude Agent SDK。适配器探测与启动统一经由 `vyane_core::binaries`（在 Windows 上校验可启动的 `PATHEXT` 扩展名、拦截脚本宿主与隐式当前目录命中、解包纯转发 `.cmd`/`.bat` 垫片，并在启动前拒绝不安全的批处理调用）。你需自行提供 CLI 和访问权限；沙箱由所选代理执行。 |
| 按配置路由、本地运行历史、账本归档与单价出处视图 | `route`、`check`、`history`（支持 `--stats`、`--outcomes`、`--include-archives`、`--provenance`）、`archive`（按月轮转为 `.jsonl.gz`）、`export`、`clean` 和 `feedback`。路由依据配置选择目标，不保证答案质量；`--provenance` 为只读出处视图，不修改已保存的 `cost_usd`。 |
| Windows 进程树隔离、`localipc` 守护进程停机与 `securefile` 权限 | 在 Windows 上，harness 子进程与 `vyane goal verify`（`cmd:` 验收项）运行在 `JobObject` 进程树中（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`），并使用大小写不敏感清洗的 `EnvPolicy`；`vyane task` 使用 Windows PID 出生指纹识别与单句柄精确终止；`vyane daemon start`/`stop` 通过带鉴权的本地回环数据报 IPC（`vyane_core::localipc`）优雅停机并带出生指纹兜底；会话存储（`FsSessionStore`）、守护进程控制文件及 SQLite 存储（`vyane-task`、`vyane-message`、`vyane-agent`、`vyane-goal`）均通过 `vyane_core::securefile` 执行私有 DACL 与符号链接/联接点不跟随校验。仍不声明完整的 Windows 全功能等价（例如 Linux 固定目录描述符与 Bubblewrap 原生沙箱），详见 [Windows 边界说明](docs/WINDOWS.md)。 |
| CLI、REST、MCP 与本地工作流、目标和信箱入口 | `vyane serve`（Bearer 鉴权回环 REST）、`vyane mcp`（13 个 stdio 工具）与 `vyane mcp-smoke`、`vyane daemon`、`vyane workflow`、`vyane goal`、`vyane a2a`（本地 SQLite 信箱）、`vyane presence`、`vyane waiting`、`vyane liveness sandbox-orphans` 以及 `vyane acp`（固定回声 stdio 桩）。各入口覆盖的子集不同，见 [CLI 指南](docs/CLI-GUIDE.md)。 |

### 显式构造适配器与未接线底座库模块

以下能力已合入、编译并在 18 个 crate 的 Rust 工作区中通过单元测试，但**不是**开箱即用的 CLI 命令，也不进入自动路由池：

| Crate / 模块 | 底座库能力与接线边界 |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | 需由调用方显式构造的 CLI 适配器：`GrokBuildHarness`（含 Windows 原生临时私有提示词文件传输，要求位于 git 工作树之外，`Write`/`Full` 附带 `--always-approve`，`ReadOnly` 在启动前拒绝）、`CursorCliHarness`、`KimiCodeHarness`、`OpencodeHarness`、`CodebuddyHarness`、`AgyHarness`（仅支持 Linux Bubblewrap 只读视图）和 `GenericCliHarness`。不进入默认 CLI 配置、`route`、`auto` 派发、故障切换和广播池。 |
| `vyane-router::{dag, decompose}` | Kahn 拓扑依赖分层规划、任务分解 JSON 解析与合并提示词构造。当前仍为未接线库模块，`vyane route`、工作流和 CLI 均不调用。 |
| `vyane-ledger::{audit, directory_lock}` | 按 owner 隔离、禁止跟随符号链接的 JSONL 审计日志库（覆盖派发、安全扫描与设备事件）及基于 `fs4` 的本地工作树写锁。当前仍为未接线库模块，CLI、守护进程和 `JsonlLedger` 均不调用。 |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | 本地额度采样与 API 等值美元窗口估算账本、订阅费按窗口分摊器以及连续刷新失败追踪器。当前仍为未接线库模块，`vyane quota-snapshot`、路由、成本统计和 CLI 均不调用。 |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | 基于 SHA-256 乐观并发的 TOML Profile 原子读写器（含 `.bak-*` 备份与 `securefile` 原子发布）、四层激活计划器、初始配置模板生成器、线性时间提示词/凭据扫描脱敏器与 fail-closed JSON 策略规则引擎（`ceiling ∩ role`）。当前仍为未接线库模块，`vyane-service` 和 CLI 均不调用。 |

常驻执行、持久化工作流和本地目标管理仍在演进。原生运行每次都是新运行，没有会话连续性；原生审批恢复、会话恢复和重启后自动重放仍未完成。owner 字段和回环地址认证不能隔离恶意的同用户或多用户访问。使用这些能力构建应用前，请阅读[状态与限制](docs/PROJECT-STATUS.md)。

## 深入了解

- [公开文档站](https://docs.zleo.ai/vyane/open-source) · [架构与目标模型](docs/ARCHITECTURE.md) · [配置参考](profiles.example.toml) · [CLI、REST 和 MCP 指南](docs/CLI-GUIDE.md)
- [Windows 构建与边界](docs/WINDOWS.md) · [能力矩阵与可复现证据](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [路线图](docs/ROADMAP.md)
- [更新日志](docs/CHANGELOG.md) · [版本与发布规范](docs/RELEASING.md)

<details>
<summary>证据快照</summary>

[公开能力矩阵](docs/parity/ORIGINAL-VYANE-PARITY.md)记录当前状态。矩阵按 8 个域追踪 53 个能力项：7 个 implemented、25 个 partial、10 个 missing、9 个刻意不同或待决策、2 个 planned。implemented 表示已实现，partial 表示部分实现，missing 表示缺失，planned 表示已规划。[脱敏清单](docs/parity/fixtures/v1/manifest.json)包含 5 个套件、44 个用例：30 个经规范化后匹配，14 个仍有未解决差异。这些有限范围的检查不能换算成整个系统的等价百分比。

</details>

这是原有私有 Python Vyane 系统部分能力的公开 Rust 实现，不能直接替换原系统。命令、配置、已保存的会话和工作流都需要分别核对迁移方式。没有明确迁移方案时，不要共享状态目录。公开贡献不需要访问私有源码。

## 贡献与求助

可以先试一个示例、报告可复现的问题、改进翻译，或补齐已记录的能力缺口。先查看 [Issues](https://github.com/zleo-ai/vyane-rs/issues) 和[进行中的 PR](https://github.com/zleo-ai/vyane-rs/pulls)，再阅读 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [AGENTS.md](AGENTS.md)。报告中请注明源码版本并提供脱敏输出，不要附上密钥、私密提示词或个人路径。安全漏洞请按 [SECURITY.md](SECURITY.md) 披露。

## 许可证

可任选 [MIT](LICENSE-MIT) 或 [Apache-2.0](LICENSE-APACHE)。贡献采用相同条款。

---

源码基线：`a409e89` · 工作区版本：`0.1.0`（18 个 crate，MSRV Rust 1.88） · 更新：2026-11-29。英文版为权威来源；本版为机器辅助翻译，尚待母语人工审校，详见[翻译覆盖与审校状态](docs/TRANSLATING.md)。路线图里程碑不等于已发布版本。
