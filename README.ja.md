![Vyane — オープンソース・マルチモデルルーティングエンジン](assets/readme-hero.webp)

# Vyane

**1 つの Rust CLI からコーディングエージェントとモデル API を実行。**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

複数のコーディングエージェントやモデル提供元を使う開発者向けです。実行先に名前を付け、1 つまたは複数の実行先にタスクを送り、結果と試行履歴をまとめて残せます。コーディングには Claude Code や Codex CLI を使い、テキスト応答にはモデル API を直接呼び出せます。

> **開発初期段階です。** 18 クレートの Rust ワークスペース（`0.1.0`、MSRV Rust 1.88、MIT OR Apache-2.0）からのソースインストールのみで、API は不安定です。一部機能は部分実装、未接続のライブラリモジュール、または未実装のままです。ネイティブセッションの再開と再起動後の自動再実行は未完成です。[現在の制約](docs/PROJECT-STATUS.md)を確認してください。

## 動作を見る

[ターミナルデモを実行](docs/EXAMPLES.md)：インストール済み CLI が単一タスクを実行し、2 つの実行先へ同時送信した後、意図的に発生させた主実行先の障害から復旧します。ローカル HTTP テスト用応答を使うため、キーは不要で、実際のモデルにはアクセスしません。

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## 3 つの使い方

| やりたいこと | コマンド | 得られるもの |
| --- | --- | --- |
| 選んだエージェントやモデルでタスクを実行する | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | 1 つの結果とローカル実行記録。コーディング用ハーネスは別途インストール・設定が必要です。 |
| 同じプロンプトへの回答を比較する | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | 並行実行した個別の結果。回答の評価は利用者が行います。 |
| 呼び出し失敗時に設定済みの代替先を試す | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | 対象となるエラーに対する順序付きフェイルオーバーと各試行の記録。セッションの引き継ぎではありません。 |

## クイックスタート

**1. ソースからインストール。** stable Rust/Cargo（Rust 1.88 以上）と C/C++ ビルドツールが必要です。CI は Linux、macOS、Windows のビルドとテストを検証します。Windows では [MSVC の設定と機能境界](docs/WINDOWS.md)を確認してください。Windows での全機能同等は表明していません。

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

期待される表示は `vyane 0.1.0` です。バイナリはこのチェックアウト内に置かれ、PATH 上の既存の `vyane` は置き換えません。このシェルを開いたままにしてください。

**2. キーなしで最初の結果を得る。** 同梱の例はルーティングのプレビューのみで、モデルへのリクエストを送りません。

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

`offline` プロファイルと JSON 内の `"selection_key": "offline"` を確認してください。エンドポイントは意図的に無効にしてあるため、タスクを送信しないでください。

**3. 自分の実行先を接続。** [プロバイダー設定](docs/QUICKSTART.md#configure-a-real-target)に従い、[3 つの例](docs/EXAMPLES.md)を試してください。モデルへのアクセスと認証情報は各自で用意します。実際の呼び出しには提供元の料金が発生する場合があります。オフラインのプレビューでは実サービスの動作を検証しません。

## 現在使える機能

### CLI 接続済みのアクティブランタイム

| CLI および接続済みランタイムで利用できる機能 | 制約 |
| --- | --- |
| 単一実行、同時送信、明示的フェイルオーバー、ストリーミング（`dispatch`、`broadcast`、`--stream`） | 直接 HTTP はモデルのテキストを返します。ローカルファイルの添付やシェルツールは提供しません。カーネルのリトライ・活性監視制御（`Dispatcher::dispatch_with_options`）やサービス層の呼び出し元除外・リトライ分類補助はオプトインの Rust API であり、既定の CLI 実行動作は変更しません。 |
| Claude Code と Codex CLI のアダプターおよび BatBadBut 対策付き起動 | CLI 子プロセス経由であり、Codex App Server RPC や Claude Agent SDK の直接統合ではありません。探索と起動は `vyane_core::binaries` に委譲されます（Windows で起動可能な `PATHEXT` を検証し、スクリプトホストや暗黙の現在ディレクトリ一致を防ぎ、純転送 `.cmd`/`.bat` シムを直接展開し、危険なバッチ起動を起動前に拒否します）。CLI とアクセス手段は各自で用意し、サンドボックスの適用はハーネスに委ねます。 |
| プロファイルに基づくルーティング、ローカル実行履歴、アーカイブ、単価出典表示 | `route`、`check`、`history`（`--stats`、`--outcomes`、`--include-archives`、`--provenance`）、`archive`（月次 `.jsonl.gz` ローテーション）、`export`、`clean`、`feedback`。設定に従うルーティングであり回答品質は保証しません。`--provenance` は読み取り専用で、保存済みの `cost_usd` は変更しません。 |
| Windows プロセスツリー管理、`localipc` デーモン停止、`securefile` 権限保護 | Windows では、ハーネス起動と `vyane goal verify`（`cmd:` 検証）が `JobObject` プロセスツリー（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`）と大文字小文字非区別の `EnvPolicy` 環境洗浄で実行されます。`vyane task` は Windows PID 起動時刻フィンガープリントと単一ハンドル厳密終了を使います。`vyane daemon start`/`stop` は認証付きループバックデータグラム IPC（`vyane_core::localipc`）による安全停止とフィンガープリント代替終了を行います。セッション保存（`FsSessionStore`）、デーモン制御ファイル、SQLite ストア（`vyane-task`、`vyane-message`、`vyane-agent`、`vyane-goal`）は `vyane_core::securefile` で非公開 DACL とシンボリックリンク/ジャンクション非追跡を強制します。Linux の固定作業ディレクトリ記述子や Bubblewrap ネイティブサンドボックスを含む完全な Windows 同等は表明していません。[Windows の制約](docs/WINDOWS.md)を参照してください。 |
| CLI、REST、MCP とローカルワークフロー・目標・受信箱の入口 | `vyane serve`（Bearer 認証ループバック REST）、`vyane mcp`（12 の stdio ツール）と `vyane mcp-smoke`、`vyane daemon`、`vyane workflow`、`vyane goal`、`vyane a2a`（ローカル SQLite 受信箱）、`vyane presence`、`vyane waiting`、`vyane liveness sandbox-orphans`、`vyane acp`（固定応答 stdio スタブ）。利用できる操作は入口ごとに異なります。[CLI ガイド](docs/CLI-GUIDE.md)を参照してください。 |

### 明示構成アダプターと未接続ライブラリモジュール

以下の機能は 18 クレートの Rust ワークスペースに統合・コンパイル・単体テスト済みですが、**そのまま使える CLI コマンドや自動ルーティングプールではありません**：

| クレート / モジュール | ライブラリ機能と接続境界 |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | 呼び出し側が明示的に構築する CLI アダプター：`GrokBuildHarness`（git 作業ツリー外の非公開一時 UTF-8 LF プロンプト転送、`Write`/`Full` 時の `--always-approve`、`ReadOnly` の起動前拒否を含む Windows ネイティブ対応）、`CursorCliHarness`、`KimiCodeHarness`、`OpencodeHarness`、`CodebuddyHarness`、`AgyHarness`（Linux Bubblewrap 読み取り専用ビュー限定）、`GenericCliHarness`。既定の CLI プロファイル、`route`、`auto` 実行、フェイルオーバー、ブロードキャストプールには含まれません。 |
| `vyane-router::{dag, decompose}` | Kahn 法による依存ウェーブ分割、タスク分解 JSON パーサー、統合プロンプト生成。未接続のライブラリのみで、`vyane route`、ワークフロー、CLI からは呼ばれません。 |
| `vyane-ledger::{audit, directory_lock}` | owner 分離・リンク非追跡の JSONL 監査ログ（実行・セキュリティスキャン・デバイスイベント）と `fs4` チェックアウト書き込みロック。未接続のライブラリのみで、CLI、デーモン、`JsonlLedger` からは呼ばれません。 |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | ローカルクォータ標本と API 相当 USD ウィンドウ推計台帳、サブスクリプション料金の期間按分、連続更新失敗トラッカー。未接続のライブラリのみで、`vyane quota-snapshot`、ルーティング、コスト集計、CLI からは呼ばれません。 |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | SHA-256 楽観的排他制御付き TOML プロファイル原子書き込み（`.bak-*` バックアップと `securefile` 原子置換）、4 層アクティベーション計画、初期設定テンプレート生成、線形時間のプロンプト/秘密情報スキャン・マスク、fail-closed な JSON ポリシールールエンジン（`ceiling ∩ role`）。未接続のライブラリのみで、`vyane-service` や CLI には未接続です。 |

常駐実行、永続ワークフロー、ローカル目標管理は発展途上です。ネイティブ実行は毎回新規でセッションを持ちません。ネイティブの承認・セッション再開と再起動後の自動再実行は未対応です。owner フィールドとループバック認証は、悪意ある同一ユーザーや複数ユーザー間の分離を提供しません。これらを利用する前に[状況と制限](docs/PROJECT-STATUS.md)を確認してください。

## 詳しく知る

- [ドキュメントサイト](https://docs.zleo.ai/vyane/open-source) · [アーキテクチャと実行先モデル](docs/ARCHITECTURE.md) · [設定リファレンス](profiles.example.toml) · [CLI・REST・MCP ガイド](docs/CLI-GUIDE.md)
- [Windows ビルドと制約](docs/WINDOWS.md) · [機能一覧と再現可能な証拠](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [ロードマップ](docs/ROADMAP.md)
- [変更履歴](docs/CHANGELOG.md) · [バージョンとリリース方針](docs/RELEASING.md)

<details>
<summary>検証状況のスナップショット</summary>

[公開機能一覧](docs/parity/ORIGINAL-VYANE-PARITY.md)は 8 分野の 53 機能を追跡しています。実装済み 7、部分実装 25、未実装 10、意図的な差異または判断待ち 9、計画中 2 です。[機密情報を除いたマニフェスト](docs/parity/fixtures/v1/manifest.json)には 5 スイート、44 ケースがあり、正規化後の一致が 30、未解決の差異が 14 あります。限定的な検証であり、システム全体の互換性の割合ではありません。

</details>

非公開の元の Python Vyane システムの機能を Rust で公開実装したものです。そのまま置き換えられるものではなく、コマンド、設定、保存済みセッション、ワークフローを個別に移行確認する必要があります。文書化された移行手順なしで状態ディレクトリを共有しないでください。公開プロジェクトへの貢献に非公開ソースへのアクセスは不要です。

## 貢献と問い合わせ

例を試す、再現可能な不具合を報告する、翻訳を改善する、既知の機能不足を補う、といった貢献を歓迎します。[Issues](https://github.com/zleo-ai/vyane-rs/issues) と[進行中の PR](https://github.com/zleo-ai/vyane-rs/pulls)を確認し、[CONTRIBUTING.md](CONTRIBUTING.md) と [AGENTS.md](AGENTS.md) を読んでください。ソースのリビジョンと機密情報を除いた出力を添え、キー、非公開プロンプト、個人のパスは含めないでください。脆弱性は [SECURITY.md](SECURITY.md) に従って報告してください。

## ライセンス

[MIT](LICENSE-MIT) または [Apache-2.0](LICENSE-APACHE) を選択できます。貢献にも同じ条件が適用されます。

---

ソース基準：`a409e89` · ワークスペース：`0.1.0`（18 クレート、MSRV Rust 1.88） · 更新：2026-11-29。英語版が正本です。本訳は機械支援による草稿で、母語話者による確認待ちです。[翻訳範囲と確認状況](docs/TRANSLATING.md)を参照してください。ロードマップの節目は公開済みリリースを意味しません。
