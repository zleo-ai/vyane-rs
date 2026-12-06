![Vyane — Open-Source-Multi-Modell-Routing-Engine](assets/readme-hero.webp)

# Vyane

**Coding-Agenten und Modell-APIs über eine einzige Rust-CLI ausführen.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

Für Entwickler, die mehrere Coding-Agenten oder Modellanbieter nutzen: Gib deinen Zielen Namen, sende eine Aufgabe an eines oder mehrere davon und bewahre Ergebnisse und Versuchshistorie gemeinsam auf. Nutze Claude Code oder Codex CLI für Programmieraufgaben oder rufe eine Modell-API direkt für Textantworten auf.

> **Frühe Entwicklung.** Installation nur aus dem Quellcode über einen Rust-Workspace mit 18 Crates (`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0); die APIs sind instabil und einige Funktionen sind noch teilweise umgesetzt, unverdrahtete Bibliotheksmodule oder fehlen. Die Fortsetzung nativer Sitzungen und die automatische Wiederholung nach einem Neustart sind noch nicht fertig. Beachte die [aktuellen Grenzen](docs/PROJECT-STATUS.md).

## In Aktion ansehen

[Terminal-Demo ausführen](docs/EXAMPLES.md): Die installierte CLI führt eine Aufgabe aus, sendet sie parallel an zwei Ziele und wechselt nach einem gezielt ausgelösten Fehler des primären Ziels erfolgreich zum Ersatzziel. Die Demo nutzt lokale HTTP-Testantworten, benötigt keine Schlüssel und ruft keine echten Modelle auf.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## Drei Einsatzmöglichkeiten

| Wenn du … möchtest | Befehl | Ergebnis |
| --- | --- | --- |
| Eine Aufgabe mit einem gewählten Agenten oder Modell ausführen | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | Ein Ergebnis und ein lokaler Laufdatensatz. Coding-Harnesses müssen separat installiert und eingerichtet werden. |
| Antworten auf denselben Prompt vergleichen | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | Gleichzeitige Ausführungen mit getrennten Ergebnissen; du bewertest die Antworten. |
| Nach einem fehlgeschlagenen Aufruf ein konfiguriertes Ersatzziel versuchen | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | Eine geordnete Failover-Kette für dafür vorgesehene Fehler; jeder Versuch wird erfasst. Das ist keine Sitzungsübergabe. |

## Schnellstart

**1. Aus dem Quellcode installieren.** Erforderlich sind stabiles Rust/Cargo (mindestens Rust 1.88) und eine C/C++-Build-Toolchain. Die CI prüft Builds und Tests unter Linux, macOS und Windows. Unter Windows folge der [MSVC-Einrichtung und den Funktionsgrenzen](docs/WINDOWS.md); vollständige Windows-Funktionsparität wird nicht zugesichert.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

Erwartete Version: `vyane 0.1.0`. Die Binärdatei bleibt in dieser Repository-Kopie und ersetzt kein vorhandenes `vyane` im PATH. Lass diese Shell geöffnet.

**2. Ein erstes Ergebnis ohne Schlüssel erhalten.** Das mitgelieferte Beispiel zeigt nur eine Routing-Vorschau; es sendet keine Modellanfrage.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

Achte auf das Profil `offline` und `"selection_key": "offline"` im JSON. Der Endpunkt ist absichtlich ungültig; sende keine Aufgaben dorthin.

**3. Eigenes Ziel verbinden.** Folge der [Anbietereinrichtung](docs/QUICKSTART.md#configure-a-real-target) und probiere die [drei Beispiele](docs/EXAMPLES.md). Modellzugang und Zugangsdaten stellst du selbst bereit; echte Aufrufe können Kosten beim Anbieter verursachen. Die Offline-Vorschau prüft keinen echten Anbieter.

## Was heute funktioniert

### Verdrahtete CLI und aktive Laufzeit

| In der CLI und verdrahteten Laufzeit verfügbar | Grenze |
| --- | --- |
| Einzelausführung, parallele Verteilung, explizites Failover und Streaming (`dispatch`, `broadcast`, `--stream`) | Direktes HTTP liefert Modelltext; es hängt keine lokalen Dateien an und stellt keine Shell-Werkzeuge bereit. Optionale Kernel-Retry-/Supervisionssteuerungen (`Dispatcher::dispatch_with_options`) und Service-Helfer für Caller-Ausschluss/Retry-Klassifikation sind Opt-in-Rust-APIs und verändern den Standard-CLI-Dispatch nicht. |
| Adapter für Claude Code und Codex CLI mit BatBadBut-sicherem Start | CLI-Unterprozesse, keine Codex-App-Server-RPC-Integration und keine direkte Claude-Agent-SDK-Integration. Suche und Start delegieren an `vyane_core::binaries` (prüft ausführbare Windows-`PATHEXT`-Dateien, blockiert Skript-Hosts und implizite CWD-Treffer, entpackt reine Weiterleitungs-`.cmd`/`.bat`-Shims und lehnt unsichere Batch-Aufrufe ab). CLI und Zugang stellst du selbst bereit; der Harness setzt seine Sandbox durch. |
| Profilbasiertes Routing, lokale Laufhistorie, Ledger-Archive und Preis-Herkunft | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive` (monatliche `.jsonl.gz`-Rotation), `export`, `clean` und `feedback`. Routing folgt deiner Konfiguration und garantiert keine Antwortqualität; `--provenance` ist schreibgeschützt und ändert gespeicherte `cost_usd` nicht. |
| Windows-Prozessbaum-Eindämmung, `localipc`-Daemon-Stopp und `securefile`-Berechtigungen | Unter Windows laufen Harness-Starts und `vyane goal verify` (`cmd:`-Kriterien) in `JobObject`-Prozessbäumen (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) mit groß-/kleinschreibungsunabhängig bereinigter `EnvPolicy`; `vyane task` nutzt Windows-PID-Geburtsfingerabdruck und exaktes Beenden über ein einzelnes Handle; `vyane daemon start`/`stop` nutzt authentifiziertes Loopback-Datagramm-IPC (`vyane_core::localipc`) mit Geburtsfingerabdruck-Fallback; Sitzungsdateien (`FsSessionStore`), Daemon-Steuerdateien und SQLite-Stores (`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`) erzwingen private DACLs sowie Symlink-/Junction-No-Follow-Prüfungen über `vyane_core::securefile`. Vollständige Windows-Parität (z. B. Linux-Pinned-Workdirs und natives Bubblewrap-Sandboxing) wird nicht zugesichert; siehe [Windows-Grenzen](docs/WINDOWS.md). |
| CLI-, REST-, MCP- sowie lokale Workflow-, Ziel- und Postfach-Einstiegspunkte | `vyane serve` (Bearer-authentifiziertes Loopback-REST), `vyane mcp` (13 Stdio-Werkzeuge) und `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (lokales SQLite-Postfach), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans` und `vyane acp` (fest verdrahteter Stdio-Stub). Jeder Einstiegspunkt stellt eine andere Teilmenge bereit; siehe [CLI-Handbuch](docs/CLI-GUIDE.md). |

### Explizite Adapter und unverdrahtete Bibliotheksmodule

Die folgenden Fähigkeiten sind im Rust-Workspace mit 18 Crates zusammengeführt, kompiliert und mit Unit-Tests geprüft, aber **keine** sofort nutzbaren CLI-Befehle oder automatischen Routing-Pools:

| Crate / Modul | Bibliotheksfunktion und Verdrahtungsgrenze |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | Vom Aufrufer explizit konstruierte CLI-Adapter: `GrokBuildHarness` (inklusive nativem Windows-Transport über private temporäre UTF-8-LF-Prompt-Dateien außerhalb von Git-Arbeitsbäumen, `--always-approve` für `Write`/`Full` und Ablehnung von `ReadOnly` vor dem Start), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness` (nur Linux-Bubblewrap-Nur-Lese-Ansicht) und `GenericCliHarness`. Ausgeschlossen aus Standard-CLI-Profilen, `route`, `auto`-Dispatch, Failover und Broadcast-Pools. |
| `vyane-router::{dag, decompose}` | Topologischer Abhängigkeitswellen-Planer (Kahn), JSON-Parser für Aufgabenzerlegung und Merge-Prompt-Builder. Nur unverdrahtete Bibliothek; nicht von `vyane route`, Workflows oder der CLI aufgerufen. |
| `vyane-ledger::{audit, directory_lock}` | Eigentümergetrennter No-Follow-JSONL-Audit-Logger (Dispatch-, Sicherheitsscan- und Geräteereignisse) sowie `fs4`-Checkout-Schreibsperre. Nur unverdrahtete Bibliothek; nicht von CLI, Daemon oder `JsonlLedger` aufgerufen. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | Lokale Kontingentstichproben und API-Äquivalent-USD-Fensterschätzung, zeitanteilige Abo-Gebührenverteilung und Verfolgung aufeinanderfolgender Aktualisierungsfehler. Nur unverdrahtete Bibliothek; nicht von `vyane quota-snapshot`, Routing, Kosten oder der CLI aufgerufen. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | Atomarer TOML-Profilschreiber mit SHA-256-optimistischer Nebenläufigkeit (`.bak-*`-Sicherungen und atomare Veröffentlichung über `securefile`), Vier-Schichten-Aktivierungsplaner, Starter-Konfigurationsvorlage, linearer Prompt-/Geheimnis-Scanner mit Redaktion und Fail-Closed-JSON-Policy-Regel-Engine (`ceiling ∩ role`). Nur unverdrahtete Bibliothek; nicht in `vyane-service` oder die CLI eingebunden. |

Residente Ausführung, persistente Workflows und lokale Ziele werden weiterentwickelt. Native Läufe beginnen jeweils neu und haben keine Sitzung; die Fortsetzung nativer Freigaben und Sitzungen sowie die automatische Wiederholung nach einem Neustart sind noch offen. Eigentümerfelder und Loopback-Authentifizierung isolieren keine böswilligen Zugriffe desselben oder mehrerer Benutzer. Lies [Status und Einschränkungen](docs/PROJECT-STATUS.md), bevor du auf diesen Funktionen aufbaust.

## Weiterführende Informationen

- [Dokumentationswebsite](https://docs.zleo.ai/vyane/open-source) · [Architektur und Zielmodell](docs/ARCHITECTURE.md) · [Konfigurationsreferenz](profiles.example.toml) · [CLI-, REST- und MCP-Handbuch](docs/CLI-GUIDE.md)
- [Windows-Build und Grenzen](docs/WINDOWS.md) · [Funktionsmatrix und reproduzierbare Nachweise](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [Roadmap](docs/ROADMAP.md)
- [Änderungsprotokoll](docs/CHANGELOG.md) · [Versions- und Veröffentlichungsrichtlinien](docs/RELEASING.md)

<details>
<summary>Stand der Nachweise</summary>

Die [öffentliche Funktionsmatrix](docs/parity/ORIGINAL-VYANE-PARITY.md) erfasst 53 Funktionen in 8 Bereichen: 7 implementiert, 25 teilweise implementiert, 10 fehlend, 9 bewusst abweichend oder noch zu entscheiden und 2 geplant. Das [bereinigte Manifest](docs/parity/fixtures/v1/manifest.json) enthält 44 Fälle in 5 Testsuiten: 30 Übereinstimmungen nach Normalisierung und 14 offene Unterschiede. Diese begrenzten Prüfungen sind keine prozentuale Paritätsangabe für das Gesamtsystem.

</details>

Dies ist die öffentliche Rust-Implementierung von Funktionen des ursprünglichen privaten Python-Vyane-Systems. Sie ist kein direkt austauschbarer Ersatz: Befehle, Konfiguration, gespeicherte Sitzungen und Workflows erfordern jeweils eigene Migrationsprüfungen. Nutze Zustandsverzeichnisse nicht gemeinsam, solange kein dokumentierter Migrationsweg vorliegt. Öffentliche Mitwirkende benötigen keinen Zugriff auf den privaten Quellcode.

## Mitwirken und Hilfe erhalten

Probiere ein Beispiel, melde ein reproduzierbares Problem, verbessere eine Übersetzung oder schließe eine dokumentierte Funktionslücke. Prüfe [Issues](https://github.com/zleo-ai/vyane-rs/issues) und [offene PRs](https://github.com/zleo-ai/vyane-rs/pulls) und lies [CONTRIBUTING.md](CONTRIBUTING.md) sowie [AGENTS.md](AGENTS.md). Nenne eine Quellcode-Revision und bereinigte Ausgaben; lasse Schlüssel, private Prompts und persönliche Pfade weg. Melde Sicherheitslücken gemäß [SECURITY.md](SECURITY.md).

## Lizenz

Wahlweise [MIT](LICENSE-MIT) oder [Apache-2.0](LICENSE-APACHE). Für Beiträge gelten dieselben Bedingungen.

---

Quellcode-Basis: `a409e89` · Workspace: `0.1.0` (18 Crates, MSRV Rust 1.88) · Aktualisiert: 2026-11-29. Englisch ist maßgeblich; diese maschinell unterstützte Übersetzung wartet auf eine menschliche Prüfung durch Muttersprachler. Siehe [Übersetzungsumfang und Prüfstatus](docs/TRANSLATING.md). Roadmap-Meilensteine sind keine veröffentlichten Releases.
