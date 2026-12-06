![Vyane — Moteur de routage multi-modèles open source](assets/readme-hero.webp)

# Vyane

**Exécutez des agents de programmation et des API de modèles avec une seule CLI en Rust.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

Pour les développeurs qui utilisent plusieurs agents de programmation ou fournisseurs de modèles : nommez vos cibles, envoyez une tâche à une ou plusieurs d’entre elles et conservez ensemble les résultats et l’historique des tentatives. Utilisez Claude Code ou Codex CLI pour programmer, ou appelez directement une API de modèles pour obtenir du texte.

> **Développement initial.** Installation depuis les sources uniquement dans un workspace Rust de 18 crates (`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0) ; les API sont instables et certaines capacités restent partielles, sous forme de bibliothèques non raccordées ou absentes. La reprise des sessions natives et la réexécution automatique après redémarrage ne sont pas terminées. Consultez les [limites actuelles](docs/PROJECT-STATUS.md).

## Voir le fonctionnement

[Lancez la démonstration dans le terminal](docs/EXAMPLES.md) : la CLI installée exécute une tâche, l’envoie à deux cibles en parallèle, puis se rétablit après une panne programmée de la cible principale. Elle utilise des réponses HTTP de test locales, sans clé ni appel à un véritable modèle.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## Trois façons de l’utiliser

| Pour… | Utilisez | Résultat |
| --- | --- | --- |
| Exécuter une tâche avec l’agent ou le modèle choisi | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | Un résultat et un enregistrement local. Les adaptateurs d’agents nécessitent une installation et une configuration séparées. |
| Comparer les réponses au même prompt | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | Des exécutions simultanées avec des résultats distincts ; vous évaluez les réponses. |
| Essayer une cible de secours configurée après un échec | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | Une chaîne de secours ordonnée pour les erreurs admissibles, avec chaque tentative enregistrée. Ce n’est pas un transfert de session. |

## Démarrage rapide

**1. Installez depuis les sources.** Rust/Cargo stable (Rust 1.88 minimum) et des outils de compilation C/C++ sont nécessaires. La CI vérifie les compilations et les tests sous Linux, macOS et Windows. Sous Windows, suivez la [configuration MSVC et les limites fonctionnelles](docs/WINDOWS.md) ; la parité complète sous Windows n’est pas revendiquée.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

Version attendue : `vyane 0.1.0`. Le binaire reste dans cette copie du dépôt et ne remplace pas un autre `vyane` dans votre PATH. Gardez ce shell ouvert.

**2. Obtenez un premier résultat sans clé.** L’exemple fourni prévisualise uniquement le routage ; il n’envoie aucune requête à un modèle.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

Repérez le profil `offline` et `"selection_key": "offline"` dans le JSON. L’endpoint est volontairement invalide ; ne lui envoyez pas de tâche.

**3. Connectez votre propre cible.** Suivez la [configuration du fournisseur](docs/QUICKSTART.md#configure-a-real-target), puis essayez les [trois exemples](docs/EXAMPLES.md). Vous fournissez l’accès au modèle et les identifiants ; les appels réels peuvent être facturés par le fournisseur. L’aperçu hors ligne ne valide pas un fournisseur réel.

## Ce qui fonctionne aujourd’hui

### CLI raccordée et moteur actif

| Disponible dans la CLI et le moteur raccordé | Limite |
| --- | --- |
| Exécution individuelle, diffusion parallèle, bascule explicite et streaming (`dispatch`, `broadcast`, `--stream`) | Le HTTP direct renvoie le texte du modèle ; il ne joint pas de fichiers locaux et ne fournit pas d’outils shell. Les contrôles optionnels de nouvelle tentative/supervision du noyau (`Dispatcher::dispatch_with_options`) et les aides d’exclusion de l’appelant/classification de reprise du service sont des API Rust opt-in qui ne modifient pas le comportement CLI par défaut. |
| Adaptateurs Claude Code et Codex CLI avec lancement protégé contre BatBadBut | Sous-processus CLI, sans Codex App Server RPC ni intégration directe de Claude Agent SDK. La détection et le lancement passent par `vyane_core::binaries` (vérifie les exécutables `PATHEXT` sous Windows, bloque les hôtes de scripts et le répertoire courant implicite, déroule les shims de transfert `.cmd`/`.bat` purs et refuse les lancements batch dangereux). Vous fournissez la CLI et l’accès ; l’adaptateur applique son sandbox. |
| Routage par profils, historique local, archives du journal et provenance des tarifs | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive` (rotation mensuelle `.jsonl.gz`), `export`, `clean` et `feedback`. Le routage suit votre configuration et ne garantit pas la qualité des réponses ; `--provenance` est en lecture seule et ne modifie pas le `cost_usd` enregistré. |
| Confinement d’arbre de processus Windows, arrêt du démon `localipc` et permissions `securefile` | Sous Windows, les lancements d’adaptateurs et `vyane goal verify` (critères `cmd:`) s’exécutent dans des arbres `JobObject` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) avec une `EnvPolicy` assainie insensible à la casse ; `vyane task` utilise l’empreinte de naissance du PID Windows et l’arrêt exact par handle unique ; `vyane daemon start`/`stop` utilise des datagrammes loopback authentifiés (`vyane_core::localipc`) avec repli sur l’empreinte de naissance ; les sessions (`FsSessionStore`), fichiers de contrôle du démon et bases SQLite (`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`) appliquent les DACL privés et contrôles no-follow (`vyane_core::securefile`) contre les liens symboliques et jonctions. La parité Windows complète (comme les répertoires épinglés Linux ou le sandbox natif Bubblewrap) n’est pas revendiquée ; voir les [limites Windows](docs/WINDOWS.md). |
| Entrées CLI, REST, MCP et workflows, objectifs et boîte locale | `vyane serve` (REST loopback authentifié par Bearer), `vyane mcp` (13 outils stdio) et `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (boîte SQLite locale), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans` et `vyane acp` (stub stdio prédéfini). Chaque entrée expose un sous-ensemble différent ; voir le [guide CLI](docs/CLI-GUIDE.md). |

### Adaptateurs explicites et modules de bibliothèque non raccordés

Les capacités ci-dessous sont fusionnées, compilées et testées unitairement dans le workspace Rust de 18 crates, mais ne sont **pas** des commandes CLI prêtes à l’emploi ni des pools de routage automatique :

| Crate / module | Capacité de bibliothèque et limite de raccordement |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | Adaptateurs CLI explicites construits par l’appelant : `GrokBuildHarness` (y compris transport natif Windows par fichier temporaire privé UTF-8 LF hors arborescence git, `--always-approve` pour `Write`/`Full` et refus préalable de `ReadOnly`), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness` (vue lecture seule Bubblewrap sous Linux uniquement) et `GenericCliHarness`. Exclus des profils CLI par défaut, de `route`, de `auto`, du failover et du broadcast. |
| `vyane-router::{dag, decompose}` | Planificateur topologique par vagues de dépendances (Kahn), analyseur JSON de décomposition de tâches et générateur de prompt de fusion. Bibliothèque non raccordée uniquement ; non appelée par `vyane route`, les workflows ou la CLI. |
| `vyane-ledger::{audit, directory_lock}` | Journal d’audit JSONL cloisonné par propriétaire avec ouverture no-follow (exécution, analyse de sécurité et événements d’appareil) et verrou d’écriture `fs4` par dépôt extrait. Bibliothèque non raccordée uniquement ; non appelée par la CLI, le démon ou `JsonlLedger`. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | Échantillons locaux de quota et estimateur de fenêtre équivalent USD API, proratisation des frais d’abonnement et suivi des échecs consécutifs d’actualisation. Bibliothèque non raccordée uniquement ; non appelée par `vyane quota-snapshot`, le routage, les coûts ou la CLI. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | Écrivain atomique de profils TOML à concurrence optimiste SHA-256 (sauvegardes `.bak-*` et publication atomique `securefile`), planificateur d’activation en quatre couches, modèle initial de configuration, analyseur linéaire de prompts/secrets avec masquage et moteur de règles de politique JSON fail-closed (`ceiling ∩ role`). Bibliothèque non raccordée uniquement ; non raccordée à `vyane-service` ni à la CLI. |

L’exécution résidente, les workflows persistants et les objectifs locaux évoluent encore. Les exécutions natives repartent de zéro, sans session ; la reprise des approbations et sessions natives ainsi que la réexécution automatique après redémarrage restent à réaliser. Les champs de propriétaire et l’authentification loopback n’isolent pas les accès hostiles d’un même utilisateur ou de plusieurs utilisateurs. Consultez l’[état et les limites](docs/PROJECT-STATUS.md) avant de construire sur ces fonctions.

## Pour approfondir

- [Site de documentation](https://docs.zleo.ai/vyane/open-source) · [Architecture et modèle des cibles](docs/ARCHITECTURE.md) · [Référence de configuration](profiles.example.toml) · [Guide CLI, REST et MCP](docs/CLI-GUIDE.md)
- [Compilation et limites Windows](docs/WINDOWS.md) · [Matrice des capacités et preuves reproductibles](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [Feuille de route](docs/ROADMAP.md)
- [Journal des modifications](docs/CHANGELOG.md) · [Politique de versions et de publication](docs/RELEASING.md)

<details>
<summary>État des preuves</summary>

La [matrice publique des capacités](docs/parity/ORIGINAL-VYANE-PARITY.md) suit 53 capacités dans 8 domaines : 7 implémentées, 25 partielles, 10 absentes, 9 volontairement différentes ou en attente de décision et 2 planifiées. Le [manifeste expurgé](docs/parity/fixtures/v1/manifest.json) contient 44 cas dans 5 suites : 30 correspondances après normalisation et 14 différences ouvertes. Ces vérifications limitées ne représentent pas un pourcentage de parité du système entier.

</details>

Ce dépôt est l’implémentation publique en Rust de capacités du système privé Python Vyane d’origine. Il ne le remplace pas directement : commandes, configuration, sessions enregistrées et workflows nécessitent chacun une vérification de migration. Ne partagez pas les répertoires d’état sans procédure documentée. Les contributeurs publics n’ont pas besoin du code privé.

## Contribuer et demander de l’aide

Essayez un exemple, signalez un problème reproductible, améliorez une traduction ou comblez une lacune documentée. Consultez les [Issues](https://github.com/zleo-ai/vyane-rs/issues) et les [PR ouvertes](https://github.com/zleo-ai/vyane-rs/pulls), puis lisez [CONTRIBUTING.md](CONTRIBUTING.md) et [AGENTS.md](AGENTS.md). Indiquez la révision du code et une sortie expurgée ; omettez les clés, prompts privés et chemins personnels. Signalez les vulnérabilités selon [SECURITY.md](SECURITY.md).

## Licence

[MIT](LICENSE-MIT) ou [Apache-2.0](LICENSE-APACHE), au choix. Les contributions suivent les mêmes conditions.

---

Base du code : `a409e89` · Workspace : `0.1.0` (18 crates, MSRV Rust 1.88) · Mise à jour : 2026-11-29. L’anglais fait foi ; cette traduction assistée par machine attend une relecture humaine par des locuteurs natifs. Voir la [couverture et l’état des traductions](docs/TRANSLATING.md). Les jalons de la feuille de route ne sont pas des versions publiées.
