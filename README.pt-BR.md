![Vyane — Motor de roteamento multimodelo de código aberto](assets/readme-hero.webp)

# Vyane

**Execute agentes de programação e APIs de modelos por uma única CLI em Rust.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

Para desenvolvedores que usam mais de um agente de programação ou provedor de modelos: dê nomes aos destinos, envie uma tarefa para um ou vários deles e mantenha os resultados e o histórico de tentativas juntos. Use Claude Code ou Codex CLI para programar, ou chame uma API de modelos diretamente para obter respostas em texto.

> **Desenvolvimento inicial.** Instalação apenas pelo código-fonte em um workspace Rust de 18 crates (`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0); as APIs são instáveis e algumas capacidades continuam parciais, módulos de biblioteca não conectados ou ausentes. A retomada de sessões nativas e a reexecução automática após reiniciar ainda não estão prontas. Veja os [limites atuais](docs/PROJECT-STATUS.md).

## Veja em funcionamento

[Execute a demonstração no terminal](docs/EXAMPLES.md): a CLI instalada executa uma tarefa, envia para dois destinos em paralelo e se recupera de uma falha programada no destino principal. A demonstração usa respostas HTTP de teste locais, não precisa de chaves e não chama modelos reais.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## Três formas de usar

| Quando você quiser… | Use | O que recebe |
| --- | --- | --- |
| Executar uma tarefa com um agente ou modelo escolhido | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | Um resultado e um registro local. Os adaptadores de agentes precisam de instalação e configuração separadas. |
| Comparar respostas ao mesmo prompt | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | Execuções simultâneas com resultados separados; você avalia as respostas. |
| Tentar um destino reserva configurado quando uma chamada falhar | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | Uma cadeia ordenada de failover para erros elegíveis, com cada tentativa registrada. Isso não transfere a sessão. |

## Início rápido

**1. Instale pelo código-fonte.** É necessário Rust/Cargo estável (no mínimo Rust 1.88) e ferramentas de compilação C/C++. A CI verifica compilações e testes em Linux, macOS e Windows. No Windows, siga a [configuração MSVC e os limites de recursos](docs/WINDOWS.md); não declaramos paridade completa no Windows.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

Versão esperada: `vyane 0.1.0`. O binário fica nesta cópia do repositório, sem substituir outro `vyane` no PATH. Mantenha este shell aberto.

**2. Obtenha um primeiro resultado sem chaves.** O exemplo incluído apenas mostra uma prévia do roteamento; não envia solicitações a modelos.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

Procure o perfil `offline` e `"selection_key": "offline"` no JSON. O endpoint é inválido de propósito; não envie tarefas para ele.

**3. Conecte seu próprio destino.** Siga a [configuração do provedor](docs/QUICKSTART.md#configure-a-real-target) e experimente os [três exemplos](docs/EXAMPLES.md). Você fornece acesso ao modelo e credenciais; chamadas reais podem gerar cobranças do provedor. A prévia offline não valida um provedor real.

## O que funciona hoje

### CLI conectada e runtime ativo

| Disponível na CLI e no runtime conectado | Limite |
| --- | --- |
| Execução individual, envio paralelo, failover explícito e streaming (`dispatch`, `broadcast`, `--stream`) | HTTP direto retorna texto do modelo; não anexa arquivos locais nem fornece ferramentas de shell. Controles opcionais de nova tentativa/supervisão no kernel (`Dispatcher::dispatch_with_options`) e auxiliares de exclusão de chamador/classificação de retry no serviço são APIs Rust opt-in que não alteram o despacho padrão da CLI. |
| Adaptadores para Claude Code e Codex CLI com lançamento protegido contra BatBadBut | Subprocessos CLI, sem Codex App Server RPC nem integração direta com Claude Agent SDK. A detecção e o lançamento delegam para `vyane_core::binaries` (valida executáveis `PATHEXT` no Windows, bloqueia hosts de script e diretório atual implícito, desembrulha shims de encaminhamento `.cmd`/`.bat` puros e recusa lançamentos em lote inseguros). Você fornece a CLI e o acesso; o adaptador aplica seu sandbox. |
| Roteamento por perfis, histórico local, arquivos do ledger e proveniência de preços | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive` (rotação mensal `.jsonl.gz`), `export`, `clean` e `feedback`. O roteamento segue sua configuração e não garante qualidade das respostas; `--provenance` é somente leitura e não altera o `cost_usd` armazenado. |
| Contenção de árvore de processos no Windows, parada do daemon `localipc` e permissões `securefile` | No Windows, processos de adaptadores e `vyane goal verify` (critérios `cmd:`) rodam em árvores `JobObject` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) com `EnvPolicy` higienizada sem distinção de maiúsculas/minúsculas; `vyane task` usa impressão digital de nascimento do PID no Windows e encerramento exato por handle único; `vyane daemon start`/`stop` usa IPC de datagramas loopback autenticado (`vyane_core::localipc`) com fallback por impressão digital; sessões (`FsSessionStore`), arquivos de controle do daemon e bancos SQLite (`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`) aplicam DACLs privados e verificações no-follow contra symlinks/junctions via `vyane_core::securefile`. Não declaramos paridade total no Windows (como diretórios fixados no Linux e sandbox nativo Bubblewrap); veja [limites no Windows](docs/WINDOWS.md). |
| Entradas CLI, REST, MCP e workflows, objetivos e caixa local | `vyane serve` (REST loopback com autenticação Bearer), `vyane mcp` (12 ferramentas stdio) e `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (caixa SQLite local), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans` e `vyane acp` (stub stdio predefinido). Cada entrada expõe um subconjunto diferente; veja o [guia da CLI](docs/CLI-GUIDE.md). |

### Adaptadores explícitos e módulos de biblioteca não conectados

As capacidades a seguir estão integradas, compiladas e testadas com testes unitários no workspace Rust de 18 crates, mas **não** são comandos CLI prontos para uso nem pools de roteamento automático:

| Crate / módulo | Capacidade de biblioteca e limite de conexão |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | Adaptadores CLI explícitos construídos pelo chamador: `GrokBuildHarness` (incluindo transporte nativo no Windows via arquivo temporário privado UTF-8 LF fora de work trees git, `--always-approve` para `Write`/`Full` e recusa prévia de `ReadOnly`), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness` (apenas visualização somente leitura com Bubblewrap no Linux) e `GenericCliHarness`. Excluídos de perfis CLI padrão, `route`, despacho `auto`, failover e pools de broadcast. |
| `vyane-router::{dag, decompose}` | Planejador topológico de ondas de dependência (Kahn), analisador JSON de decomposição de tarefas e construtor de prompt de fusão. Apenas biblioteca não conectada; não chamada por `vyane route`, workflows ou pela CLI. |
| `vyane-ledger::{audit, directory_lock}` | Registrador de auditoria JSONL isolado por proprietário com abertura no-follow (eventos de despacho, varredura de segurança e dispositivo) e trava de escrita `fs4` por checkout. Apenas biblioteca não conectada; não chamada pela CLI, pelo daemon ou pelo `JsonlLedger`. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | Amostras locais de cota e estimador de janela equivalente em USD de API, rateio de taxas de assinatura e rastreador de falhas consecutivas de atualização. Apenas biblioteca não conectada; não chamada por `vyane quota-snapshot`, roteamento, custos ou pela CLI. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | Gravador atômico de perfis TOML com concorrência otimista SHA-256 (backups `.bak-*` e publicação atômica via `securefile`), planejador de ativação em quatro camadas, modelo inicial de configuração, scanner linear de prompts/segredos com redação e motor de regras de política JSON fail-closed (`ceiling ∩ role`). Apenas biblioteca não conectada; não conectada ao `vyane-service` nem à CLI. |

Execução residente, workflows persistentes e objetivos locais continuam em evolução. Execuções nativas começam do zero e não mantêm sessão; a retomada de aprovações e sessões nativas e a reexecução automática após reiniciar continuam pendentes. Campos de proprietário e autenticação de loopback não isolam acessos hostis do mesmo usuário ou de múltiplos usuários. Leia o [estado e as limitações](docs/PROJECT-STATUS.md) antes de desenvolver sobre essas funções.

## Saiba mais

- [Site de documentação](https://docs.zleo.ai/vyane/open-source) · [Arquitetura e modelo de destinos](docs/ARCHITECTURE.md) · [Referência de configuração](profiles.example.toml) · [Guia de CLI, REST e MCP](docs/CLI-GUIDE.md)
- [Compilação e limites no Windows](docs/WINDOWS.md) · [Matriz de capacidades e evidências reproduzíveis](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [Roteiro](docs/ROADMAP.md)
- [Histórico de mudanças](docs/CHANGELOG.md) · [Política de versões e lançamentos](docs/RELEASING.md)

<details>
<summary>Resumo das evidências</summary>

A [matriz pública de capacidades](docs/parity/ORIGINAL-VYANE-PARITY.md) acompanha 53 capacidades em 8 áreas: 7 implementadas, 25 parciais, 10 ausentes, 9 deliberadamente diferentes ou aguardando decisão e 2 planejadas. O [manifesto sem dados sensíveis](docs/parity/fixtures/v1/manifest.json) contém 44 casos em 5 conjuntos: 30 correspondências após normalização e 14 diferenças em aberto. Essas verificações limitadas não representam uma porcentagem de paridade do sistema inteiro.

</details>

Esta é a implementação pública em Rust de capacidades do sistema privado Python Vyane original. Não é uma substituição direta: comandos, configuração, sessões salvas e workflows precisam de verificações individuais de migração. Não compartilhe diretórios de estado sem um procedimento documentado. Colaboradores públicos não precisam acessar o código privado.

## Contribua e peça ajuda

Experimente um exemplo, relate um problema reproduzível, melhore uma tradução ou resolva uma lacuna documentada. Confira as [Issues](https://github.com/zleo-ai/vyane-rs/issues) e os [PRs abertos](https://github.com/zleo-ai/vyane-rs/pulls), depois leia [CONTRIBUTING.md](CONTRIBUTING.md) e [AGENTS.md](AGENTS.md). Inclua a revisão do código e uma saída sem dados sensíveis; omita chaves, prompts privados e caminhos pessoais. Relate vulnerabilidades seguindo [SECURITY.md](SECURITY.md).

## Licença

[MIT](LICENSE-MIT) ou [Apache-2.0](LICENSE-APACHE), à sua escolha. As contribuições seguem os mesmos termos.

---

Base do código: `a409e89` · Workspace: `0.1.0` (18 crates, MSRV Rust 1.88) · Atualizado: 2026-11-29. O inglês é a referência; esta tradução assistida por máquina aguarda revisão humana por falantes nativos. Veja a [cobertura e o estado das traduções](docs/TRANSLATING.md). Marcos do roteiro não são versões publicadas.
