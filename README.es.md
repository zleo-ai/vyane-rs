![Vyane — Motor de enrutamiento multimodelo de código abierto](assets/readme-hero.webp)

# Vyane

**Ejecuta agentes de programación y API de modelos desde una sola CLI en Rust.**

[English](README.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md) · [한국어](README.ko.md) · [Español](README.es.md) · [Français](README.fr.md) · [Deutsch](README.de.md) · [Português (Brasil)](README.pt-BR.md)

Para desarrolladores que utilizan varios agentes de programación o proveedores de modelos: asigna nombres a tus destinos, envía una tarea a uno o varios y conserva juntos los resultados y el historial de intentos. Usa Claude Code o Codex CLI para programar, o llama directamente a una API de modelos para obtener texto.

> **Desarrollo inicial.** Instalación solo desde el código fuente en un workspace de 18 crates en Rust (`0.1.0`, MSRV Rust 1.88, MIT OR Apache-2.0); las API son inestables y algunas capacidades siguen siendo parciales, módulos de biblioteca sin conectar o ausentes. La reanudación de sesiones nativas y la repetición automática tras un reinicio no están terminadas. Consulta los [límites actuales](docs/PROJECT-STATUS.md).

## Mira cómo funciona

[Ejecuta la demostración de terminal](docs/EXAMPLES.md): la CLI instalada ejecuta una tarea, la envía a dos destinos en paralelo y se recupera de un fallo programado del destino principal. Utiliza respuestas HTTP de prueba locales, no necesita claves y no llama a modelos reales.

```text
Local HTTP fixtures only; no live model calls.
dispatch: fixture: chat-model; recorded attempts=1
broadcast: 2 separate successful results (chat-model, review-model)
failover: fixture: review-model; recorded attempts=2
```

## Tres formas de usarlo

| Si quieres… | Usa | Obtienes |
| --- | --- | --- |
| Ejecutar una tarea con un agente o modelo elegido | [`dispatch --target chat`](docs/EXAMPLES.md#one-task-one-target) | Un resultado y un registro local. Los adaptadores de agentes requieren instalación y configuración por separado. |
| Comparar respuestas al mismo prompt | [`broadcast --targets chat,review`](docs/EXAMPLES.md#one-prompt-several-targets) | Ejecuciones simultáneas con resultados separados; tú evalúas las respuestas. |
| Probar un respaldo configurado cuando falla una llamada | [`dispatch --target resilient`](docs/EXAMPLES.md#an-explicit-backup) | Una cadena ordenada de destinos alternativos para errores elegibles, con cada intento registrado. No transfiere la sesión. |

## Inicio rápido

**1. Instala desde el código fuente.** Necesitas Rust/Cargo estable (Rust 1.88 como mínimo) y herramientas de compilación C/C++. La CI comprueba compilaciones y pruebas en Linux, macOS y Windows. En Windows, sigue la [configuración de MSVC y los límites de funciones](docs/WINDOWS.md); no se declara paridad completa en Windows.

```sh
git clone https://github.com/zleo-ai/vyane-rs.git
cd vyane-rs
cargo install --locked --path crates/vyane-cli --root ./target/install
VYANE="$PWD/target/install/bin/vyane"
"$VYANE" --version
```

Versión esperada: `vyane 0.1.0`. El binario permanece dentro de esta copia del repositorio, sin reemplazar otro `vyane` en tu PATH. Mantén abierta esta shell.

**2. Obtén un primer resultado sin claves.** El ejemplo incluido solo previsualiza el enrutamiento; no envía solicitudes a modelos.

```sh
"$VYANE" --config docs/examples/offline.toml check
"$VYANE" --config docs/examples/offline.toml route "Explain this function" --json
```

Busca el perfil `offline` y `"selection_key": "offline"` en el JSON. El endpoint es inválido a propósito; no le envíes tareas.

**3. Conecta tu propio destino.** Sigue la [configuración del proveedor](docs/QUICKSTART.md#configure-a-real-target) y prueba los [tres ejemplos](docs/EXAMPLES.md). Debes aportar acceso al modelo y credenciales; las llamadas reales pueden generar cargos del proveedor. La vista previa sin conexión no valida un proveedor real.

## Qué funciona hoy

### CLI conectada y tiempo de ejecución activo

| Disponible en la CLI y el tiempo de ejecución conectado | Límite |
| --- | --- |
| Ejecución individual, envío paralelo, conmutación explícita y streaming (`dispatch`, `broadcast`, `--stream`) | HTTP directo devuelve texto del modelo; no adjunta archivos locales ni proporciona herramientas de shell. Los controles opcionales de reintento/supervisión del kernel (`Dispatcher::dispatch_with_options`) y los ayudantes de exclusión de invocador/clasificación de reintentos del servicio son API de Rust opt-in que no alteran la ejecución CLI predeterminada. |
| Adaptadores de Claude Code y Codex CLI con lanzamiento protegido contra BatBadBut | Subprocesos CLI, sin Codex App Server RPC ni integración directa de Claude Agent SDK. La detección y el lanzamiento delegan en `vyane_core::binaries` (valida extensiones ejecutables `PATHEXT` en Windows, bloquea hosts de scripts y búsquedas implícitas en el directorio actual, desenvuelve shims de reenvío `.cmd`/`.bat` puros y rechaza lanzamientos por lotes inseguros). Tú aportas la CLI y el acceso; el adaptador aplica su sandbox. |
| Enrutamiento por perfiles, historial local, archivo del registro y procedencia de tarifas | `route`, `check`, `history` (`--stats`, `--outcomes`, `--include-archives`, `--provenance`), `archive` (rotación mensual `.jsonl.gz`), `export`, `clean` y `feedback`. El enrutamiento sigue tu configuración y no garantiza la calidad de las respuestas; `--provenance` es de solo lectura y no cambia el `cost_usd` guardado. |
| Contención de árbol de procesos en Windows, detención del demonio con `localipc` y permisos `securefile` | En Windows, los subprocesos de adaptadores y `vyane goal verify` (criterios `cmd:`) se ejecutan dentro de árboles `JobObject` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`) con `EnvPolicy` depurada sin distinción de mayúsculas/minúsculas; `vyane task` usa identidad por huella de nacimiento del PID y terminación exacta con un solo identificador; `vyane daemon start`/`stop` utiliza datagramas loopback autenticados (`vyane_core::localipc`) con respaldo por huella de nacimiento; las sesiones (`FsSessionStore`), los archivos de control del demonio y los almacenes SQLite (`vyane-task`, `vyane-message`, `vyane-agent`, `vyane-goal`) aplican DACL privados y comprobaciones no-follow contra enlaces simbólicos/uniones mediante `vyane_core::securefile`. No se declara paridad total en Windows (como directorios fijados en Linux o sandbox nativo Bubblewrap); consulta los [límites de Windows](docs/WINDOWS.md). |
| Entradas CLI, REST, MCP y flujos, objetivos y buzón locales | `vyane serve` (REST loopback con autenticación Bearer), `vyane mcp` (12 herramientas stdio) y `vyane mcp-smoke`, `vyane daemon`, `vyane workflow`, `vyane goal`, `vyane a2a` (buzón SQLite local), `vyane presence`, `vyane waiting`, `vyane liveness sandbox-orphans` y `vyane acp` (stub stdio con respuesta fija). Cada entrada expone un subconjunto distinto; consulta la [guía de CLI](docs/CLI-GUIDE.md). |

### Adaptadores explícitos y módulos de biblioteca sin conectar

Las siguientes capacidades están integradas, compiladas y probadas con pruebas unitarias dentro del workspace de 18 crates en Rust, pero **no** son comandos CLI listos para usar ni forman parte de los grupos de enrutamiento automático:

| Crate / módulo | Capacidad de biblioteca y límite de conexión |
| --- | --- |
| `vyane-harness` + `vyane-service::AssemblerFactory::make_explicit` | Adaptadores CLI explícitos construidos por el llamador: `GrokBuildHarness` (incluye transporte nativo en Windows por archivo temporal privado UTF-8 LF fuera de árboles de trabajo git, `--always-approve` para `Write`/`Full` y rechazo previo de `ReadOnly`), `CursorCliHarness`, `KimiCodeHarness`, `OpencodeHarness`, `CodebuddyHarness`, `AgyHarness` (solo vista de solo lectura con Bubblewrap en Linux) y `GenericCliHarness`. Excluidos de perfiles CLI predeterminados, `route`, `auto`, failover y broadcast. |
| `vyane-router::{dag, decompose}` | Planificador topológico de ondas de dependencia (Kahn), analizador JSON de descomposición de tareas y constructor de prompts de fusión. Solo biblioteca sin conectar; no es llamado por `vyane route`, flujos de trabajo ni la CLI. |
| `vyane-ledger::{audit, directory_lock}` | Registrador de auditoría JSONL aislado por propietario con apertura no-follow (eventos de ejecución, escaneo de seguridad y dispositivo) y bloqueo de escritura `fs4` por checkout. Solo biblioteca sin conectar; no es llamado por la CLI, el demonio ni `JsonlLedger`. |
| `vyane-quota::{quota_equiv, subscription_fee, refresh_failures}` | Muestras locales de cuota y estimador de ventana equivalente en USD de API, prorrateo de tarifas de suscripción y rastreador de fallos consecutivos de actualización. Solo biblioteca sin conectar; no es llamado por `vyane quota-snapshot`, enrutamiento, costes ni la CLI. |
| `vyane-config::{profile_writer, profile_activation, init_template, security, policy}` | Escritor atómico de perfiles TOML con concurrencia optimista SHA-256 (copias `.bak-*` y publicación atómica con `securefile`), planificador de activación en cuatro capas, plantilla inicial de configuración, escáner lineal de prompts/secretos con redacción y motor de reglas de política JSON fail-closed (`ceiling ∩ role`). Solo biblioteca sin conectar; no está conectado a `vyane-service` ni a la CLI. |

La ejecución residente, los flujos persistentes y los objetivos locales siguen evolucionando. Las ejecuciones nativas empiezan de cero y no tienen sesión; siguen pendientes la reanudación de aprobaciones y sesiones nativas y la repetición automática tras un reinicio. Los campos de propietario y la autenticación de loopback no aíslan accesos hostiles del mismo usuario ni de varios usuarios. Consulta el [estado y las limitaciones](docs/PROJECT-STATUS.md) antes de desarrollar sobre estas funciones.

## Más información

- [Sitio de documentación](https://docs.zleo.ai/vyane/open-source) · [Arquitectura y modelo de destinos](docs/ARCHITECTURE.md) · [Referencia de configuración](profiles.example.toml) · [Guía de CLI, REST y MCP](docs/CLI-GUIDE.md)
- [Compilación y límites en Windows](docs/WINDOWS.md) · [Matriz de capacidades y evidencia reproducible](docs/PROJECT-STATUS.md#relationship-to-python-vyane) · [Hoja de ruta](docs/ROADMAP.md)
- [Registro de cambios](docs/CHANGELOG.md) · [Política de versiones y publicaciones](docs/RELEASING.md)

<details>
<summary>Resumen de la evidencia</summary>

La [matriz pública de capacidades](docs/parity/ORIGINAL-VYANE-PARITY.md) sigue 53 capacidades en 8 áreas: 7 implementadas, 25 parciales, 10 ausentes, 9 deliberadamente diferentes o pendientes de decisión y 2 planificadas. El [manifiesto sin datos sensibles](docs/parity/fixtures/v1/manifest.json) contiene 44 casos en 5 conjuntos: 30 coincidencias tras normalización y 14 diferencias abiertas. Estas comprobaciones acotadas no son un porcentaje de paridad de todo el sistema.

</details>

Esta es la implementación pública en Rust de capacidades del sistema privado original Python Vyane. No es un reemplazo directo: hay que comprobar por separado la migración de comandos, configuración, sesiones guardadas y flujos. No compartas directorios de estado sin un procedimiento de migración documentado. Los colaboradores públicos no necesitan el código privado.

## Contribuye y pide ayuda

Prueba un ejemplo, informa de un problema reproducible, mejora una traducción o aborda una carencia documentada. Revisa [Issues](https://github.com/zleo-ai/vyane-rs/issues) y los [PR abiertos](https://github.com/zleo-ai/vyane-rs/pulls), y lee [CONTRIBUTING.md](CONTRIBUTING.md) y [AGENTS.md](AGENTS.md). Incluye una revisión del código y una salida sin datos sensibles; omite claves, prompts privados y rutas personales. Notifica vulnerabilidades mediante [SECURITY.md](SECURITY.md).

## Licencia

[MIT](LICENSE-MIT) o [Apache-2.0](LICENSE-APACHE), a tu elección. Las contribuciones tienen las mismas condiciones.

---

Base del código: `a409e89` · Workspace: `0.1.0` (18 crates, MSRV Rust 1.88) · Actualizado: 2026-11-29. El inglés es la fuente de referencia; esta traducción asistida por máquina está pendiente de revisión humana por hablantes nativos. Consulta la [cobertura y el estado de las traducciones](docs/TRANSLATING.md). Los hitos de la hoja de ruta no son versiones publicadas.
