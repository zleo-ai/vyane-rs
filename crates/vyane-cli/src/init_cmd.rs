//! Non-interactive `vyane init`.
//!
//! Renders a public starter configuration and, unless `--dry-run` is set,
//! publishes it as a private file. An existing symlink is refused. `--force`
//! keeps a private `.bak-*` copy and then replaces the regular file atomically.
//! The command does not probe the network and does not read credentials.

use std::fs::File;
use std::io::{ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde::Serialize;
use vyane_config::{
    ConfigLayers, InitConfigSpec, ProfileWriteError, StarterProvider, render_starter_config_toml,
    write_starter_config,
};
use vyane_core::securefile::{
    OpenFlags, PRIVATE_DIR_MODE, PRIVATE_FILE_MODE, fsync_directory, make_private, make_private_fd,
    open_nofollow,
};
use vyane_core::{AuthStyle, Protocol, SecureFileError};

use crate::cli::InitArgs;

pub const INIT_SCHEMA: &str = "vyane-init.v1";

const MAX_PROVIDER_NAME_LEN: usize = 64;
const MAX_BACKUP_BYTES: u64 = 4 * 1024 * 1024;
const STATUS_DRY_RUN: &str = "dry_run";
const STATUS_WRITTEN: &str = "written";

const INVALID_PROVIDER: &str =
    "invalid --provider; expected openai, anthropic, or <name>=<protocol>";
const UNKNOWN_PRESET: &str =
    "unknown --provider preset; use openai, anthropic, or <name>=<protocol>";
const INVALID_PROTOCOL: &str =
    "invalid --provider protocol; expected openai_chat, openai_responses, or anthropic_messages";
const SYMLINK_REFUSAL: &str = "refusing to write starter config through symlink";
const EXISTS_REFUSAL: &str = "config file already exists; pass --force to back up and overwrite";

type InitResult<T> = std::result::Result<T, String>;

enum ParentPrep {
    Ready,
    Create,
}

enum Existing {
    Fresh,
    Replace(Vec<u8>),
}

struct Published {
    overwritten: bool,
    backup_path: Option<PathBuf>,
}

struct Emit<'a> {
    json: bool,
    status: &'a str,
    path: &'a Path,
    dry_run: bool,
    overwritten: bool,
    backup_path: Option<&'a Path>,
    provider_ids: &'a [String],
    default_profile: Option<&'a str>,
    toml: Option<&'a str>,
}

#[derive(Serialize)]
struct InitReport<'a> {
    schema: &'static str,
    status: &'a str,
    path: String,
    dry_run: bool,
    overwritten: bool,
    backup_path: Option<String>,
    providers: &'a [String],
    default_profile: Option<&'a str>,
    toml: Option<&'a str>,
}

pub fn run(args: InitArgs) -> Result<ExitCode> {
    match execute(args) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(message) => {
            eprintln!("{}", crate::output::format_error_line(&message));
            Ok(ExitCode::from(2))
        }
    }
}

fn execute(args: InitArgs) -> InitResult<()> {
    let providers = resolve_providers(&args.providers)?;
    let default_profile = resolve_profile(args.default_profile.as_deref())?;
    let path = resolve_destination(&args)?;
    let spec = InitConfigSpec {
        providers,
        default_profile,
        include_policy: true,
    };
    let rendered = render_starter_config_toml(&spec);
    rendered_parses(&rendered)?;
    let provider_ids = spec
        .providers
        .iter()
        .map(|provider| provider.id.clone())
        .collect::<Vec<_>>();
    if args.dry_run {
        return emit(Emit {
            json: args.json,
            status: STATUS_DRY_RUN,
            path: &path,
            dry_run: true,
            overwritten: false,
            backup_path: None,
            provider_ids: &provider_ids,
            default_profile: spec.default_profile.as_deref(),
            toml: Some(rendered.as_str()),
        });
    }
    let published = publish(&path, &spec, args.force)?;
    emit(Emit {
        json: args.json,
        status: STATUS_WRITTEN,
        path: &path,
        dry_run: false,
        overwritten: published.overwritten,
        backup_path: published.backup_path.as_deref(),
        provider_ids: &provider_ids,
        default_profile: spec.default_profile.as_deref(),
        toml: None,
    })
}

fn resolve_providers(entries: &[String]) -> InitResult<Vec<StarterProvider>> {
    if entries.is_empty() {
        return Ok(InitConfigSpec::default().providers);
    }
    let mut providers: Vec<StarterProvider> = Vec::with_capacity(entries.len());
    for entry in entries {
        let provider = parse_provider(entry)?;
        if providers.iter().any(|existing| existing.id == provider.id) {
            return Err(format!("duplicate --provider id '{}'", provider.id));
        }
        providers.push(provider);
    }
    Ok(providers)
}

fn parse_provider(entry: &str) -> InitResult<StarterProvider> {
    if entry.chars().any(char::is_control) {
        return Err(INVALID_PROVIDER.to_owned());
    }
    let entry = entry.trim();
    if entry.is_empty() {
        return Err(INVALID_PROVIDER.to_owned());
    }
    if let Some((raw_name, raw_protocol)) = entry.split_once('=') {
        return parse_custom_provider(raw_name, raw_protocol);
    }
    builtin_preset(&entry.to_ascii_lowercase())
}

fn parse_custom_provider(raw_name: &str, raw_protocol: &str) -> InitResult<StarterProvider> {
    let name = raw_name.trim();
    if !valid_provider_name(name) {
        return Err(
            "invalid --provider name; expected 1-64 ASCII letters, digits, '-' or '_', starting with a letter or digit"
                .to_owned(),
        );
    }
    let protocol_token = raw_protocol.trim().to_ascii_lowercase();
    let (protocol, auth_style, base_url) = decode_protocol(&protocol_token)?;
    Ok(custom_provider(name, protocol, auth_style, base_url))
}

fn valid_provider_name(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    name.chars().count() <= MAX_PROVIDER_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn decode_protocol(token: &str) -> InitResult<(Protocol, AuthStyle, &'static str)> {
    match token {
        "openai_chat" | "openai-chat" => Ok((
            Protocol::OpenaiChat,
            AuthStyle::Bearer,
            "https://api.example.invalid/v1",
        )),
        "openai_responses" | "openai-responses" => Ok((
            Protocol::OpenaiResponses,
            AuthStyle::Bearer,
            "https://api.example.invalid/v1",
        )),
        "anthropic_messages" | "anthropic-messages" => Ok((
            Protocol::AnthropicMessages,
            AuthStyle::XApiKey,
            "https://api.example.invalid",
        )),
        _ => Err(INVALID_PROTOCOL.to_owned()),
    }
}

fn custom_provider(
    name: &str,
    protocol: Protocol,
    auth_style: AuthStyle,
    base_url: &str,
) -> StarterProvider {
    let api_key_env = format!("{}_API_KEY", name.replace('-', "_").to_ascii_uppercase());
    StarterProvider {
        id: name.to_owned(),
        base_url: base_url.to_owned(),
        api_key_env: Some(api_key_env),
        auth_style,
        protocol,
        default_model: format!("your-{name}-model"),
        harness: None,
    }
}

fn builtin_preset(name: &str) -> InitResult<StarterProvider> {
    InitConfigSpec::default()
        .providers
        .into_iter()
        .find(|provider| provider.id == name)
        .ok_or_else(|| UNKNOWN_PRESET.to_owned())
}

fn resolve_profile(raw: Option<&str>) -> InitResult<Option<String>> {
    let Some(raw) = raw else {
        return Ok(Some("default".to_owned()));
    };
    if raw.chars().any(char::is_control) {
        return Err(invalid_profile());
    }
    let name = raw.trim();
    if !valid_profile_name(name) {
        return Err(invalid_profile());
    }
    Ok(Some(name.to_owned()))
}

fn valid_profile_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().count() <= MAX_PROVIDER_NAME_LEN
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn invalid_profile() -> String {
    "invalid --default-profile; expected a non-empty name of at most 64 ASCII letters, digits, '-' or '_'".to_owned()
}

fn resolve_destination(args: &InitArgs) -> InitResult<PathBuf> {
    let path = if let Some(path) = &args.output {
        path.clone()
    } else if args.project {
        vyane_config::default_project_config_path()
    } else {
        vyane_config::default_user_config_path()
            .ok_or_else(|| "could not resolve the user config path".to_owned())?
    };
    if utf8_file_name(&path).is_err() {
        return Err("invalid --output; expected a file path".to_owned());
    }
    Ok(path)
}

fn utf8_file_name(path: &Path) -> InitResult<&str> {
    path.file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "invalid --output; expected a file path".to_owned())
}

/// Parse `rendered` through [`ConfigLayers`] without touching the destination.
fn rendered_parses(rendered: &str) -> InitResult<()> {
    let mut file = tempfile::NamedTempFile::new()
        .map_err(|err| format!("starter config failed validation: {err}"))?;
    file.write_all(rendered.as_bytes())
        .map_err(|err| format!("starter config failed validation: {err}"))?;
    file.as_file()
        .sync_all()
        .map_err(|err| format!("starter config failed validation: {err}"))?;
    let mut layers = ConfigLayers::new();
    layers
        .merge_file(file.path())
        .map_err(|err| format!("starter config failed validation: {err}"))?;
    if layers.profiles.is_empty() {
        return Err("starter config failed validation".to_owned());
    }
    Ok(())
}

fn publish(path: &Path, spec: &InitConfigSpec, force: bool) -> InitResult<Published> {
    let parent = prepare_parent(path)?;
    let existing = inspect_existing(path, force)?;
    if matches!(parent, ParentPrep::Create) {
        create_private_parent(path)?;
    }
    let backup_path = match existing {
        Existing::Fresh => None,
        Existing::Replace(bytes) => Some(write_private_backup(path, &bytes)?),
    };
    write_starter_config(path, spec, force).map_err(write_error)?;
    Ok(Published {
        overwritten: backup_path.is_some(),
        backup_path,
    })
}

fn prepare_parent(path: &Path) -> InitResult<ParentPrep> {
    let Some(parent) = non_empty_parent(path) else {
        return Ok(ParentPrep::Ready);
    };
    match std::fs::symlink_metadata(parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(SYMLINK_REFUSAL.to_owned());
            }
            if !meta.is_dir() {
                return Err(format!(
                    "refusing to write starter config: {} is not a directory",
                    parent.display()
                ));
            }
            Ok(ParentPrep::Ready)
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(ParentPrep::Create),
        Err(err) => Err(format!("refusing to write starter config: {err}")),
    }
}

fn create_private_parent(path: &Path) -> InitResult<()> {
    let Some(parent) = non_empty_parent(path) else {
        return Ok(());
    };
    match std::fs::symlink_metadata(parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(SYMLINK_REFUSAL.to_owned());
            }
            if !meta.is_dir() {
                return Err(format!(
                    "refusing to write starter config: {} is not a directory",
                    parent.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("create {}: {err}", parent.display()))?;
            make_private(parent, Some(PRIVATE_DIR_MODE))
                .map_err(|err| format!("restrict {}: {err}", parent.display()))?;
            Ok(())
        }
        Err(err) => Err(format!("refusing to write starter config: {err}")),
    }
}

fn non_empty_parent(path: &Path) -> Option<&Path> {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
}

fn inspect_existing(path: &Path, force: bool) -> InitResult<Existing> {
    match std::fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(Existing::Fresh),
        Err(err) => Err(format!("refusing to write starter config: {err}")),
        Ok(meta) => read_existing(path, force, meta.file_type().is_symlink()),
    }
}

fn read_existing(path: &Path, force: bool, is_symlink: bool) -> InitResult<Existing> {
    if is_symlink {
        return Err(SYMLINK_REFUSAL.to_owned());
    }
    let file = open_nofollow(path, OpenFlags::RDONLY, 0).map_err(|err| open_error(&err))?;
    let file_meta = file
        .metadata()
        .map_err(|err| format!("refusing to write starter config: {err}"))?;
    if !file_meta.is_file() {
        return Err(
            "refusing to write starter config: destination is not a regular file".to_owned(),
        );
    }
    if !force {
        return Err(EXISTS_REFUSAL.to_owned());
    }
    Ok(Existing::Replace(read_capped(file)?))
}

fn open_error(err: &SecureFileError) -> String {
    if err
        .to_string()
        .to_ascii_lowercase()
        .contains("symbolic link")
    {
        SYMLINK_REFUSAL.to_owned()
    } else {
        format!("refusing to write starter config: {err}")
    }
}

fn read_capped(file: File) -> InitResult<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(MAX_BACKUP_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| format!("refusing to write starter config: {err}"))?;
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_BACKUP_BYTES {
        return Err(format!(
            "existing config is larger than {MAX_BACKUP_BYTES} bytes; refusing to back up"
        ));
    }
    Ok(bytes)
}

fn write_private_backup(path: &Path, bytes: &[u8]) -> InitResult<PathBuf> {
    let file_name = utf8_file_name(path)?;
    let parent = match non_empty_parent(path) {
        Some(parent) => parent,
        None => Path::new("."),
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    let backup_path = parent.join(format!("{file_name}.bak-{nanos}-{}", std::process::id()));
    let mut backup = open_nofollow(
        &backup_path,
        OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::EXCL,
        PRIVATE_FILE_MODE,
    )
    .map_err(|err| format!("create backup {}: {err}", backup_path.display()))?;
    let wrote = (|| -> InitResult<()> {
        make_private_fd(&backup, PRIVATE_FILE_MODE)
            .map_err(|err| format!("restrict backup {}: {err}", backup_path.display()))?;
        backup
            .write_all(bytes)
            .map_err(|err| format!("write backup {}: {err}", backup_path.display()))?;
        backup
            .sync_all()
            .map_err(|err| format!("sync backup {}: {err}", backup_path.display()))?;
        Ok(())
    })();
    if let Err(err) = wrote {
        drop(backup);
        let _ = std::fs::remove_file(&backup_path);
        return Err(err);
    }
    drop(backup);
    let _ = fsync_directory(parent);
    Ok(backup_path)
}

fn write_error(err: ProfileWriteError) -> String {
    match err {
        ProfileWriteError::UntrustedSymlink(_) => SYMLINK_REFUSAL.to_owned(),
        ProfileWriteError::Conflict(_) => EXISTS_REFUSAL.to_owned(),
        ProfileWriteError::NotFound(message)
        | ProfileWriteError::Validation(message)
        | ProfileWriteError::Io(message) => {
            format!("refusing to write starter config: {message}")
        }
    }
}

fn emit(request: Emit<'_>) -> InitResult<()> {
    if request.json {
        let report = InitReport {
            schema: INIT_SCHEMA,
            status: request.status,
            path: request.path.display().to_string(),
            dry_run: request.dry_run,
            overwritten: request.overwritten,
            backup_path: request.backup_path.map(|path| path.display().to_string()),
            providers: request.provider_ids,
            default_profile: request.default_profile,
            toml: request.toml,
        };
        let body =
            serde_json::to_string_pretty(&report).map_err(|err| format!("write JSON: {err}"))?;
        return write_exact(&body);
    }
    if request.dry_run {
        let Some(rendered) = request.toml else {
            return Err("starter config failed validation".to_owned());
        };
        return write_exact(rendered);
    }
    write_exact(&confirmation(&request))
}

fn confirmation(request: &Emit<'_>) -> String {
    let providers = request.provider_ids.join(", ");
    let profile = request.default_profile.unwrap_or("default");
    match request.backup_path {
        Some(backup) => format!(
            "wrote {}; providers: {providers}; default profile: {profile}; backup: {}",
            request.path.display(),
            backup.display()
        ),
        None => format!(
            "wrote {}; providers: {providers}; default profile: {profile}",
            request.path.display()
        ),
    }
}

fn write_exact(text: &str) -> InitResult<()> {
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(text.as_bytes())
        .map_err(|err| format!("write stdout: {err}"))?;
    if !text.ends_with('\n') {
        stdout
            .write_all(b"\n")
            .map_err(|err| format!("write stdout: {err}"))?;
    }
    stdout
        .flush()
        .map_err(|err| format!("write stdout: {err}"))?;
    Ok(())
}
