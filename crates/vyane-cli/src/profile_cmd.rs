//! Non-interactive `vyane profile`.
//!
//! Lists and shows non-secret profile metadata, prints a four-layer activation
//! plan, and edits `model`, `models`, or `description` on an existing profile.
//! The plan command does not start a harness or change routing. Writes refuse
//! symlinks and junctions, publish through the existing atomic editor, and
//! never print secret values.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::Result;
use serde::Serialize;
use vyane_config::{
    ConfigLayers, ProfileEdit, ProfilePatch, RawFailoverElement, ResolvedConfig,
    apply_profile_edit, normalize_provider_models, plan_profile_activation,
};
use vyane_core::securefile::{OpenFlags, PRIVATE_FILE_MODE, make_private_fd, open_nofollow};

use crate::cli::{
    ProfileCommand, ProfileListArgs, ProfilePlanArgs, ProfileShowArgs, ProfileWriteArgs,
};

pub const PROFILE_SCHEMA: &str = "vyane-profile.v1";

const STATUS_OK: &str = "ok";
const STATUS_DRY_RUN: &str = "dry_run";
const STATUS_WRITTEN: &str = "written";
const SYMLINK_REFUSAL: &str = "refusing to use profile config through a symlink";

type ProfileResult<T> = std::result::Result<T, String>;

enum PathKind {
    Missing,
    Regular,
}

struct Versions {
    previous: String,
    new: String,
}

#[derive(Serialize)]
struct ProfileMetadata {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sandbox: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tags: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stage: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    failover: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    temperature: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    top_p: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    base_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    api_key_env: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    auth_style: Option<String>,
}

#[derive(Serialize)]
struct ListReport {
    schema: &'static str,
    command: &'static str,
    status: &'static str,
    files: Vec<String>,
    profiles: Vec<ProfileMetadata>,
}

#[derive(Serialize)]
struct ShowReport {
    schema: &'static str,
    command: &'static str,
    status: &'static str,
    files: Vec<String>,
    profile: ProfileMetadata,
}

#[derive(Serialize)]
struct PlanReport<'a> {
    schema: &'static str,
    command: &'static str,
    status: &'static str,
    applied: bool,
    activation_status: &'a str,
    profile: &'a str,
    provider: &'a str,
    protocol: &'a str,
    harness: &'a str,
    harness_kind: &'a str,
    model: &'a str,
    files: Vec<String>,
}

#[derive(Serialize)]
struct WriteReport<'a> {
    schema: &'static str,
    command: &'static str,
    status: &'static str,
    dry_run: bool,
    profile: &'a str,
    path: String,
    backup_path: Option<String>,
    previous_version: &'a str,
    new_version: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    models: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
}

pub fn run(config: Option<PathBuf>, command: ProfileCommand) -> Result<ExitCode> {
    match execute(config.as_deref(), command) {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(message) => {
            eprintln!("{}", crate::output::format_error_line(&message));
            Ok(ExitCode::from(2))
        }
    }
}

fn execute(config: Option<&Path>, command: ProfileCommand) -> ProfileResult<()> {
    match command {
        ProfileCommand::List(args) => list(config, args),
        ProfileCommand::Show(args) => show(config, args),
        ProfileCommand::Plan(args) => plan(config, args),
        ProfileCommand::Write(args) => write_profile(config, args),
    }
}

fn list(config: Option<&Path>, args: ProfileListArgs) -> ProfileResult<()> {
    let (layers, files) = load_layers(config)?;
    let profiles = metadata_list(&layers);
    if args.json {
        return write_json(&ListReport {
            schema: PROFILE_SCHEMA,
            command: "list",
            status: STATUS_OK,
            files,
            profiles,
        });
    }
    if profiles.is_empty() {
        return write_exact("no profiles configured");
    }
    let mut lines = Vec::with_capacity(profiles.len());
    for profile in &profiles {
        lines.push(list_line(profile));
    }
    write_exact(&lines.join("\n"))
}

fn show(config: Option<&Path>, args: ProfileShowArgs) -> ProfileResult<()> {
    let name = required_name(&args.name)?;
    let (layers, files) = load_layers(config)?;
    let profile = one_profile(&layers, name)?;
    if args.json {
        return write_json(&ShowReport {
            schema: PROFILE_SCHEMA,
            command: "show",
            status: STATUS_OK,
            files,
            profile,
        });
    }
    write_exact(&show_lines(&profile))
}

fn plan(config: Option<&Path>, args: ProfilePlanArgs) -> ProfileResult<()> {
    let name = required_name(&args.name)?;
    let (layers, files) = load_layers(config)?;
    let resolved = ResolvedConfig::from(layers);
    let planned = plan_profile_activation(&resolved, name).map_err(|err| err.to_string())?;
    let harness_kind = planned.harness_kind();
    if args.json {
        return write_json(&PlanReport {
            schema: PROFILE_SCHEMA,
            command: "plan",
            status: STATUS_OK,
            applied: false,
            activation_status: &planned.status,
            profile: &planned.profile,
            provider: &planned.provider,
            protocol: &planned.protocol,
            harness: &planned.harness,
            harness_kind,
            model: &planned.model,
            files,
        });
    }
    write_exact(&format!(
        "\
profile: {name}
status: {STATUS_OK}
applied: false
activation_status: {activation_status}
provider: {provider}
protocol: {protocol}
harness: {harness}
harness_kind: {harness_kind}
model: {model}",
        name = planned.profile,
        activation_status = planned.status,
        provider = planned.provider,
        protocol = planned.protocol,
        harness = planned.harness,
        model = planned.model,
    ))
}

fn write_profile(config: Option<&Path>, args: ProfileWriteArgs) -> ProfileResult<()> {
    if args.model.is_none() && args.models.is_empty() && args.description.is_none() {
        return Err(
            "invalid profile edit: at least one of model, models, or description must be provided"
                .to_owned(),
        );
    }
    let path = write_target(config, args.project)?;
    reject_parent_symlink(&path)?;
    require_regular(&path)?;
    let edit = ProfileEdit {
        profile: args.name.clone(),
        model: args.model.clone(),
        models: if args.models.is_empty() {
            None
        } else {
            Some(args.models.clone())
        },
        description: args.description.clone(),
        expected_version: args.expected_version.clone(),
    };
    let (model, models) = reported_models(&args);
    if args.dry_run {
        let versions = dry_run(&path, &edit)?;
        return emit_write(&args, &path, true, None, &versions, model, models);
    }
    let outcome = apply_profile_edit(&path, &edit, None).map_err(map_write_error)?;
    let versions = Versions {
        previous: outcome.previous_version,
        new: outcome.new_version,
    };
    emit_write(
        &args,
        &path,
        false,
        Some(outcome.backup_path.display().to_string()),
        &versions,
        model,
        models,
    )
}

fn reported_models(args: &ProfileWriteArgs) -> (Option<String>, Option<Vec<String>>) {
    if args.model.is_none() && args.models.is_empty() {
        return (None, None);
    }
    let models = if args.models.is_empty() {
        None
    } else {
        Some(args.models.as_slice())
    };
    let (default_model, normalized) = normalize_provider_models(args.model.as_deref(), models);
    let reported_models = if args.models.is_empty() {
        None
    } else {
        Some(normalized)
    };
    (Some(default_model), reported_models)
}

fn emit_write(
    args: &ProfileWriteArgs,
    path: &Path,
    dry_run: bool,
    backup_path: Option<String>,
    versions: &Versions,
    model: Option<String>,
    models: Option<Vec<String>>,
) -> ProfileResult<()> {
    let status = if dry_run {
        STATUS_DRY_RUN
    } else {
        STATUS_WRITTEN
    };
    if args.json {
        return write_json(&WriteReport {
            schema: PROFILE_SCHEMA,
            command: "write",
            status,
            dry_run,
            profile: &args.name,
            path: path.display().to_string(),
            backup_path,
            previous_version: &versions.previous,
            new_version: &versions.new,
            model,
            models,
            description: args.description.as_deref(),
        });
    }
    if dry_run {
        return write_exact(&format!(
            "dry-run: profile {} in {}; previous {}; new {}",
            args.name,
            path.display(),
            versions.previous,
            versions.new
        ));
    }
    match &backup_path {
        Some(backup) => write_exact(&format!(
            "updated profile {} in {}; version {}; backup {}",
            args.name,
            path.display(),
            versions.new,
            backup
        )),
        None => write_exact(&format!(
            "updated profile {} in {}; version {}",
            args.name,
            path.display(),
            versions.new
        )),
    }
}

fn dry_run(path: &Path, edit: &ProfileEdit) -> ProfileResult<Versions> {
    let bytes = read_nofollow(path)?;
    let temp = tempfile::tempdir().map_err(|err| format!("profile dry-run failed: {err}"))?;
    let copy = temp.path().join("config.toml");
    write_private(&copy, &bytes)?;
    let outcome = apply_profile_edit(&copy, edit, None).map_err(map_write_error)?;
    Ok(Versions {
        previous: outcome.previous_version,
        new: outcome.new_version,
    })
}

fn write_target(config: Option<&Path>, project: bool) -> ProfileResult<PathBuf> {
    if project && config.is_some() {
        return Err("pass either --config or --project, not both".to_owned());
    }
    if let Some(path) = config {
        return Ok(path.to_path_buf());
    }
    if project {
        return Ok(vyane_config::default_project_config_path());
    }
    vyane_config::default_user_config_path()
        .ok_or_else(|| "could not resolve the user config path".to_owned())
}

fn load_layers(config: Option<&Path>) -> ProfileResult<(ConfigLayers, Vec<String>)> {
    if let Some(path) = config {
        require_regular(path)?;
        let mut layers = ConfigLayers::new();
        layers.merge_file(path).map_err(|err| err.to_string())?;
        return Ok((layers, vec![path.display().to_string()]));
    }
    let mut paths = Vec::new();
    if let Some(user) = vyane_config::default_user_config_path() {
        paths.push(user);
    }
    paths.push(vyane_config::default_project_config_path());
    let mut layers = ConfigLayers::new();
    let mut files = Vec::new();
    for path in paths {
        if matches!(classify(&path)?, PathKind::Missing) {
            continue;
        }
        layers.merge_file(&path).map_err(|err| err.to_string())?;
        files.push(path.display().to_string());
    }
    Ok((layers, files))
}

fn metadata_list(layers: &ConfigLayers) -> Vec<ProfileMetadata> {
    layers
        .profiles
        .iter()
        .map(|(name, patch)| (name.clone(), patch.clone()))
        .collect::<Vec<_>>()
        .into_iter()
        .map(|(name, patch)| metadata(&name, &patch, layers))
        .collect()
}

fn one_profile(layers: &ConfigLayers, name: &str) -> ProfileResult<ProfileMetadata> {
    let patch = layers
        .profiles
        .get(name)
        .cloned()
        .ok_or_else(|| format!("unknown profile: {name}"))?;
    Ok(metadata(name, &patch, layers))
}

fn metadata(name: &str, patch: &ProfilePatch, layers: &ConfigLayers) -> ProfileMetadata {
    let configured = patch
        .provider
        .as_deref()
        .and_then(|id| layers.providers.providers.get(id));
    let protocol = patch
        .protocol
        .map(|protocol| protocol.as_str().to_owned())
        .or_else(|| configured.map(|provider| provider.protocol.as_str().to_owned()));
    let model = patch
        .model
        .as_ref()
        .map(|model| model.as_str().to_owned())
        .or_else(|| {
            configured.and_then(|provider| {
                provider
                    .default_model
                    .as_ref()
                    .map(|model| model.as_str().to_owned())
            })
        });
    let params = patch.params.as_ref();
    ProfileMetadata {
        name: name.to_owned(),
        provider: patch.provider.clone(),
        protocol,
        harness: patch.harness.clone(),
        model,
        sandbox: patch.sandbox.map(|sandbox| sandbox.as_str().to_owned()),
        tier: patch.tier.clone(),
        tags: patch.tags.clone(),
        stage: patch.stage.clone(),
        failover: patch
            .failover
            .as_ref()
            .map(|items| items.iter().map(failover_token).collect())
            .unwrap_or_default(),
        temperature: params.and_then(|params| params.temperature),
        top_p: params.and_then(|params| params.top_p),
        max_output_tokens: params.and_then(|params| params.max_output_tokens),
        effort: params.and_then(|params| params.effort.map(|effort| effort.as_str().to_owned())),
        base_url: configured.map(|provider| provider.base_url.clone()),
        api_key_env: configured.and_then(|provider| provider.api_key_env.clone()),
        auth_style: configured.map(|provider| provider.auth_style.as_str().to_owned()),
    }
}

fn failover_token(element: &RawFailoverElement) -> String {
    match element {
        RawFailoverElement::ProfileName(name) => name.clone(),
        RawFailoverElement::ProviderModel { provider, model } => {
            format!("{provider}/{}", model.as_str())
        }
    }
}

fn required_name(raw: &str) -> ProfileResult<&str> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("unknown profile: profile name is required".to_owned());
    }
    Ok(name)
}

fn list_line(meta: &ProfileMetadata) -> String {
    let mut parts = vec![meta.name.clone()];
    push_kv(&mut parts, "provider", meta.provider.as_deref());
    push_kv(&mut parts, "protocol", meta.protocol.as_deref());
    push_kv(&mut parts, "harness", meta.harness.as_deref());
    push_kv(&mut parts, "model", meta.model.as_deref());
    push_kv(&mut parts, "api_key_env", meta.api_key_env.as_deref());
    parts.join(" ")
}

fn show_lines(meta: &ProfileMetadata) -> String {
    let mut lines = vec![format!("name: {}", meta.name)];
    push_line(&mut lines, "provider", meta.provider.as_deref());
    push_line(&mut lines, "protocol", meta.protocol.as_deref());
    push_line(&mut lines, "harness", meta.harness.as_deref());
    push_line(&mut lines, "model", meta.model.as_deref());
    push_line(&mut lines, "sandbox", meta.sandbox.as_deref());
    push_line(&mut lines, "tier", meta.tier.as_deref());
    push_line(&mut lines, "stage", meta.stage.as_deref());
    if let Some(tags) = &meta.tags {
        lines.push(format!("tags: {}", tags.join(",")));
    }
    if !meta.failover.is_empty() {
        lines.push(format!("failover: {}", meta.failover.join(",")));
    }
    if let Some(temperature) = meta.temperature {
        lines.push(format!("temperature: {temperature}"));
    }
    if let Some(top_p) = meta.top_p {
        lines.push(format!("top_p: {top_p}"));
    }
    if let Some(max_output_tokens) = meta.max_output_tokens {
        lines.push(format!("max_output_tokens: {max_output_tokens}"));
    }
    push_line(&mut lines, "effort", meta.effort.as_deref());
    push_line(&mut lines, "base_url", meta.base_url.as_deref());
    push_line(&mut lines, "api_key_env", meta.api_key_env.as_deref());
    push_line(&mut lines, "auth_style", meta.auth_style.as_deref());
    lines.join("\n")
}

fn push_kv(parts: &mut Vec<String>, key: &str, value: Option<&str>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        parts.push(format!("{key}={value}"));
    }
}

fn push_line(lines: &mut Vec<String>, key: &str, value: Option<&str>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        lines.push(format!("{key}: {value}"));
    }
}

fn classify(path: &Path) -> ProfileResult<PathKind> {
    let meta = match std::fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(PathKind::Missing),
        Err(err) => return Err(format!("refusing to use profile config: {err}")),
        Ok(meta) => meta,
    };
    if meta.file_type().is_symlink() {
        return Err(SYMLINK_REFUSAL.to_owned());
    }
    let file = match open_nofollow(path, OpenFlags::RDONLY, 0) {
        Ok(file) => file,
        Err(err) if is_symlink_error(&err) => return Err(SYMLINK_REFUSAL.to_owned()),
        Err(err) => return Err(format!("refusing to use profile config: {err}")),
    };
    let file_meta = file
        .metadata()
        .map_err(|err| format!("refusing to use profile config: {err}"))?;
    if !file_meta.is_file() {
        return Err("refusing to use profile config: destination is not a regular file".to_owned());
    }
    Ok(PathKind::Regular)
}

fn require_regular(path: &Path) -> ProfileResult<()> {
    match classify(path)? {
        PathKind::Missing => Err(format!("profile config not found: {}", path.display())),
        PathKind::Regular => Ok(()),
    }
}

fn reject_parent_symlink(path: &Path) -> ProfileResult<()> {
    let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    else {
        return Ok(());
    };
    match std::fs::symlink_metadata(parent) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("refusing to use profile config: {err}")),
        Ok(meta) if meta.file_type().is_symlink() => Err(SYMLINK_REFUSAL.to_owned()),
        Ok(meta) if !meta.is_dir() => Err(format!(
            "refusing to use profile config: {} is not a directory",
            parent.display()
        )),
        Ok(_) => Ok(()),
    }
}

fn is_symlink_error(err: &impl ToString) -> bool {
    err.to_string()
        .to_ascii_lowercase()
        .contains("symbolic link")
}

fn read_nofollow(path: &Path) -> ProfileResult<Vec<u8>> {
    let mut file = open_nofollow(path, OpenFlags::RDONLY, 0).map_err(|err| {
        if is_symlink_error(&err) {
            SYMLINK_REFUSAL.to_owned()
        } else {
            format!("refusing to use profile config: {err}")
        }
    })?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|err| format!("refusing to use profile config: {err}"))?;
    Ok(bytes)
}

fn write_private(path: &Path, bytes: &[u8]) -> ProfileResult<()> {
    let mut file = open_nofollow(
        path,
        OpenFlags::WRONLY | OpenFlags::CREAT | OpenFlags::EXCL,
        PRIVATE_FILE_MODE,
    )
    .map_err(|err| format!("profile dry-run failed: {err}"))?;
    let wrote = (|| -> ProfileResult<()> {
        make_private_fd(&file, PRIVATE_FILE_MODE)
            .map_err(|err| format!("profile dry-run failed: {err}"))?;
        file.write_all(bytes)
            .map_err(|err| format!("profile dry-run failed: {err}"))?;
        file.sync_all()
            .map_err(|err| format!("profile dry-run failed: {err}"))?;
        Ok(())
    })();
    if let Err(err) = wrote {
        drop(file);
        let _ = std::fs::remove_file(path);
        return Err(err);
    }
    Ok(())
}

fn map_write_error(err: vyane_config::ProfileWriteError) -> String {
    match err {
        vyane_config::ProfileWriteError::UntrustedSymlink(_) => SYMLINK_REFUSAL.to_owned(),
        other => other.to_string(),
    }
}

fn write_json(value: &impl Serialize) -> ProfileResult<()> {
    let body = serde_json::to_string_pretty(value).map_err(|err| format!("write JSON: {err}"))?;
    write_exact(&body)
}

fn write_exact(text: &str) -> ProfileResult<()> {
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
