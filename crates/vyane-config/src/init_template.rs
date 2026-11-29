//! Clean starter TOML configuration generator and atomic private writer.
//!
//! Produces strictly public placeholder configuration parseable by
//! [`crate::RawRoot`] and [`crate::ConfigLayers`], without embedding private
//! paths, credentials, or hardcoded proprietary model catalogues.
//!
//! This module stands alone and is not wired into `vyane-service` or the CLI.

use std::fmt::Write as _;
use std::io::ErrorKind as IoErrorKind;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use vyane_core::securefile::{OpenFlags, open_nofollow};
use vyane_core::{AuthStyle, Protocol};

use crate::RawRoot;
use crate::profile_writer::{ProfileWriteError, publish_private_atomic};

/// Starter provider entry rendered by [`render_starter_config_toml`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StarterProvider {
    pub id: String,
    pub base_url: String,
    pub api_key_env: Option<String>,
    pub auth_style: AuthStyle,
    pub protocol: Protocol,
    pub default_model: String,
    pub harness: Option<String>,
}

/// Specification for generating a starter `config.toml` file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InitConfigSpec {
    pub providers: Vec<StarterProvider>,
    pub default_profile: Option<String>,
    pub include_policy: bool,
}

impl Default for InitConfigSpec {
    fn default() -> Self {
        Self {
            providers: vec![
                StarterProvider {
                    id: "openai".to_owned(),
                    base_url: "https://api.openai.com/v1".to_owned(),
                    api_key_env: Some("OPENAI_API_KEY".to_owned()),
                    auth_style: AuthStyle::Bearer,
                    protocol: Protocol::OpenaiResponses,
                    default_model: "your-openai-model".to_owned(),
                    harness: Some("codex-cli".to_owned()),
                },
                StarterProvider {
                    id: "anthropic".to_owned(),
                    base_url: "https://api.anthropic.com".to_owned(),
                    api_key_env: Some("ANTHROPIC_API_KEY".to_owned()),
                    auth_style: AuthStyle::XApiKey,
                    protocol: Protocol::AnthropicMessages,
                    default_model: "your-anthropic-model".to_owned(),
                    harness: Some("claude-code".to_owned()),
                },
            ],
            default_profile: Some("default".to_owned()),
            include_policy: true,
        }
    }
}

/// Render a starter configuration document in Vyane's TOML format (`schema_version = 1`).
///
/// The rendered document parses cleanly into [`crate::RawRoot`] and
/// [`crate::ConfigLayers`].
#[must_use]
pub fn render_starter_config_toml(spec: &InitConfigSpec) -> String {
    let mut out = String::new();
    out.push_str("# Vyane starter configuration\n");
    out.push_str("schema_version = 1\n\n");

    for provider in &spec.providers {
        let id = provider.id.trim();
        if id.is_empty() {
            continue;
        }
        let _ = writeln!(out, "[providers.{}]", toml_key(id));
        let _ = writeln!(out, "base_url = {}", toml_string(&provider.base_url));
        if let Some(env_name) = provider
            .api_key_env
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            let _ = writeln!(out, "api_key_env = {}", toml_string(env_name));
        }
        let _ = writeln!(
            out,
            "auth_style = {}",
            toml_string(auth_style_token(provider.auth_style))
        );
        let _ = writeln!(
            out,
            "protocol = {}",
            toml_string(provider.protocol.as_str())
        );
        let _ = writeln!(
            out,
            "default_model = {}",
            toml_string(&provider.default_model)
        );
        out.push('\n');
    }

    let default_name = spec
        .default_profile
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty());

    if let Some(name) = default_name
        && let Some(target) = spec
            .providers
            .iter()
            .find(|p| p.id.trim() == name)
            .or_else(|| spec.providers.iter().find(|p| !p.id.trim().is_empty()))
    {
        write_profile_section(&mut out, name, target);
    }

    for provider in &spec.providers {
        let id = provider.id.trim();
        if id.is_empty() {
            continue;
        }
        if default_name == Some(id) {
            continue;
        }
        write_profile_section(&mut out, id, provider);
    }

    if spec.include_policy {
        out.push_str("[harness_permissions]\n");
        out.push_str("max_sandbox = \"write\"\n");
    }

    out
}

/// Write a rendered starter configuration atomically to `path` with private
/// permissions (`0o600` / owner-only DACL).
///
/// Refuses symlinks (even when `overwrite == true`) and refuses to overwrite an
/// existing file when `overwrite == false`.
pub fn write_starter_config(
    path: &Path,
    spec: &InitConfigSpec,
    overwrite: bool,
) -> Result<PathBuf, ProfileWriteError> {
    let parent = path
        .parent()
        .ok_or_else(|| ProfileWriteError::Io(format!("{} has no parent", path.display())))?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            ProfileWriteError::Io(format!("{} has non-UTF-8 filename", path.display()))
        })?;

    match std::fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ProfileWriteError::UntrustedSymlink(format!(
                    "refusing to write starter config through symlink {}",
                    path.display()
                )));
            }
            // Also guard against Windows junctions/reparse links.
            if let Err(err) = open_nofollow(path, OpenFlags::RDONLY, 0)
                && err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("symbolic link")
            {
                return Err(ProfileWriteError::UntrustedSymlink(format!(
                    "refusing to write starter config through link {}: {err}",
                    path.display()
                )));
            }
            if !overwrite {
                return Err(ProfileWriteError::Conflict(format!(
                    "starter config already exists at {} (pass overwrite = true to replace)",
                    path.display()
                )));
            }
        }
        Err(err) if err.kind() == IoErrorKind::NotFound => {}
        Err(err) => {
            return Err(ProfileWriteError::Io(format!(
                "stat {}: {err}",
                path.display()
            )));
        }
    }

    let rendered = render_starter_config_toml(spec);
    let _: RawRoot = toml::from_str(&rendered).map_err(|err| {
        ProfileWriteError::Validation(format!("rendered starter config is invalid: {err}"))
    })?;

    if !parent.as_os_str().is_empty() {
        std::fs::create_dir_all(parent)
            .map_err(|err| ProfileWriteError::Io(format!("create {}: {err}", parent.display())))?;
    }

    publish_private_atomic(parent, file_name, path, rendered.as_bytes())?;
    Ok(path.to_path_buf())
}

fn write_profile_section(out: &mut String, name: &str, provider: &StarterProvider) {
    let _ = writeln!(out, "[profiles.{}]", toml_key(name));
    let _ = writeln!(out, "provider = {}", toml_string(provider.id.trim()));
    let _ = writeln!(
        out,
        "protocol = {}",
        toml_string(provider.protocol.as_str())
    );
    if let Some(harness) = provider
        .harness
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
    {
        let _ = writeln!(out, "harness = {}", toml_string(harness));
    }
    let _ = writeln!(out, "model = {}", toml_string(&provider.default_model));
    out.push('\n');
}

fn auth_style_token(style: AuthStyle) -> &'static str {
    match style {
        AuthStyle::Bearer => "bearer",
        AuthStyle::XApiKey => "x_api_key",
    }
}

fn toml_string(value: &str) -> String {
    toml::Value::String(value.to_owned()).to_string()
}

fn toml_key(name: &str) -> String {
    if !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        name.to_owned()
    } else {
        toml_string(name)
    }
}
