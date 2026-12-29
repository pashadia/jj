// Copyright 2026 The Jujutsu Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `ResolveInvocation`: workspace, effective config, alias expansion.
//! Never snapshots and never mutates the repository.

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::ffi::OsStringExt as _;
use std::path::Path;
use std::path::PathBuf;
use std::time::Instant;

use jj_cli::config::ConfigArgKind;
use jj_cli::config::ConfigEnv;
use jj_cli::config::config_from_environment;
use jj_cli::config::default_config_layers;
use jj_cli::config::parse_config_args;
use jj_cli::ui::Ui;
use jj_daemon_api::reason;
use jj_daemon_api::v1alpha;
use jj_lib::config::ConfigLayer;
use jj_lib::config::ConfigSource;
use jj_lib::config::StackedConfig;
use jj_lib::settings::UserSettings;

use crate::error::DaemonError;
use crate::registry;

/// A resolved invocation, kept as a lease by name.
#[derive(Debug)]
pub struct Invocation {
    /// The workspace, as the client names it.
    pub workspace: v1alpha::WorkspaceRef,
    /// The caller's cwd, mapped into the backing workspace.
    pub cwd: PathBuf,
    /// Root of the backing workspace: the jj workspace jj-daemon runs the
    /// command in.
    pub workspace_root: PathBuf,
    /// Effective config for this invocation.
    pub config: StackedConfig,
    /// Settings built from `config` (per request: author, timestamps, seed).
    pub settings: UserSettings,
    /// `--at-operation`, if any.
    pub at_operation: Option<String>,
    /// Operation attributes (jj-cli's `args`).
    pub attributes: Vec<(String, String)>,
    /// The client's allowlisted environment: the whole environment of the
    /// programs the command starts (e.g. gpg or ssh-keygen to sign). Never
    /// jj-daemon's own, and never kept past the lease.
    pub environment: Vec<(String, String)>,
    /// When the lease was created.
    pub created: Instant,
    /// Whether jjfsd serves the workspace as a mount (`workspace add-vfs`).
    pub vfs: bool,
}

impl Invocation {
    /// Runs `f` with the programs it starts on this thread given the
    /// client's environment ([`Self::environment`]).
    pub fn with_environment<T>(&self, f: impl FnOnce() -> T) -> T {
        jj_lib::subprocess_env::with_env(
            self.environment
                .iter()
                .map(|(key, value)| (key.into(), value.into())),
            f,
        )
    }
}

fn native_path(path: Option<&v1alpha::NativePath>) -> Option<PathBuf> {
    match path?.encoding.as_ref()? {
        v1alpha::native_path::Encoding::UnixBytes(bytes) => {
            Some(PathBuf::from(OsString::from_vec(bytes.clone())))
        }
        v1alpha::native_path::Encoding::WindowsUtf16le(_) => None,
    }
}

fn env_layer(environment: &HashMap<String, String>) -> Result<ConfigLayer, DaemonError> {
    let mut layer = ConfigLayer::empty(ConfigSource::EnvOverrides);
    let mapping = [
        ("JJ_USER", "user.name"),
        ("JJ_EMAIL", "user.email"),
        ("JJ_TIMESTAMP", "debug.commit-timestamp"),
        ("JJ_OP_TIMESTAMP", "debug.operation-timestamp"),
        ("JJ_OP_HOSTNAME", "operation.hostname"),
        ("JJ_OP_USERNAME", "operation.username"),
        ("JJ_EDITOR", "ui.editor"),
    ];
    for (variable, key) in mapping {
        if let Some(value) = environment.get(variable) {
            layer
                .set_value(key, value.clone())
                .map_err(DaemonError::internal)?;
        }
    }
    if let Some(seed) = environment.get("JJ_RANDOMNESS_SEED")
        && let Ok(seed) = seed.parse::<i64>()
    {
        layer
            .set_value("debug.randomness-seed", seed)
            .map_err(DaemonError::internal)?;
    }
    Ok(layer)
}

/// jj-cli's `env_base_layer`, from the request's environment. The host and
/// user names are the daemon's: it runs on the same host as the same user.
fn replace_env_base_layer(
    raw: &mut jj_cli::config::RawConfig,
    environment: &HashMap<String, String>,
) -> Result<(), DaemonError> {
    let hostname = raw.as_ref().get::<String>("operation.hostname").ok();
    let username = raw.as_ref().get::<String>("operation.username").ok();
    raw.as_mut().remove_layers(ConfigSource::EnvBase);
    let mut layer = ConfigLayer::empty(ConfigSource::EnvBase);
    let set = |layer: &mut ConfigLayer, key: &'static str, value: String| {
        layer.set_value(key, value).map_err(DaemonError::internal)
    };
    if let Some(value) = hostname {
        set(&mut layer, "operation.hostname", value)?;
    }
    if let Some(value) = username {
        set(&mut layer, "operation.username", value)?;
    }
    if environment.get("NO_COLOR").is_some_and(|v| !v.is_empty()) {
        set(&mut layer, "ui.color", "never".to_owned())?;
    }
    if let Some(editor) = environment
        .get("VISUAL")
        .or_else(|| environment.get("EDITOR"))
    {
        set(&mut layer, "ui.editor", editor.clone())?;
    }
    raw.as_mut().add_layer(layer);
    Ok(())
}

/// jj-cli's user-config resolution (`UnresolvedConfigEnv::resolve_user`),
/// from the request's `JJ_CONFIG`, `HOME` and `XDG_CONFIG_HOME`. Applied only
/// when the request carries them; otherwise the daemon's resolution stands.
fn load_request_user_config(
    raw: &mut jj_cli::config::RawConfig,
    environment: &HashMap<String, String>,
) -> Result<(), DaemonError> {
    let paths: Vec<PathBuf> = if let Some(list) = environment.get("JJ_CONFIG") {
        std::env::split_paths(list)
            .filter(|p| !p.as_os_str().is_empty())
            .collect()
    } else if let Some(home) = environment.get("HOME").map(PathBuf::from) {
        let config_dir = environment
            .get("XDG_CONFIG_HOME")
            .filter(|x| !x.is_empty())
            .map_or_else(|| home.join(".config"), PathBuf::from)
            .join("jj");
        let legacy = home.join(".jjconfig.toml");
        let mut paths = Vec::new();
        if legacy.exists() {
            paths.push(legacy);
        }
        paths.push(config_dir.join("config.toml"));
        paths.push(config_dir.join("conf.d"));
        paths
    } else {
        return Ok(());
    };
    raw.as_mut().remove_layers(ConfigSource::User);
    for path in paths.iter().filter(|p| p.exists()) {
        if path.is_dir() {
            raw.as_mut()
                .load_dir(ConfigSource::User, path)
                .map_err(DaemonError::config_load)?;
        } else {
            raw.as_mut()
                .load_file(ConfigSource::User, path)
                .map_err(DaemonError::config_load)?;
        }
    }
    Ok(())
}

/// Expands `aliases.<name>` and `ui.default-command` like jj-cli does for
/// the first word.
fn expand_args(config: &StackedConfig, args: &[String]) -> Result<Vec<String>, DaemonError> {
    let mut args = args.to_vec();
    if args.iter().all(|arg| arg.starts_with('-')) {
        let default: Vec<String> = match config.get::<Vec<String>>("ui.default-command") {
            Ok(words) => words,
            Err(_) => vec![
                config
                    .get::<String>("ui.default-command")
                    .unwrap_or_else(|_| "log".to_owned()),
            ],
        };
        let mut expanded = default;
        expanded.extend(args);
        args = expanded;
    }
    // Expand user aliases (bounded to avoid cycles), first positional word.
    for _ in 0..16 {
        let Some(position) = args.iter().position(|arg| !arg.starts_with('-')) else {
            break;
        };
        let name = &args[position];
        let Ok(expansion) = config.get::<Vec<String>>(["aliases", name.as_str()]) else {
            break;
        };
        if expansion.first().map(String::as_str) == Some(name.as_str()) {
            break;
        }
        args.splice(position..=position, expansion);
    }
    Ok(args)
}

/// Resolves an invocation.
///
/// # Errors
///
/// Returns `FAILED_PRECONDITION` for a workspace this jj-daemon doesn't
/// serve, `INVALID_ARGUMENT` for a missing workspace, disallowed environment
/// keys or bad `--config` values.
pub fn resolve(
    request: &v1alpha::ResolveInvocationRequest,
    name: String,
    registry_path: &Path,
) -> Result<(Invocation, v1alpha::Invocation), DaemonError> {
    for key in request.environment.keys() {
        if !jj_daemon_api::environment_key_allowed(key) {
            return Err(DaemonError::invalid("ENVIRONMENT_KEY_NOT_ALLOWED", key));
        }
    }
    let workspace = request
        .workspace
        .clone()
        .filter(|w| !w.repository_id.is_empty() && !w.workspace_name.is_empty())
        .ok_or_else(|| DaemonError::invalid("WORKSPACE_REQUIRED", "workspace is required"))?;
    let entry = registry::find(registry_path, &workspace)
        .map_err(|err| match err {
            registry::RegistryError::SharedBacking(_)
            | registry::RegistryError::InvalidEntry(_) => {
                DaemonError::precondition(reason::WORKSPACE_NOT_SERVED, err)
            }
            _ => DaemonError::internal(err),
        })?
        .ok_or_else(|| {
            DaemonError::precondition(
                reason::WORKSPACE_NOT_SERVED,
                format!(
                    "This jj-daemon doesn't serve workspace {} of repository {}",
                    workspace.workspace_name, workspace.repository_id
                ),
            )
        })?;
    let client_cwd = native_path(request.cwd.as_ref())
        .ok_or_else(|| DaemonError::invalid("CWD_REQUIRED", "cwd is required"))?;
    // The client resolved `-R` itself and named the workspace; `repository`
    // is not needed. Paths relative to the client's cwd mean the same thing
    // in the backing workspace; outside the client's workspace, they are
    // relative to its root.
    let client_cwd = client_cwd.canonicalize().unwrap_or(client_cwd);
    let cwd = match client_cwd.strip_prefix(&entry.client_root) {
        Ok(relative) => entry.backing_root.join(relative),
        Err(_) => entry.backing_root.clone(),
    };
    let workspace_root = entry.backing_root.clone();

    // Secondary workspaces store a pointer file at .jj/repo; the loader
    // resolves it to the shared repo directory.
    let repo_path = {
        use jj_lib::workspace::WorkspaceLoaderFactory as _;
        jj_lib::workspace::DefaultWorkspaceLoaderFactory
            .create(&workspace_root)
            .map_err(|err| DaemonError::precondition("NO_WORKSPACE", err))?
            .repo_path()
            .to_path_buf()
    };
    let ui = Ui::null();
    let mut config_env = ConfigEnv::from_environment();
    let mut raw = config_from_environment(default_config_layers());
    // The environment layers and user config come from the *request's*
    // environment, never the daemon's (a daemon started with JJ_USER or
    // JJ_CONFIG must not leak them into other commands).
    replace_env_base_layer(&mut raw, &request.environment)?;
    raw.as_mut().remove_layers(ConfigSource::EnvOverrides);
    config_env
        .reload_user_config(&mut raw)
        .map_err(DaemonError::config_load)?;
    load_request_user_config(&mut raw, &request.environment)?;
    config_env.reset_repo_path(&repo_path);
    config_env
        .reload_repo_config(&ui, &mut raw)
        .map_err(DaemonError::config_load)?;
    config_env.reset_workspace_path(&workspace_root);
    config_env
        .reload_workspace_config(&ui, &mut raw)
        .map_err(DaemonError::config_load)?;
    raw.as_mut().add_layer(env_layer(&request.environment)?);
    let mut config_args: Vec<(ConfigArgKind, String)> = Vec::new();
    for override_ in &request.config_overrides {
        match &override_.source {
            Some(v1alpha::config_override::Source::NameValue(nv)) => {
                config_args.push((ConfigArgKind::Item, format!("{}={}", nv.name, nv.value)));
            }
            Some(v1alpha::config_override::Source::File(path)) => {
                if let Some(path) = native_path(Some(path)) {
                    config_args.push((ConfigArgKind::File, path.to_string_lossy().into_owned()));
                }
            }
            None => {}
        }
    }
    let borrowed: Vec<(ConfigArgKind, &str)> = config_args
        .iter()
        .map(|(kind, text)| (*kind, text.as_str()))
        .collect();
    for layer in parse_config_args(&borrowed).map_err(DaemonError::invalid_debug)? {
        raw.as_mut().add_layer(layer);
    }
    let config = config_env
        .resolve_config(&raw)
        .map_err(DaemonError::config)?;
    let settings = UserSettings::from_config_and_home_dir(config.clone(), std::env::home_dir())
        .map_err(DaemonError::config)?;
    let expanded_args = expand_args(&config, &request.args)?;
    let attributes: Vec<(String, String)> = request
        .operation_attributes
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();

    let mut client_settings: HashMap<String, String> = HashMap::new();
    for key in [
        "ui.editor",
        "ui.color",
        "ui.paginate",
        "ui.pager",
        "ui.diff-editor",
    ] {
        if let Ok(value) = config.get::<String>(key) {
            client_settings.insert(key.to_owned(), value);
        }
    }
    let wire = v1alpha::Invocation {
        name,
        repository: format!("repositories/{}", workspace.repository_id),
        workspace: workspace.workspace_name.clone(),
        workspace_root: Some(v1alpha::NativePath {
            encoding: Some(v1alpha::native_path::Encoding::UnixBytes(
                entry.client_root.clone().into_os_string().into_vec(),
            )),
        }),
        expanded_args,
        client_settings,
        quiet: config.get::<bool>("ui.quiet").unwrap_or(false),
        warnings: Vec::new(),
        colors_toml: colors_toml(&config),
    };
    let at_operation = (!request.at_operation.is_empty()).then(|| request.at_operation.clone());
    Ok((
        Invocation {
            workspace,
            cwd,
            workspace_root,
            config,
            settings,
            at_operation,
            attributes,
            environment: request
                .environment
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
            created: Instant::now(),
            vfs: entry.kind == registry::Kind::Vfs,
        },
        wire,
    ))
}

/// The resolved `colors` table of `config` as TOML text, for
/// `Invocation.colors_toml`: each value merged over the layers, and the keys
/// in the order jj reads them, which breaks ties between colour rules. Empty
/// if `config` has no `colors` table.
fn colors_toml(config: &StackedConfig) -> String {
    let mut layer = ConfigLayer::empty(ConfigSource::Default);
    for key in config.table_keys("colors") {
        // A value jj can't read as a colour is sent as it is: jj then
        // reports it when it reads the colours, as stock jj does.
        if let Ok(value) = config.get_value(["colors", key]) {
            layer
                .set_value(["colors", key], value)
                .expect("a key under the colors table should be settable");
        }
    }
    layer.data.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shared_backing_workspace_is_not_served() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        // Two workspaces on one backing workspace, as written by hand.
        std::fs::write(
            &registry_path,
            r#"
            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "a"
            backing_root = "/srv/backing"
            client_root = "/home/user/a"

            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "b"
            backing_root = "/srv/backing"
            client_root = "/home/user/b"
            "#,
        )
        .unwrap();
        let request = v1alpha::ResolveInvocationRequest {
            workspace: Some(v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "a".to_owned(),
            }),
            ..Default::default()
        };
        let Err(err) = resolve(&request, "name".to_owned(), &registry_path) else {
            panic!("resolved a workspace sharing its backing workspace");
        };
        assert_eq!(err.code, tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(err.reason, reason::WORKSPACE_NOT_SERVED, "{err:?}");
        assert!(
            err.message.contains("remove one of them from"),
            "{}",
            err.message
        );
    }

    /// A workspace the registry doesn't list, also when the registry lists
    /// another workspace of the repository, or doesn't exist yet.
    #[test]
    fn test_unregistered_workspace_is_not_served() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        let request = v1alpha::ResolveInvocationRequest {
            workspace: Some(v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "b".to_owned(),
            }),
            ..Default::default()
        };
        for registry in [
            None,
            Some(
                r#"
                [[workspace]]
                repository_id = "repo-1"
                workspace_name = "a"
                backing_root = "/srv/backing"
                client_root = "/home/user/a"
                "#,
            ),
        ] {
            if let Some(registry) = registry {
                std::fs::write(&registry_path, registry).unwrap();
            }
            let Err(err) = resolve(&request, "name".to_owned(), &registry_path) else {
                panic!("resolved an unregistered workspace");
            };
            assert_eq!(err.code, tonic::Code::FailedPrecondition, "{err:?}");
            assert_eq!(err.reason, reason::WORKSPACE_NOT_SERVED, "{err:?}");
            assert_eq!(
                err.message,
                "This jj-daemon doesn't serve workspace b of repository repo-1"
            );
        }
    }

    #[test]
    fn test_invalid_entry_is_not_served() {
        let temp_dir = tempfile::tempdir().unwrap();
        let registry_path = temp_dir.path().join("workspaces.toml");
        std::fs::write(
            &registry_path,
            r#"
            [[workspace]]
            repository_id = "repo-1"
            workspace_name = "a"
            backing_root = "/srv/backing"
            client_root = "/home/user/a"
            kind = "fuse"
            "#,
        )
        .unwrap();
        let request = v1alpha::ResolveInvocationRequest {
            workspace: Some(v1alpha::WorkspaceRef {
                repository_id: "repo-1".to_owned(),
                workspace_name: "a".to_owned(),
            }),
            ..Default::default()
        };
        let Err(err) = resolve(&request, "name".to_owned(), &registry_path) else {
            panic!("resolved an invalid entry");
        };
        assert_eq!(err.code, tonic::Code::FailedPrecondition, "{err:?}");
        assert_eq!(err.reason, reason::WORKSPACE_NOT_SERVED, "{err:?}");
        assert!(err.message.contains("is unknown"), "{}", err.message);
    }

    /// The client, adding `colors_toml` as one layer above jj's defaults,
    /// reads the same colour rules as jj-daemon: the same keys in the same
    /// order, each value merged over the layers.
    #[test]
    fn test_colors_toml() {
        let layer = |source, text| ConfigLayer::parse(source, text).unwrap();
        let mut config = StackedConfig::empty();
        config.add_layer(layer(
            ConfigSource::Default,
            r#"
            colors.error = "red"
            colors."commit_id prefix" = { fg = "blue", bold = true }
            "#,
        ));
        config.add_layer(layer(
            ConfigSource::User,
            r#"
            colors."commit_id prefix" = { bold = false }
            colors."my label" = "green"
            "#,
        ));
        let text = colors_toml(&config);

        let mut client = StackedConfig::empty();
        client.add_layer(layer(ConfigSource::Default, "colors.error = \"red\""));
        client.add_layer(layer(ConfigSource::User, &text));
        let rules = |config: &StackedConfig| -> Vec<(String, String)> {
            config
                .table_keys("colors")
                .map(|key| {
                    // Without whitespace, which differs between layers.
                    let value = config.get_value(["colors", key]).unwrap().to_string();
                    (key.to_owned(), value.split_whitespace().collect())
                })
                .collect()
        };
        assert_eq!(rules(&client), rules(&config));
        assert_eq!(
            rules(&client),
            [
                ("error".to_owned(), "\"red\"".to_owned()),
                (
                    "commit_id prefix".to_owned(),
                    "{fg=\"blue\",bold=false}".to_owned()
                ),
                ("my label".to_owned(), "\"green\"".to_owned()),
            ]
        );

        assert_eq!(colors_toml(&StackedConfig::empty()), "");
    }
}
