//! Install RelayDB's scoped stdio integration and bundled Agent Skills.
#![forbid(unsafe_code)]

mod bundle;
mod config;
mod files;

use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    env, io,
    path::{Component, Path, PathBuf},
};

#[derive(Args)]
pub struct AgentArgs {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List local client adapters and the portable integration.
    ListClients,
    /// Print credential-free stdio settings for any MCP client.
    Config,
    /// Configure stdio MCP and the bundled skills.
    Install(Install),
    /// Inspect configuration ownership and file integrity.
    Status(Inspect),
    /// Inspect configuration, binary discovery and credential environment.
    Doctor(Inspect),
    /// Remove owned, unchanged files and the owned server entry.
    Uninstall(Inspect),
}

#[derive(Copy, Clone, PartialEq, Eq, ValueEnum)]
enum Client {
    Codex,
    ClaudeCode,
    Cursor,
    Opencode,
    Portable,
}

const CLIENT_ADAPTERS: [Client; 4] = [
    Client::Codex,
    Client::ClaudeCode,
    Client::Cursor,
    Client::Opencode,
];

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Scope {
    Project,
    User,
}

#[derive(Args)]
struct Location {
    #[arg(long, value_enum, default_value = "project")]
    scope: Scope,
    /// Project directory. Defaults to the working directory.
    #[arg(long)]
    project: Option<PathBuf>,
    /// OpenCode major schema. With no flag, use the receipt or inspect opencode --version.
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=2))]
    opencode_major: Option<u8>,
    /// Portable skill directory. Relative paths are resolved under the selected scope.
    #[arg(long, requires = "client")]
    skills_dir: Option<PathBuf>,
}

#[derive(Args)]
struct Install {
    #[arg(long, value_enum)]
    client: Client,
    #[command(flatten)]
    location: Location,
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
struct Inspect {
    /// Restrict inspection or removal to this client.
    #[arg(long, value_enum)]
    client: Option<Client>,
    #[command(flatten)]
    location: Location,
    #[arg(long)]
    dry_run: bool,
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

impl Client {
    fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::ClaudeCode => "claude-code",
            Self::Cursor => "cursor",
            Self::Opencode => "opencode",
            Self::Portable => "portable",
        }
    }
    fn bin(self) -> Option<&'static str> {
        match self {
            Self::ClaudeCode => Some("claude"),
            Self::Portable => None,
            _ => Some(self.name()),
        }
    }
    fn entry(self) -> Value {
        match self {
            Self::Codex => {
                json!({"command":"relaydb","args":["mcp","stdio"],"env_vars":["RELAYDB_API_KEY","RELAYDB_URL"]})
            }
            Self::ClaudeCode => {
                json!({"type":"stdio","command":"relaydb","args":["mcp","stdio"],"env":{"RELAYDB_API_KEY":"${RELAYDB_API_KEY}","RELAYDB_URL":"${RELAYDB_URL:-http://127.0.0.1:7400}"}})
            }
            Self::Cursor => {
                json!({"command":"relaydb","args":["mcp","stdio"],"env":{"RELAYDB_API_KEY":"${env:RELAYDB_API_KEY}","RELAYDB_URL":"${env:RELAYDB_URL}"}})
            }
            Self::Opencode => {
                json!({"type":"local","command":["relaydb","mcp","stdio"],"environment":{"RELAYDB_API_KEY":"{env:RELAYDB_API_KEY}"}})
            }
            Self::Portable => json!({"command":"relaydb","args":["mcp","stdio"]}),
        }
    }
}

/// The receipt includes no arbitrary target filenames or credentials.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u8,
    major: u8,
    skills: BTreeMap<String, Vec<String>>,
    created_directories: Vec<String>,
    installed_hash: String,
    original_hash: Option<String>,
}

struct Environment {
    home: PathBuf,
    project: PathBuf,
    codex_home: Option<PathBuf>,
    xdg: Option<PathBuf>,
    claude_dir: Option<PathBuf>,
}
impl Environment {
    fn load(loc: &Location) -> io::Result<Self> {
        if loc.scope == Scope::User && loc.project.is_some() {
            return Err(invalid("--project requires --scope project"));
        }
        let home = env::var_os("HOME")
            .or_else(|| env::var_os("USERPROFILE"))
            .ok_or_else(|| invalid("home directory unavailable"))?;
        let project = loc
            .project
            .clone()
            .unwrap_or(env::current_dir()?)
            .canonicalize()?;
        if !project.is_dir() {
            return Err(invalid("project must be an existing directory"));
        }
        Ok(Self {
            home: PathBuf::from(home).canonicalize()?,
            project,
            codex_home: env::var_os("CODEX_HOME").map(PathBuf::from),
            xdg: env::var_os("XDG_CONFIG_HOME").map(PathBuf::from),
            claude_dir: env::var_os("CLAUDE_CONFIG_DIR").map(PathBuf::from),
        })
    }
}

struct Paths {
    config: PathBuf,
    skills: PathBuf,
    state: PathBuf,
    receipt: PathBuf,
}

impl Paths {
    fn new(env: &Environment, loc: &Location, client: Client) -> io::Result<Self> {
        let state = env.home.join(".relaydb/agent-installer");
        let (root, user) = match loc.scope {
            Scope::Project => (&env.project, false),
            Scope::User => (&env.home, true),
        };
        let (config, skills) = match client {
            Client::Codex => {
                let dir = if user {
                    env.codex_home
                        .clone()
                        .unwrap_or_else(|| root.join(".codex"))
                } else {
                    root.join(".codex")
                };
                (dir.join("config.toml"), root.join(".agents/skills"))
            }
            Client::ClaudeCode if user && env.claude_dir.is_some() => {
                let dir = env.claude_dir.as_ref().expect("custom Claude directory");
                (dir.join(".claude.json"), dir.join("skills"))
            }
            Client::ClaudeCode => (
                root.join(if user { ".claude.json" } else { ".mcp.json" }),
                root.join(".claude/skills"),
            ),
            Client::Cursor => (root.join(".cursor/mcp.json"), root.join(".cursor/skills")),
            Client::Opencode => {
                let dir = if user {
                    env.xdg
                        .clone()
                        .unwrap_or_else(|| root.join(".config"))
                        .join("opencode")
                } else {
                    root.clone()
                };
                let mut candidates = vec![dir.join("opencode.json"), dir.join("opencode.jsonc")];
                if !user {
                    candidates.extend([
                        dir.join(".opencode/opencode.json"),
                        dir.join(".opencode/opencode.jsonc"),
                    ]);
                }
                let skills = if user {
                    dir.join("skills")
                } else {
                    dir.join(".opencode/skills")
                };
                // A missing config can be the interrupted target of an earlier installation.
                // The receipt is tied to a verified, fixed candidate path.
                let mut selected = None;
                for path in &candidates {
                    files::check(path)?;
                    if (path.try_exists()?
                        || files::read(&receipt_path(&state, client, path, &skills))?.is_some())
                        && selected.replace(path.clone()).is_some()
                    {
                        return Err(invalid(
                            "multiple OpenCode configuration files; choose one active file before installing",
                        ));
                    }
                }
                (selected.unwrap_or_else(|| candidates[0].clone()), skills)
            }
            Client::Portable => (
                root.join(".relaydb/mcp.json"),
                portable_skills(root, loc.skills_dir.as_deref())?,
            ),
        };
        if skills.starts_with(&config) {
            return Err(invalid(
                "skill directory overlaps the MCP configuration file",
            ));
        }
        files::check(&config)?;
        files::check(&skills)?;
        let receipt = receipt_path(&state, client, &config, &skills);
        Ok(Self {
            config,
            skills,
            state,
            receipt,
        })
    }
}

fn portable_skills(root: &Path, requested: Option<&Path>) -> io::Result<PathBuf> {
    let Some(path) = requested else {
        return Ok(root.join(".agents/skills"));
    };
    if path.components().any(|part| part == Component::ParentDir)
        || (!path.is_absolute()
            && matches!(
                path.components().next(),
                Some(Component::Prefix(_) | Component::RootDir)
            ))
    {
        return Err(invalid("--skills-dir requires a normalized path"));
    }
    Ok(root.join(path).components().collect())
}

fn receipt_path(state: &Path, client: Client, config: &Path, skills: &Path) -> PathBuf {
    let mut identity = Sha256::new();
    identity.update(client.name().as_bytes());
    identity.update(config.as_os_str().as_encoded_bytes());
    identity.update([0]);
    identity.update(skills.as_os_str().as_encoded_bytes());
    state.join(format!("{:x}.json", identity.finalize()))
}

fn on_path(name: &str) -> Option<PathBuf> {
    let name = format!("{}{}", name, std::env::consts::EXE_SUFFIX);
    env::split_paths(&env::var_os("PATH")?)
        .filter(|p| p.is_absolute())
        .map(|p| p.join(&name))
        .find(|p| {
            let Ok(m) = p.metadata() else { return false };
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if m.permissions().mode() & 0o111 == 0 {
                    return false;
                }
            }
            m.is_file()
        })
}

fn opencode_major() -> io::Result<u8> {
    use std::{
        io::Read,
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    let executable = on_path("opencode")
        .ok_or_else(|| invalid("opencode is not on PATH; specify --opencode-major 1 or 2"))?;
    let mut child = Command::new(executable)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let start = Instant::now();
    loop {
        if let Some(exit) = child.try_wait()? {
            if !exit.success() {
                break;
            }
            let mut output = String::new();
            child
                .stdout
                .take()
                .expect("stdout piped")
                .take(128)
                .read_to_string(&mut output)?;
            let major = output
                .trim()
                .trim_start_matches('v')
                .split('.')
                .next()
                .and_then(|s| s.parse::<u8>().ok());
            if let Some(n @ (1 | 2)) = major {
                return Ok(n);
            }
            break;
        }
        if start.elapsed() >= Duration::from_secs(6) {
            let _ = child.kill();
            let _ = child.wait();
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    Err(invalid(
        "unrecognized OpenCode version; specify --opencode-major 1 or 2",
    ))
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Action {
    Install,
    Uninstall,
    Status,
    Doctor,
}

pub fn run(args: AgentArgs) -> io::Result<Value> {
    let (action, client, loc, dry) = match args.command {
        Command::ListClients => {
            let clients: Vec<_> = CLIENT_ADAPTERS.iter().map(|c| {
                json!({"id":c.name(),"executable":c.bin().and_then(on_path),"scopes":["project","user"],"transport":"stdio"})
            }).collect();
            return Ok(
                json!({"clients":clients,"portable":{"id":"portable","scopes":["project","user"],"transport":"stdio"}}),
            );
        }
        Command::Config => return Ok(json!({"mcpServers":{"relaydb":Client::Portable.entry()}})),
        Command::Install(x) => (Action::Install, Some(x.client), x.location, x.dry_run),
        Command::Uninstall(x) => (Action::Uninstall, x.client, x.location, x.dry_run),
        Command::Status(x) => (Action::Status, x.client, x.location, true),
        Command::Doctor(x) => (Action::Doctor, x.client, x.location, true),
    };
    if loc.skills_dir.is_some() && client != Some(Client::Portable) {
        return Err(invalid("--skills-dir requires --client portable"));
    }
    let env = Environment::load(&loc)?;
    if let Some(c) = client {
        return operate(action, c, &loc, &env, dry);
    }
    if action == Action::Uninstall {
        let mut managed = Vec::new();
        for c in CLIENT_ADAPTERS.into_iter().chain([Client::Portable]) {
            let paths = Paths::new(&env, &loc, c)?;
            if files::read(&paths.receipt)?.is_some() {
                managed.push(c);
            }
        }
        return match managed.as_slice() {
            [] => Ok(json!({"changed":false,"managed":false})),
            [c] => operate(action, *c, &loc, &env, dry),
            _ => Err(invalid("multiple managed clients; select --client")),
        };
    }
    let report = |c: Client| {
        operate(action, c, &loc, &env, dry)
            .unwrap_or_else(|e| json!({"client":c.name(),"healthy":false,"error":e.to_string()}))
    };
    let reports: Vec<_> = CLIENT_ADAPTERS.into_iter().map(report).collect();
    Ok(json!({"clients":reports,"portable":report(Client::Portable)}))
}

struct Change {
    path: PathBuf,
    before: Option<String>,
    after: Option<String>,
}

fn operate(
    action: Action,
    client: Client,
    loc: &Location,
    env: &Environment,
    dry: bool,
) -> io::Result<Value> {
    let _lock = if dry {
        None
    } else {
        Some(files::lock(&env.home.join(".relaydb/agent-installer"))?)
    };
    let paths = Paths::new(env, loc, client)?;
    let receipt_text = files::read(&paths.receipt)?;
    let previous: Option<Receipt> = receipt_text
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| invalid("invalid ownership receipt"))?;
    if previous.as_ref().is_some_and(|r| r.version != 1) {
        return Err(invalid("unsupported installation receipt version"));
    }
    let source = files::read(&paths.config)?;
    let major = match (client, previous.as_ref(), loc.opencode_major) {
        (Client::Opencode, Some(r), Some(n)) if r.major != n => {
            return Err(invalid(
                "uninstall using the previous OpenCode major before switching schemas",
            ));
        }
        (Client::Opencode, Some(r), None)
            if matches!(action, Action::Install | Action::Doctor)
                && on_path("opencode").is_some()
                && opencode_major()? != r.major =>
        {
            return Err(invalid(
                "installed OpenCode major differs from the receipt; uninstall before switching schemas",
            ));
        }
        (Client::Opencode, Some(r), _) => r.major,
        (Client::Opencode, _, Some(n)) => n,
        (Client::Opencode, _, None) if action == Action::Install || source.is_some() => {
            opencode_major()?
        }
        _ => 1,
    };
    let expected = client.entry();
    let comments =
        paths.config.extension().is_some_and(|x| x == "jsonc") || client == Client::Cursor;
    let entry = config::edit(client, major, source.as_deref(), &expected, comments)?;
    let config_state = match (&entry.existing, &previous) {
        (None, _) => "missing",
        (Some(_), None) => "unmanaged",
        (Some(v), Some(_)) if v == &expected => "owned",
        _ => "modified",
    };

    let mut changes = Vec::new();
    let mut skill_states = BTreeMap::new();
    let mut hashes = BTreeMap::new();
    let mut created_directories = previous
        .as_ref()
        .map(|r| r.created_directories.clone())
        .unwrap_or_default();
    let mut conflicts = Vec::new();
    let mut preserved = Vec::new();
    for &(name, content) in bundle::SKILLS {
        let path = paths.skills.join(name).join("SKILL.md");
        let before = files::read(&path)?;
        if action == Action::Install
            && !path.parent().expect("skill parent").try_exists()?
            && !created_directories.iter().any(|n| n == name)
        {
            created_directories.push(name.to_owned());
        }
        let before_hash = before.as_ref().map(|s| digest(s.as_bytes()));
        let owned_hashes = previous.as_ref().and_then(|r| r.skills.get(name));
        let state = match (&before_hash, owned_hashes) {
            (None, _) => "missing",
            (Some(_), None) => "unmanaged",
            (Some(hash), Some(accepted)) if accepted.contains(hash) => "owned",
            _ => "modified",
        };
        skill_states.insert(name, state);
        let mut accepted = vec![digest(content.as_bytes())];
        if state == "owned"
            && let Some(hash) = before_hash
            && !accepted.contains(&hash)
        {
            accepted.push(hash);
        }
        hashes.insert(name.to_owned(), accepted);
        let after = match (action, state) {
            (Action::Install, "modified" | "unmanaged") => {
                conflicts.push(path);
                continue;
            }
            (Action::Install, _) => Some(content.to_owned()),
            (Action::Uninstall, "owned") => None,
            (Action::Uninstall, "modified" | "unmanaged") => {
                preserved.push(path);
                continue;
            }
            _ => continue,
        };
        if before != after {
            changes.push(Change {
                path,
                before,
                after,
            });
        }
    }

    let mut report = json!({"client":client.name(),"config":paths.config,"skills":paths.skills,"managed":previous.is_some(),"config_state":config_state,"skill_states":skill_states});
    if matches!(action, Action::Status | Action::Doctor) {
        if action == Action::Doctor {
            let credential = std::env::var_os("RELAYDB_API_KEY").is_some_and(|v| !v.is_empty());
            let url_ready = client != Client::Cursor
                || std::env::var_os("RELAYDB_URL").is_some_and(|v| !v.is_empty());
            let launcher = on_path("relaydb");
            let binary = client.bin().and_then(on_path);
            report["healthy"] = json!(
                credential
                    && url_ready
                    && launcher.is_some()
                    && (client == Client::Portable || binary.is_some())
                    && config_state == "owned"
                    && skill_states.values().all(|s| *s == "owned")
            );
            report["checks"] = json!({"relaydb_binary":launcher,"client_binary":binary,"credential_present":credential,"endpoint_environment_ready":url_ready});
        }
        return Ok(report);
    }
    report = json!({"client":client.name(),"config":paths.config,"skills":paths.skills,"previously_managed":previous.is_some()});
    if action == Action::Install && matches!(config_state, "modified" | "unmanaged") {
        conflicts.push(paths.config.clone());
    }
    if !conflicts.is_empty() {
        return Err(invalid(format!(
            "existing or modified files require owner review: {}",
            conflicts
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    if action == Action::Uninstall && previous.is_none() {
        report["changed"] = json!(false);
        return Ok(report);
    }

    let mut target = source.clone();
    let mut config_diff = Value::Null;
    if action == Action::Install && entry.existing.is_none() {
        target = Some(entry.installed);
        config_diff = json!({"operation":"add","entry":"relaydb","value":expected});
    } else if action == Action::Uninstall {
        if config_state == "owned" {
            let receipt = previous.as_ref().expect("owned entry");
            target = if source
                .as_ref()
                .is_some_and(|s| digest(s.as_bytes()) == receipt.installed_hash)
            {
                match &receipt.original_hash {
                    None => None,
                    Some(hash)
                        if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) =>
                    {
                        let saved =
                            files::read(&paths.state.join("backups").join(format!("{hash}.bak")))?
                                .ok_or_else(|| {
                                    invalid("original configuration backup is missing")
                                })?;
                        if digest(saved.as_bytes()) != *hash {
                            return Err(invalid("original configuration backup hash mismatch"));
                        }
                        Some(saved)
                    }
                    Some(_) => return Err(invalid("invalid backup receipt")),
                }
            } else {
                Some(entry.removed)
            };
            config_diff = json!({"operation":"remove","entry":"relaydb","value":expected});
        } else if config_state == "modified" {
            preserved.push(paths.config.clone());
        }
    }
    let config_changed = source != target;
    report["configuration_diff"] = config_diff;
    report["skill_changes"] = json!(changes.iter().map(|c| &c.path).collect::<Vec<_>>());
    report["preserved"] = json!(preserved);
    report["dry_run"] = json!(dry);
    let changed = config_changed
        || !changes.is_empty()
        || (action == Action::Uninstall && previous.is_some());
    report["changed"] = json!(changed);
    if dry || !changed {
        return Ok(report);
    }
    if config_changed && let Some(text) = source.as_deref() {
        report["backup"] = json!(files::backup(&paths.state, text)?);
    }

    // Write the receipt before new files. A retry after interruption can finish or uninstall them.
    // Existing hashes remain valid until every versioned skill has been replaced.
    let staged = if action == Action::Install {
        let receipt = Receipt {
            version: 1,
            major,
            skills: hashes,
            created_directories: created_directories.clone(),
            installed_hash: previous
                .as_ref()
                .map(|r| r.installed_hash.clone())
                .unwrap_or_else(|| digest(target.as_deref().unwrap_or_default().as_bytes())),
            original_hash: previous
                .as_ref()
                .map(|r| r.original_hash.clone())
                .unwrap_or_else(|| source.as_ref().map(|s| digest(s.as_bytes()))),
        };
        let encoded = serde_json::to_string_pretty(&receipt)?;
        files::replace(&paths.receipt, receipt_text.as_deref(), Some(&encoded))?;
        Some((receipt, encoded))
    } else {
        None
    };
    for change in changes {
        files::replace(
            &change.path,
            change.before.as_deref(),
            change.after.as_deref(),
        )?;
        if change.after.is_none()
            && let Some(dir) = change.path.parent()
            && created_directories
                .iter()
                .any(|name| dir.file_name().is_some_and(|v| v == name.as_str()))
        {
            // Never recursively delete a package containing user-created files.
            let _ = files::remove_empty_dir(dir);
        }
    }
    files::replace(&paths.config, source.as_deref(), target.as_deref())?;
    if let Some((mut receipt, encoded)) = staged {
        for accepted in receipt.skills.values_mut() {
            accepted.truncate(1);
        }
        files::replace(
            &paths.receipt,
            Some(&encoded),
            Some(&serde_json::to_string_pretty(&receipt)?),
        )?;
    } else {
        files::replace(&paths.receipt, receipt_text.as_deref(), None)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests;
