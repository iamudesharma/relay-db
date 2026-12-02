use super::*;
use std::fs;
use tempfile::TempDir;

struct Fixture {
    _dir: TempDir,
    env: Environment,
    location: Location,
}
impl Fixture {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let project = dir.path().join("repo");
        let home = dir.path().join("home");
        fs::create_dir(&project).unwrap();
        fs::create_dir(&home).unwrap();
        Self {
            env: Environment {
                home: home.canonicalize().unwrap(),
                project: project.canonicalize().unwrap(),
                codex_home: None,
                xdg: None,
                claude_dir: None,
            },
            location: Location {
                scope: Scope::Project,
                project: None,
                opencode_major: Some(1),
                skills_dir: None,
            },
            _dir: dir,
        }
    }
    fn paths(&self, c: Client) -> Paths {
        Paths::new(&self.env, &self.location, c).unwrap()
    }
    fn act(&self, c: Client, action: Action, dry: bool) -> io::Result<Value> {
        operate(action, c, &self.location, &self.env, dry)
    }
}

#[test]
fn round_trip_preserves_each_client_config_and_personal_files() {
    for (c, major, initial) in [
        (
            Client::Portable,
            1,
            "{\"mcpServers\":{\"other\":{\"command\":\"keep\"}}}\n",
        ),
        (
            Client::Codex,
            1,
            "# keep\nmodel = 'custom'\n[mcp_servers.other]\ncommand = 'keep'\n",
        ),
        (
            Client::ClaudeCode,
            1,
            "{ \"theme\": \"dark\", \"mcpServers\": {\"other\":{\"env\":{\"KEY\":\"sensitive-test-string\"}}}}\n",
        ),
        (
            Client::Cursor,
            1,
            "{\n// keep my comment\n\"mcpServers\": {\"other\":{\"command\":\"keep\"},},\n}\n",
        ),
        (
            Client::Opencode,
            1,
            "{\"mcp\":{\"other\":{\"type\":\"local\",\"command\":[\"keep\"]}}}\n",
        ),
        (
            Client::Opencode,
            2,
            "{\"mcp\":{\"servers\":{\"other\":{\"type\":\"local\",\"command\":[\"keep\"]}}}}\n",
        ),
    ] {
        let mut f = Fixture::new();
        f.location.opencode_major = Some(major);
        let paths = f.paths(c);
        fs::create_dir_all(paths.config.parent().unwrap()).unwrap();
        fs::write(&paths.config, initial).unwrap();
        let plan = f.act(c, Action::Install, true).unwrap();
        assert!(!plan.to_string().contains("sensitive-test-string"));
        assert!(plan["changed"].as_bool().unwrap());
        assert!(!paths.skills.exists());
        assert!(!paths.state.exists());
        assert_eq!(fs::read_to_string(&paths.config).unwrap(), initial);
        let installed = f.act(c, Action::Install, false).unwrap();
        assert_eq!(
            fs::read_to_string(installed["backup"].as_str().unwrap()).unwrap(),
            initial
        );
        let current = fs::read_to_string(&paths.config).unwrap();
        assert!(current.contains("other"));
        if initial.contains("// keep") {
            assert!(current.contains("// keep"));
        }
        assert_eq!(f.act(c, Action::Install, false).unwrap()["changed"], false);
        assert_eq!(
            f.act(c, Action::Status, true).unwrap()["config_state"],
            "owned"
        );
        assert_eq!(
            fs::read_to_string(paths.skills.join("relaydb/SKILL.md")).unwrap(),
            bundle::SKILLS[0].1
        );
        let personal = paths.skills.join("relaydb/notes.md");
        fs::write(&personal, "personal").unwrap();
        f.act(c, Action::Uninstall, false).unwrap();
        assert_eq!(fs::read_to_string(&paths.config).unwrap(), initial);
        assert_eq!(fs::read_to_string(personal).unwrap(), "personal");
        assert!(!paths.skills.join("relaydb/SKILL.md").exists());
        assert_eq!(
            f.act(c, Action::Uninstall, false).unwrap()["changed"],
            false
        );
    }
}

#[test]
fn refuses_collisions_and_preserves_post_install_edits() {
    let f = Fixture::new();
    let paths = f.paths(Client::ClaudeCode);
    fs::write(
        &paths.config,
        "{\"mcpServers\":{\"relaydb\":{\"command\":\"custom\"}}}",
    )
    .unwrap();
    assert!(f.act(Client::ClaudeCode, Action::Install, false).is_err());
    assert!(!paths.receipt.exists());
    assert!(!paths.skills.exists());
    fs::remove_file(&paths.config).unwrap();
    f.act(Client::ClaudeCode, Action::Install, false).unwrap();
    let mut current: Value =
        serde_json::from_str(&fs::read_to_string(&paths.config).unwrap()).unwrap();
    current["mcpServers"]["other"] = json!({"command":"edited"});
    fs::write(&paths.config, current.to_string()).unwrap();
    let skill = paths.skills.join("relaydb/SKILL.md");
    fs::write(&skill, "updated locally").unwrap();
    assert!(f.act(Client::ClaudeCode, Action::Install, false).is_err());
    let removed = f.act(Client::ClaudeCode, Action::Uninstall, false).unwrap();
    assert_eq!(removed["preserved"], json!([skill]));
    assert_eq!(fs::read_to_string(skill).unwrap(), "updated locally");
    let remaining: Value =
        serde_json::from_str(&fs::read_to_string(&paths.config).unwrap()).unwrap();
    assert_eq!(
        remaining,
        json!({"mcpServers":{"other":{"command":"edited"}}})
    );
}

#[test]
fn manual_matching_entry_is_never_claimed_even_when_identical() {
    let f = Fixture::new();
    let p = f.paths(Client::ClaudeCode);
    fs::write(
        &p.config,
        json!({"mcpServers":{"relaydb":Client::ClaudeCode.entry()}}).to_string(),
    )
    .unwrap();
    assert!(f.act(Client::ClaudeCode, Action::Install, false).is_err());
    assert_eq!(
        f.act(Client::ClaudeCode, Action::Uninstall, false).unwrap()["changed"],
        false
    );
    assert!(fs::read_to_string(p.config).unwrap().contains("relaydb"));
}

#[test]
fn an_interrupted_install_resumes_without_losing_the_original_config() {
    let f = Fixture::new();
    let p = f.paths(Client::Codex);
    fs::create_dir_all(p.config.parent().unwrap()).unwrap();
    let original = "# existing settings\nmodel='example'\n";
    fs::write(&p.config, original).unwrap();
    f.act(Client::Codex, Action::Install, false).unwrap();
    fs::remove_file(p.skills.join("relaydb-memory/SKILL.md")).unwrap();
    fs::write(&p.config, original).unwrap();
    assert_eq!(
        f.act(Client::Codex, Action::Install, false).unwrap()["changed"],
        true
    );
    f.act(Client::Codex, Action::Uninstall, false).unwrap();
    assert_eq!(fs::read_to_string(p.config).unwrap(), original);
}

#[test]
fn existing_jsonc_is_the_only_selected_opencode_target() {
    let f = Fixture::new();
    let jsonc = f.env.project.join("opencode.jsonc");
    fs::write(&jsonc, "{ // config\n  \"theme\":\"dark\",\n}\n").unwrap();
    f.act(Client::Opencode, Action::Install, false).unwrap();
    assert!(fs::read_to_string(&jsonc).unwrap().contains("// config"));
    assert!(!f.env.project.join("opencode.json").exists());
    fs::write(f.env.project.join("opencode.json"), "{}").unwrap();
    assert!(f.act(Client::Opencode, Action::Install, true).is_err());
}

#[cfg(unix)]
#[test]
fn rejects_symlinked_targets_and_preserves_private_backups() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let f = Fixture::new();
    let p = f.paths(Client::ClaudeCode);
    let outside = f.env.home.join("untouched");
    fs::write(&outside, "{}").unwrap();
    symlink(&outside, &p.config).unwrap();
    assert!(f.act(Client::ClaudeCode, Action::Install, false).is_err());
    fs::remove_file(&p.config).unwrap();
    fs::write(&p.config, "{}").unwrap();
    let result = f.act(Client::ClaudeCode, Action::Install, false).unwrap();
    let meta = fs::metadata(result["backup"].as_str().unwrap()).unwrap();
    assert_eq!(meta.permissions().mode() & 0o077, 0);
}

#[test]
fn user_and_project_destinations_match_documented_scopes() {
    let mut f = Fixture::new();
    for (client, config, skills) in [
        (Client::Portable, ".relaydb/mcp.json", ".agents/skills"),
        (Client::Codex, ".codex/config.toml", ".agents/skills"),
        (Client::ClaudeCode, ".claude.json", ".claude/skills"),
        (Client::Cursor, ".cursor/mcp.json", ".cursor/skills"),
        (
            Client::Opencode,
            ".config/opencode/opencode.json",
            ".config/opencode/skills",
        ),
    ] {
        f.location.scope = Scope::User;
        let p = f.paths(client);
        assert_eq!(p.config, f.env.home.join(config));
        assert_eq!(p.skills, f.env.home.join(skills));
    }
}

#[test]
fn portable_settings_and_custom_packages_are_usable_without_a_client_adapter() {
    let mut f = Fixture::new();
    assert_eq!(
        f.paths(Client::Portable).skills,
        f.env.project.join(".agents/skills")
    );
    f.location.skills_dir = Some("custom/skills".into());
    let p = f.paths(Client::Portable);
    assert_eq!(p.skills, f.env.project.join("custom/skills"));
    f.location.skills_dir = Some(p.skills.clone());
    assert_eq!(f.paths(Client::Portable).receipt, p.receipt);

    let raw = run(AgentArgs {
        command: Command::Config,
    })
    .unwrap();
    assert_eq!(
        raw,
        json!({"mcpServers":{"relaydb":{"command":"relaydb","args":["mcp","stdio"]}}})
    );
    f.act(Client::Portable, Action::Install, false).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&fs::read_to_string(&p.config).unwrap()).unwrap(),
        raw
    );
    assert_eq!(
        fs::read_dir(&p.skills).unwrap().count(),
        bundle::SKILLS.len()
    );
    f.act(Client::Portable, Action::Uninstall, false).unwrap();
    assert!(!p.config.exists());
    assert_eq!(fs::read_dir(&p.skills).unwrap().count(), 0);

    f.location.skills_dir = Some(".relaydb/mcp.json/skills".into());
    assert!(f.act(Client::Portable, Action::Install, true).is_err());
    f.location.skills_dir = Some("../outside/skills".into());
    assert!(f.act(Client::Portable, Action::Install, true).is_err());
}

#[test]
fn invalid_config_is_rejected_without_disclosing_values() {
    let f = Fixture::new();
    let p = f.paths(Client::ClaudeCode);
    for raw in [
        "{\"secret-value\":",
        "{\"mcpServers\":false}",
        "{\"mcpServers\":{},\"mcpServers\":{}}",
    ] {
        fs::write(&p.config, raw).unwrap();
        let e = f
            .act(Client::ClaudeCode, Action::Install, false)
            .unwrap_err();
        assert!(!e.to_string().contains("secret-value"));
        assert_eq!(fs::read_to_string(&p.config).unwrap(), raw);
        assert!(!p.skills.exists());
    }
}

#[test]
fn repairs_missing_nondefault_opencode_file_at_its_original_path() {
    let f = Fixture::new();
    let config = f.env.project.join("opencode.jsonc");
    fs::write(&config, "{}").unwrap();
    f.act(Client::Opencode, Action::Install, false).unwrap();
    fs::remove_file(&config).unwrap();
    f.act(Client::Opencode, Action::Install, false).unwrap();
    assert!(config.is_file());
    assert!(!f.env.project.join("opencode.json").exists());
}

#[test]
fn preexisting_empty_skill_directory_survives_removal() {
    let f = Fixture::new();
    let p = f.paths(Client::Codex);
    fs::create_dir_all(p.skills.join("relaydb-memory")).unwrap();
    f.act(Client::Codex, Action::Install, false).unwrap();
    f.act(Client::Codex, Action::Uninstall, false).unwrap();
    assert!(p.skills.join("relaydb-memory").is_dir());
    assert!(!p.skills.join("relaydb-query").exists());
}

#[cfg(unix)]
#[test]
fn refusing_redirected_parent_applies_to_reads_writes_and_cleanup() {
    use std::os::unix::fs::symlink;
    let f = Fixture::new();
    let outside = f.env.home.join("files");
    let inside = f.env.project.join("linked");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("SKILL.md"), "external").unwrap();
    fs::create_dir(outside.join("empty")).unwrap();
    symlink(&outside, &inside).unwrap();
    assert!(files::read(&inside.join("SKILL.md")).is_err());
    assert!(
        files::replace(
            &inside.join("SKILL.md"),
            Some("external"),
            Some("different")
        )
        .is_err()
    );
    assert!(files::remove_empty_dir(&inside.join("empty")).is_err());
    assert_eq!(
        fs::read_to_string(outside.join("SKILL.md")).unwrap(),
        "external"
    );
    assert!(outside.join("empty").is_dir());
}
