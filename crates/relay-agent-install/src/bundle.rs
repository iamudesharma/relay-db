// Keep the published crate and the installed binary self-contained.
macro_rules! packages {
    ($($name:literal),+ $(,)?) => {
        pub const SKILLS: &[(&str, &str)] = &[
            $(($name, include_str!(concat!("../skills/", $name, "/SKILL.md")))),+
        ];
    }
}

packages!(
    "relaydb",
    "relaydb-setup",
    "relaydb-query",
    "relaydb-graph",
    "relaydb-vector",
    "relaydb-memory",
    "relaydb-graphrag",
    "relaydb-voice",
    "relaydb-admin",
    "relaydb-performance",
    "relaydb-migration",
);
