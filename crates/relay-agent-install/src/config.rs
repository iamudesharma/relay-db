use jsonc_parser::{
    ParseOptions,
    cst::{CstInputValue, CstObject, CstRootNode},
};
use serde_json::Value;
use std::io;
use toml_edit::{DocumentMut, Item, Table};

use crate::{Client, invalid};

/// Only the RelayDB property is included in the returned diff; other entries can contain secrets.
pub(crate) struct Entry {
    pub existing: Option<Value>,
    pub installed: String,
    pub removed: String,
}

pub(crate) fn edit(
    client: Client,
    major: u8,
    source: Option<&str>,
    value: &Value,
    comments: bool,
) -> io::Result<Entry> {
    if client == Client::Codex {
        return edit_toml(source.unwrap_or(""), value);
    }
    let parts: &[&str] = match (client, major) {
        (Client::Opencode, 2) => &["mcp", "servers"],
        (Client::Opencode, _) => &["mcp"],
        _ => &["mcpServers"],
    };
    let opts = ParseOptions {
        allow_comments: comments,
        allow_trailing_commas: comments,
        allow_loose_object_property_names: false,
        allow_missing_commas: false,
        allow_single_quoted_strings: false,
        allow_hexadecimal_numbers: false,
        allow_unary_plus_numbers: false,
        allow_bare_decimal_point_numbers: false,
        allow_non_finite_numbers: false,
        allow_extended_string_escapes: false,
    };
    let source = source.unwrap_or("{}\n");
    let root = CstRootNode::parse(source, &opts)
        .map_err(|_| invalid("invalid client JSON configuration"))?;
    let mut object = root
        .object_value()
        .ok_or_else(|| invalid("client configuration must be an object"))?;
    for part in parts {
        check_key(&object, part)?;
        object = object
            .object_value_or_create(part)
            .ok_or_else(|| invalid("MCP configuration must be an object"))?;
    }
    check_key(&object, "relaydb")?;
    let existing = object
        .get("relaydb")
        .map(|prop| {
            let node = prop
                .value()
                .ok_or_else(|| invalid("missing MCP entry value"))?;
            jsonc_parser::parse_to_serde_value(&node.to_string(), &opts)
                .map_err(|_| invalid("invalid MCP entry"))
        })
        .transpose()?;
    if let Some(prop) = object.get("relaydb") {
        prop.remove();
    }
    let removed = if existing.is_some() {
        root.to_string()
    } else {
        source.to_owned()
    };
    let installed = if existing.is_some() {
        source.to_owned()
    } else {
        object.append("relaydb", input(value));
        root.to_string()
    };
    Ok(Entry {
        existing,
        removed,
        installed,
    })
}

fn check_key(obj: &CstObject, key: &str) -> io::Result<()> {
    let count = obj
        .properties()
        .iter()
        .filter(|p| p.name().and_then(|n| n.decoded_value().ok()).as_deref() == Some(key))
        .count();
    if count > 1 {
        Err(invalid("duplicate MCP configuration key"))
    } else {
        Ok(())
    }
}

fn input(v: &Value) -> CstInputValue {
    match v {
        Value::Null => CstInputValue::Null,
        Value::Bool(b) => (*b).into(),
        Value::Number(n) => CstInputValue::Number(n.to_string()),
        Value::String(s) => s.clone().into(),
        Value::Array(a) => CstInputValue::Array(a.iter().map(input).collect()),
        Value::Object(o) => {
            CstInputValue::Object(o.iter().map(|(k, v)| (k.clone(), input(v))).collect())
        }
    }
}

fn edit_toml(source: &str, value: &Value) -> io::Result<Entry> {
    let mut doc = source
        .parse::<DocumentMut>()
        .map_err(|_| invalid("invalid Codex TOML configuration"))?;
    let existing: Value =
        toml_edit::de::from_document(doc.clone()).map_err(|_| invalid("invalid Codex settings"))?;
    let existing = existing
        .get("mcp_servers")
        .and_then(|v| v.get("relaydb"))
        .cloned();
    let servers = doc
        .entry("mcp_servers")
        .or_insert_with(|| Item::Table(Table::new()));
    let inline = servers.is_inline_table();
    let table = servers
        .as_table_like_mut()
        .ok_or_else(|| invalid("mcp_servers must be a table"))?;
    table.remove("relaydb");
    let removed = if existing.is_some() {
        doc.to_string()
    } else {
        source.to_owned()
    };
    let installed = if existing.is_some() {
        source.to_owned()
    } else {
        let server = toml_edit::ser::to_document(value)
            .map_err(io::Error::other)?
            .into_table();
        let server = if inline {
            Item::Value(toml_edit::Value::InlineTable(server.into_inline_table()))
        } else {
            Item::Table(server)
        };
        doc["mcp_servers"]
            .as_table_like_mut()
            .expect("validated above")
            .insert("relaydb", server);
        doc.to_string()
    };
    Ok(Entry {
        existing,
        removed,
        installed,
    })
}
