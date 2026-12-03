//! Verify a persisted correction through the authenticated WebSocket client.
use relay_client::{Client, MemoryScope, Message, PersistentMemoryRequest, PersistentMemoryResult};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("RELAYDB_ENDPOINT")?;
    let address = endpoint
        .strip_prefix("http://")
        .ok_or("loopback required")?
        .parse()?;
    let mut client = Client::connect(address, &std::env::var("RELAYDB_API_KEY")?).await?;
    client
        .send_persistent_memory(
            "history",
            "decisions",
            MemoryScope::Shared,
            PersistentMemoryRequest::History {
                id: "release-policy".into(),
            },
        )
        .await?;
    let Message::Response {
        request_id: Some(id),
        result,
        ..
    } = client.recv().await?
    else {
        return Err("expected persistent memory history".into());
    };
    let PersistentMemoryResult::History { versions } = serde_json::from_value(result)? else {
        return Err("expected a history result".into());
    };
    if id != "history"
        || !versions.iter().any(|row| row.version == 1)
        || !versions.iter().any(|row| row.version == 2)
    {
        return Err("missing original or corrected revision".into());
    }
    println!("Rust WebSocket verified both immutable memory revisions.");
    Ok(())
}
