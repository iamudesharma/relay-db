//! Verify a GraphRAG source through the existing authenticated WebSocket client.
use relay_client::{Client, GraphRagRequest, GraphRagResult, Message};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("RELAYDB_ENDPOINT")?;
    let address = endpoint
        .strip_prefix("http://")
        .ok_or("loopback required")?
        .parse()?;
    let mut client = Client::connect(address, &std::env::var("RELAYDB_API_KEY")?).await?;
    client
        .send_graphrag(
            "published",
            "knowledge",
            GraphRagRequest::Status {
                source_id: "manual".into(),
            },
        )
        .await?;
    let Message::Response {
        request_id: Some(id),
        result,
        ..
    } = client.recv().await?
    else {
        return Err("expected published knowledge state".into());
    };
    let GraphRagResult::Source { state } = serde_json::from_value(result)? else {
        return Err("unexpected GraphRAG result".into());
    };
    if id != "published"
        || !state
            .published
            .is_some_and(|source| source.version == 2 && source.chunk_ids.len() == 1)
    {
        return Err("unexpected knowledge version or chunk count".into());
    }
    println!("Rust WebSocket verified the published source and replaced chunk version.");
    Ok(())
}
