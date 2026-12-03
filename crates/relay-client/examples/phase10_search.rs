//! Read the cross-language fixture using the authenticated WebSocket protocol.
use relay_client::{Client, SearchRequest, SearchResult};
use relay_protocol::Message;
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address = std::env::var("RELAYDB_ENDPOINT")?;
    let mut client = Client::connect(
        address
            .strip_prefix("http://")
            .ok_or("local HTTP endpoint required")?
            .parse()?,
        &std::env::var("RELAYDB_API_KEY")?,
    )
    .await?;
    client
        .send_search("verify", "retrieval", SearchRequest::Verify)
        .await?;
    let Message::Response {
        request_id, result, ..
    } = client.recv().await?
    else {
        return Err("expected shared index state".into());
    };
    if request_id.as_deref() != Some("verify")
        || !matches!(serde_json::from_value::<SearchResult>(result)?, SearchResult::Index {state} if state.ready && state.records == 1 && state.vectors == 1)
    {
        return Err("unexpected shared index state".into());
    }
    client
        .send_search(
            "read",
            "retrieval",
            SearchRequest::GetVector {
                id: "vector".into(),
            },
        )
        .await?;
    let Message::Response {
        request_id, result, ..
    } = client.recv().await?
    else {
        return Err("expected shared vector record".into());
    };
    if request_id.as_deref() != Some("read")
        || !matches!(serde_json::from_value::<SearchResult>(result)?, SearchResult::Vector {record, ..} if record.properties["available"] == true && record.properties["price"] == 49)
    {
        return Err("unexpected shared vector record".into());
    }
    println!("Rust verified the shared index and typed vector over an authenticated WebSocket.");
    Ok(())
}
