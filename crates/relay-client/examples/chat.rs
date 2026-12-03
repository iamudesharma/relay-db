use std::{
    env,
    net::SocketAddr,
    time::{SystemTime, UNIX_EPOCH},
};

use relay_client::{Client, Command, Message};
use relay_core::{Document, EventFilter, Mutation};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = env::args().skip(1);
    let mode = arguments
        .next()
        .ok_or("usage: chat watch | chat send <text>")?;
    let address: SocketAddr = env::var("RELAYDB_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:7400".into())
        .parse()?;
    let key = env::var("RELAYDB_API_KEY")?;
    let mut client = Client::connect(address, &key).await?;
    match mode.as_str() {
        "watch" => {
            client
                .send(
                    "watch",
                    Command::Subscribe {
                        after: None,
                        filter: EventFilter {
                            collection: Some("chat".into()),
                            record_id: None,
                            ..Default::default()
                        },
                    },
                )
                .await?;
            match client.recv().await? {
                Message::Response { .. } => println!("Listening for chat messages"),
                Message::Error { error, .. } => return Err(error.code.into()),
                _ => return Err("unexpected subscription response".into()),
            }
            loop {
                match client.recv().await? {
                    Message::Events { page, .. } => {
                        for event in page.events {
                            if event.operation == "insert" {
                                client
                                    .send(
                                        event.event_id,
                                        Command::Get {
                                            collection: event.collection,
                                            id: event.record_id,
                                        },
                                    )
                                    .await?;
                            }
                        }
                    }
                    Message::Response { result, .. } => {
                        if let Some(text) = result.pointer("/body/text").and_then(|v| v.as_str()) {
                            println!("{text}");
                        }
                    }
                    Message::Error { error, .. } | Message::SubscriptionError { error, .. } => {
                        return Err(error.code.into());
                    }
                    Message::EphemeralUpdate { .. }
                    | Message::TenantEvents { .. }
                    | Message::VoiceCancelled { .. }
                    | Message::ReactiveChanges { .. }
                    | Message::VoiceFrame { .. } => {}
                }
            }
        }
        "send" => {
            let text = arguments.next().ok_or("usage: chat send <text>")?;
            let id = format!(
                "{}-{}",
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
            );
            client
                .send(
                    "send",
                    Command::Transact {
                        idempotency_key: Some(id.clone()),
                        mutations: vec![Mutation::Insert {
                            collection: "chat".into(),
                            document: Document {
                                id,
                                body: json!({"text": text}),
                            },
                        }],
                        priority: Default::default(),
                    },
                )
                .await?;
            match client.recv().await? {
                Message::Response { .. } => println!("Message committed"),
                Message::Error { error, .. } => return Err(error.code.into()),
                _ => return Err("unexpected response".into()),
            }
        }
        _ => return Err("usage: chat watch | chat send <text>".into()),
    }
    Ok(())
}
