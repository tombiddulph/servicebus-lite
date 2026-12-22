use azure_core::credentials::{AccessToken, Secret, TokenCredential, TokenRequestOptions};
use azure_core::time::{Duration, OffsetDateTime};
use azure_messaging_servicebus::{
    CreateReceiverOptions, DeadLetterMessageOptions, Message, ServiceBusClient, SubQueue,
};
use std::sync::Arc;

#[derive(Debug)]
struct LocalCredential;

#[async_trait::async_trait]
impl TokenCredential for LocalCredential {
    async fn get_token(
        &self,
        _: &[&str],
        _: Option<TokenRequestOptions<'_>>,
    ) -> azure_core::Result<AccessToken> {
        Ok(AccessToken::new(
            Secret::new("local-only"),
            OffsetDateTime::now_utc() + Duration::hours(1),
        ))
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match probe().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Rust SDK probe failed: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn probe() -> Result<(), Box<dyn std::error::Error>> {
    let client = ServiceBusClient::builder()
        .open("127.0.0.1", Arc::new(LocalCredential))
        .await?;
    println!("AMQPS connected");
    let sender = client.create_sender("orders", None).await?;
    let receiver = client.create_receiver("orders", None).await?;
    let mut message = Message::from("rust probe");
    message.set_message_id("rust-1");
    message.set_property("region", "west");
    sender.send_message(message, None).await?;
    println!("send passed");
    let received = receiver.receive_message(None).await?.ok_or("no message")?;
    assert!(received.lock_token().is_some());
    assert_eq!(received.body(), b"rust probe");
    assert_eq!(received.message_id().map(String::as_str), Some("rust-1"));
    assert_eq!(
        received.property("region").map(String::as_str),
        Some("west")
    );
    receiver.abandon_message(&received, None).await?;
    let retry = receiver
        .receive_message(None)
        .await?
        .ok_or("no redelivery")?;
    assert_eq!(retry.message_id(), received.message_id());
    receiver.complete_message(&retry, None).await?;
    println!("properties, abandon, redelivery and complete passed");
    sender.send_message(Message::from("reject"), None).await?;
    let rejected = receiver
        .receive_message(None)
        .await?
        .ok_or("no second message")?;
    assert_eq!(rejected.body(), b"reject");
    receiver
        .dead_letter_message(
            &rejected,
            Some(DeadLetterMessageOptions {
                reason: Some("probe".into()),
                ..Default::default()
            }),
        )
        .await?;
    // This SDK revision reuses both the container ID and the empty receiver link name.
    client.close().await?;
    let dlq_client = ServiceBusClient::builder()
        .open("127.0.0.1", Arc::new(LocalCredential))
        .await?;
    let dlq = dlq_client
        .create_receiver(
            "orders",
            Some(CreateReceiverOptions {
                sub_queue: Some(SubQueue::DeadLetter),
                ..Default::default()
            }),
        )
        .await?;
    let dead = dlq.receive_message(None).await?.ok_or("no dead letter")?;
    assert_eq!(dead.body(), b"reject");
    // The current SDK sends a bare AMQP rejection even when a reason is supplied.
    assert_eq!(
        dead.property("DeadLetterReason").map(String::as_str),
        Some("DeadLettered")
    );
    dlq.complete_message(&dead, None).await?;
    println!("dead-letter inspection passed");
    dlq_client.close().await?;
    Ok(())
}
