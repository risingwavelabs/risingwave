#!/usr/bin/env -S cargo -Zscript
---cargo
[dependencies]
anyhow = "1"
google-cloud-googleapis = { version = "0.16", features = ["pubsub"] }
google-cloud-pubsub = "0.30"
tokio = { version = "0.2", package = "madsim-tokio", features = [
    "rt",
    "rt-multi-thread",
    "sync",
    "macros",
    "time",
    "signal",
    "fs",
] }

# When pin-project-lite releases a new version, every older 0.2.x is yanked while
# the new one is still newer than `registry.global-min-publish-age`. The workspace
# keeps a yanked version through its Cargo.lock; this script has no lockfile, so it
# patches to a git source, which is subject to neither check. The rev is v0.2.16,
# the version in the workspace Cargo.lock; a test script need not follow newer ones.
[patch.crates-io]
pin-project-lite = { git = "https://github.com/taiki-e/pin-project-lite", rev = "cca1e8ae094ceff53e74abbfec8c9f2221ebd202" }
---

use google_cloud_googleapis::pubsub::v1::{DeadLetterPolicy, PubsubMessage};
use google_cloud_pubsub::client::{Client, ClientConfig};
use google_cloud_pubsub::subscription::SubscriptionConfig;

const TOPIC: &str = "test-topic";
const OBSERVATION_TOPIC: &str = "test-observation-topic";
const OBSERVATION_SUBSCRIPTION: &str = "test-observation-subscription";
const METADATA_TOPIC: &str = "test-metadata-topic";
const METADATA_DEAD_LETTER_TOPIC: &str = "test-metadata-dead-letter-topic";
const METADATA_SUBSCRIPTION: &str = "test-metadata-subscription";
const METADATA_PK_SUBSCRIPTION: &str = "test-metadata-pk-subscription";

const SUBSCRIPTION_COUNT: usize = 50;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let command = args[1].as_str();

    let use_emulator = std::env::var("PUBSUB_EMULATOR_HOST").is_ok();
    let use_cloud = std::env::var("GOOGLE_APPLICATION_CREDENTIALS_JSON").is_ok();
    if !use_emulator && !use_cloud {
        panic!("either PUBSUB_EMULATOR_HOST or GOOGLE_APPLICATION_CREDENTIALS_JSON must be set");
    }

    let config = ClientConfig::default().with_auth().await?;
    let client = Client::new(config).await?;

    let topic = client.topic(TOPIC);

    if command == "create" {
        // delete and create "test-topic"
        for subscription in topic.subscriptions(None).await? {
            subscription.delete(None).await?;
        }

        let _ = topic.delete(None).await;
        topic.create(Some(Default::default()), None).await?;
        for i in 0..SUBSCRIPTION_COUNT {
            let _ = client
                .create_subscription(
                    format!("test-subscription-{}", i).as_str(),
                    TOPIC,
                    SubscriptionConfig {
                        retain_acked_messages: false,
                        ..Default::default()
                    },
                    None,
                )
                .await?;
        }

        // `delivery_attempt` is only set for subscriptions with a dead-letter policy.
        let dead_letter_policy = DeadLetterPolicy {
            dead_letter_topic: client
                .topic(METADATA_DEAD_LETTER_TOPIC)
                .fully_qualified_name()
                .to_owned(),
            max_delivery_attempts: 100,
        };
        for (topic_name, subscriptions) in [
            (OBSERVATION_TOPIC, vec![(OBSERVATION_SUBSCRIPTION, None)]),
            (METADATA_DEAD_LETTER_TOPIC, vec![]),
            (
                METADATA_TOPIC,
                vec![
                    (METADATA_SUBSCRIPTION, Some(dead_letter_policy)),
                    (METADATA_PK_SUBSCRIPTION, None),
                ],
            ),
        ] {
            let topic = client.topic(topic_name);
            for subscription in topic.subscriptions(None).await? {
                subscription.delete(None).await?;
            }
            let _ = topic.delete(None).await;
            topic.create(Some(Default::default()), None).await?;
            for (subscription_name, dead_letter_policy) in subscriptions {
                client
                    .create_subscription(
                        subscription_name,
                        topic_name,
                        SubscriptionConfig {
                            retain_acked_messages: false,
                            dead_letter_policy,
                            ..Default::default()
                        },
                        None,
                    )
                    .await?;
            }
        }
    } else if command == "publish" {
        let publisher = topic.new_publisher(Default::default());
        for i in 0..10 {
            let data = format!("{{\"v1\":{i},\"v2\":\"name{i}\"}}");
            let a = publisher
                .publish(PubsubMessage {
                    data: data.to_string().into_bytes(),
                    ..Default::default()
                })
                .await;
            a.get().await?;
            println!("published {}", data);
        }
    } else if command == "publish-metadata" {
        let publisher = client
            .topic(METADATA_TOPIC)
            .new_publisher(Default::default());
        let attributes = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect()
        };
        let messages = [
            (
                Some(1),
                attributes(&[("source", "app"), ("lang", "en")]),
                "order-1",
            ),
            (Some(2), attributes(&[]), ""),
            (Some(3), attributes(&[("source", "")]), ""),
            // A message without data is skipped, even if it has metadata.
            (None, attributes(&[("source", "empty")]), "order-2"),
        ];
        // Each message contains the ID of the previous one, so that the test can check the IDs.
        let mut prev_id = String::new();
        for (v1, attributes, ordering_key) in messages {
            let data = v1.map(|v1| format!("{{\"v1\":{v1},\"prev_id\":\"{prev_id}\"}}"));
            let message = PubsubMessage {
                data: data.unwrap_or_default().into_bytes(),
                attributes,
                ordering_key: ordering_key.to_owned(),
                ..Default::default()
            };
            prev_id = publisher.publish(message).await.get().await?;
            println!("published {prev_id}");
        }
    } else {
        panic!("unknown command {command}");
    }

    Ok(())
}
