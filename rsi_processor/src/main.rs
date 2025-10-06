use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::ClientConfig;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::time::{sleep, Duration};

#[derive(Debug, Deserialize)]
struct Trade {
    token: String,
    price_in_sol: f64,
}

#[derive(Debug, Serialize)]
struct RsiData {
    token: String,
    rsi: f64,
    status: String, // overbought / oversold / neutral
}

fn calculate_rsi(prices: &[f64]) -> f64 {
    if prices.len() < 15 {
        return 50.0; // Neutral if not enough data
    }

    let mut gains = 0.0;
    let mut losses = 0.0;

    for i in 1..15 {
        let diff = prices[i] - prices[i - 1];
        if diff > 0.0 {
            gains += diff;
        } else {
            losses -= diff;
        }
    }

    let avg_gain = gains / 14.0;
    let avg_loss = losses / 14.0;

    if avg_loss == 0.0 {
        return 100.0;
    }

    let rs = avg_gain / avg_loss;
    100.0 - (100.0 / (1.0 + rs))
}

#[tokio::main]
async fn main() {
    // Consumer config
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("group.id", "rsi_group")
        .set("auto.offset.reset", "earliest")
        .create()
        .expect("Failed to create consumer");

    consumer
        .subscribe(&["trade-data"])
        .expect("Failed to subscribe to topic");

    // Producer config
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .create()
        .expect("Failed to create producer");

    let mut price_history: HashMap<String, Vec<f64>> = HashMap::new();

    println!("🚀 RSI processor started. Waiting for trade messages...");

    loop {
        match consumer.recv().await {
            Ok(msg) => {
                if let Some(payload) = msg.payload() {
                    if let Ok(json_str) = std::str::from_utf8(payload) {
                        if let Ok(trade) = serde_json::from_str::<Trade>(json_str) {
                            let prices = price_history.entry(trade.token.clone()).or_default();
                            prices.push(trade.price_in_sol);

                            if prices.len() > 15 {
                                let rsi = calculate_rsi(&prices[prices.len() - 15..]);
                                let status = if rsi > 70.0 {
                                    "overbought"
                                } else if rsi < 30.0 {
                                    "oversold"
                                } else {
                                    "neutral"
                                };

                                let rsi_data = RsiData {
                                    token: trade.token.clone(),
                                    rsi,
                                    status: status.to_string(),
                                };

                                let json = serde_json::to_string(&rsi_data).unwrap();

                                let _ = producer
                                    .send(
                                        FutureRecord::to("rsi-data")
                                            .payload(&json)
                                            .key(&trade.token),
                                        Duration::from_secs(0),
                                    )
                                    .await;

                                println!(
                                    "📈 Sent RSI for {} → {:.2} ({})",
                                    trade.token, rsi, status
                                );
                            }
                        }
                    }
                }
            }
            Err(err) => eprintln!("Kafka error: {}", err),
        }

        sleep(Duration::from_millis(100)).await;
    }
}
