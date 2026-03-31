use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use actix_web::{HttpRequest, HttpResponse, web};
use actix_ws::AggregatedMessage;
use futures_util::StreamExt;
use tokio::sync::broadcast;

use crate::binance::BinanceScraper;
use crate::types::{ClientMsg, PriceTick, WsMessage};

const PING_INTERVAL: Duration = Duration::from_secs(20);
const CLIENT_TIMEOUT: Duration = Duration::from_secs(60);

pub async fn ws_handler(
    req: HttpRequest,
    body: web::Payload,
    scraper: web::Data<Arc<BinanceScraper>>,
) -> Result<HttpResponse, actix_web::Error> {
    let (response, mut session, stream) = actix_ws::handle(&req, body)?;

    let peer = req
        .connection_info()
        .peer_addr()
        .unwrap_or("unknown")
        .to_string();

    tracing::info!("Client connected: {peer}");

    let mut tick_rx = scraper.subscribe();
    let scraper_clone = Arc::clone(scraper.get_ref());

    actix_web::rt::spawn(async move {
        handle_session(peer, &mut session, stream, &mut tick_rx, scraper_clone).await;
        let _ = session.close(None).await;
    });

    Ok(response)
}

async fn handle_session(
    peer: String,
    session: &mut actix_ws::Session,
    stream: actix_ws::MessageStream,
    tick_rx: &mut broadcast::Receiver<PriceTick>,
    scraper: Arc<BinanceScraper>,
) {
    let mut subscriptions: Option<HashSet<String>> = None;
    let mut last_heartbeat = Instant::now();
    let mut ping_ticker = tokio::time::interval(PING_INTERVAL);

    let snapshot = scraper.snapshot().await;
    if send_json(session, &WsMessage::Snapshot { pairs: snapshot })
        .await
        .is_err()
    {
        tracing::warn!("{peer} disconnected before snapshot");
        return;
    }

    let mut stream = stream
        .aggregate_continuations()
        .max_continuation_size(64_000);

    loop {
        tokio::select! {
            msg = stream.next() => {
                match msg {
                    Some(Ok(AggregatedMessage::Text(text))) => {
                        last_heartbeat = Instant::now();
                        if let Err(e) = handle_client_msg(
                            &text, session, &mut subscriptions, &scraper
                        ).await {
                            tracing::warn!("{peer} bad message: {e}");
                        }
                    }
                    Some(Ok(AggregatedMessage::Ping(bytes))) => {
                        last_heartbeat = Instant::now();
                        let _ = session.pong(&bytes).await;
                    }
                    Some(Ok(AggregatedMessage::Pong(_))) => {
                        last_heartbeat = Instant::now();
                    }
                    Some(Ok(AggregatedMessage::Close(reason))) => {
                        tracing::info!("{peer} closed: {reason:?}");
                        return;
                    }
                    Some(Err(e)) => {
                        tracing::warn!("{peer} stream error: {e}");
                        return;
                    }
                    None => {
                        tracing::info!("{peer} stream ended");
                        return;
                    }
                    _ => {}
                }
            }

            result = tick_rx.recv() => {
                match result {
                    Ok(tick) => {
                        let wanted = match &subscriptions {
                            None      => true,
                            Some(set) => set.contains(&tick.symbol),
                        };

                        if wanted {
                            if send_json(session, &WsMessage::Tick(tick)).await.is_err() {
                                tracing::info!("{peer} gone, closing");
                                return;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("{peer} lagged by {n} ticks");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        tracing::warn!("{peer} broadcast closed");
                        return;
                    }
                }
            }

            _ = ping_ticker.tick() => {
                if last_heartbeat.elapsed() > CLIENT_TIMEOUT {
                    tracing::warn!("{peer} timed out");
                    return;
                }
                let _ = session.ping(b"").await;
            }
        }
    }
}

async fn handle_client_msg(
    text: &str,
    session: &mut actix_ws::Session,
    subscriptions: &mut Option<HashSet<String>>,
    scraper: &BinanceScraper,
) -> Result<(), Box<dyn std::error::Error>> {
    let msg: ClientMsg = serde_json::from_str(text)?;

    match msg {
        ClientMsg::Subscribe { symbols } => {
            if symbols.is_empty() {
                *subscriptions = None;
            } else {
                let set = subscriptions.get_or_insert_with(HashSet::new);
                for sym in &symbols {
                    set.insert(sym.to_uppercase());
                }
                for sym in symbols {
                    send_json(
                        session,
                        &WsMessage::Subscribed {
                            symbol: sym.to_uppercase(),
                        },
                    )
                    .await?;
                }
            }
        }

        ClientMsg::Unsubscribe { symbols } => {
            if let Some(set) = subscriptions {
                for sym in &symbols {
                    set.remove(&sym.to_uppercase());
                }
            }
        }

        ClientMsg::GetSnapshot => {
            let pairs = scraper.snapshot().await;
            send_json(session, &WsMessage::Snapshot { pairs }).await?;
        }

        ClientMsg::Ping => {
            send_json(session, &WsMessage::Pong).await?;
        }
    }

    Ok(())
}

async fn send_json<T: serde::Serialize>(
    session: &mut actix_ws::Session,
    msg: &T,
) -> Result<(), actix_ws::Closed> {
    match serde_json::to_string(msg) {
        Ok(text) => session.text(text).await,
        Err(e) => {
            tracing::error!("Serialize error: {e}");
            Ok(())
        }
    }
}
