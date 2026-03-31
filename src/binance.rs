// src/binance.rs

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::{RwLock, broadcast};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::error::AppError;
use crate::types::{ExchangeInfo, PriceTick, StreamEnvelope, SymbolInfo, TickerEvent};

const BINANCE_REST: &str = "https://api.binance.com/api/v3/exchangeInfo";
const BINANCE_WS: &str = "wss://stream.binance.com:9443/stream";
const MAX_STREAMS: usize = 200;
const RECONNECT_DELAY: u64 = 3;

// ─── Shared State Types ───────────────────────────────────────────────────────

pub type PriceCache = Arc<RwLock<HashMap<String, PriceTick>>>;
pub type SymbolMeta = Arc<HashMap<String, SymbolInfo>>;

// ─── Central Scraper Struct ───────────────────────────────────────────────────

pub struct BinanceScraper {
    pub cache: PriceCache,
    pub meta: SymbolMeta,
    pub tx: broadcast::Sender<PriceTick>,
}

impl BinanceScraper {
    pub fn subscribe(&self) -> broadcast::Receiver<PriceTick> {
        self.tx.subscribe()
    }

    pub async fn snapshot(&self) -> Vec<PriceTick> {
        self.cache.read().await.values().cloned().collect()
    }
}

// ─── Public Entry Point ───────────────────────────────────────────────────────

pub async fn start() -> Result<Arc<BinanceScraper>, AppError> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;

    let symbols = fetch_symbols(&http).await?;

    let meta: SymbolMeta = Arc::new(
        symbols
            .iter()
            .map(|s| (s.symbol.clone(), s.clone()))
            .collect(),
    );
    let cache: PriceCache = Arc::new(RwLock::new(HashMap::new()));
    let (tx, _) = broadcast::channel(1024);

    let scraper = Arc::new(BinanceScraper {
        cache: Arc::clone(&cache),
        meta: Arc::clone(&meta),
        tx: tx.clone(),
    });

    for (id, chunk) in symbols
        .chunks(MAX_STREAMS)
        .map(|c| c.iter().map(|s| s.symbol.clone()).collect::<Vec<_>>())
        .enumerate()
    {
        let (meta_c, cache_c, tx_c) = (Arc::clone(&meta), Arc::clone(&cache), tx.clone());
        tokio::spawn(async move {
            run_worker(id, chunk, meta_c, cache_c, tx_c).await;
        });
    }

    Ok(scraper)
}

// ─── REST Fetch ───────────────────────────────────────────────────────────────

async fn fetch_symbols(http: &reqwest::Client) -> Result<Vec<SymbolInfo>, AppError> {
    tracing::info!("Fetching trading pairs from Binance...");

    let info: ExchangeInfo = http.get(BINANCE_REST).send().await?.json().await?;

    let symbols: Vec<SymbolInfo> = info
        .symbols
        .into_iter()
        .filter(|s| s.status == "TRADING")
        .collect();

    if symbols.is_empty() {
        return Err(AppError::NoSymbols);
    }

    tracing::info!("Got {} active pairs", symbols.len());
    Ok(symbols)
}

// ─── WebSocket Worker ─────────────────────────────────────────────────────────

async fn run_worker(
    id: usize,
    symbols: Vec<String>,
    meta: SymbolMeta,
    cache: PriceCache,
    tx: broadcast::Sender<PriceTick>,
) {
    let streams = symbols
        .iter()
        .map(|s| format!("{}@ticker", s.to_lowercase()))
        .collect::<Vec<_>>()
        .join("/");

    let url = format!("{BINANCE_WS}?streams={streams}");

    loop {
        tracing::info!("Worker[{id}] connecting...");

        match connect_async(&url).await {
            Ok((ws, _)) => {
                tracing::info!("Worker[{id}] connected ({} pairs)", symbols.len());
                let (_, mut rx) = ws.split();

                while let Some(msg) = rx.next().await {
                    match msg {
                        Ok(Message::Text(t)) => {
                            if let Err(e) = process_tick(&t, &meta, &cache, &tx).await {
                                tracing::warn!("Worker[{id}] parse error: {e}");
                            }
                        }
                        Ok(Message::Close(_)) => {
                            tracing::warn!("Worker[{id}] Binance closed connection");
                            break;
                        }
                        Err(e) => {
                            tracing::error!("Worker[{id}] error: {e}");
                            break;
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => tracing::error!("Worker[{id}] connect failed: {e}"),
        }

        tracing::warn!("Worker[{id}] reconnecting in {RECONNECT_DELAY}s");
        tokio::time::sleep(Duration::from_secs(RECONNECT_DELAY)).await;
    }
}

// ─── Tick Processing ──────────────────────────────────────────────────────────

async fn process_tick(
    text: &str,
    meta: &SymbolMeta,
    cache: &PriceCache,
    tx: &broadcast::Sender<PriceTick>,
) -> Result<(), AppError> {
    let envelope: StreamEnvelope = serde_json::from_str(text)?;
    let ticker: TickerEvent = serde_json::from_value(envelope.data)?;

    let (base, quote) = meta
        .get(&ticker.symbol)
        .map(|s| (s.base_asset.clone(), s.quote_asset.clone()))
        .unwrap_or_else(|| ("UNKNOWN".into(), "UNKNOWN".into()));

    let tick = PriceTick {
        symbol: ticker.symbol.clone(),
        base,
        quote,
        price: ticker.last_price,
        price_change_pct: ticker.price_change_pct,
        high_24h: ticker.high,
        low_24h: ticker.low,
        volume_24h: ticker.base_volume,
        quote_volume_24h: ticker.quote_volume,
        best_bid: ticker.best_bid,
        best_ask: ticker.best_ask,
        trades_24h: ticker.total_trades,
        timestamp: ticker.event_time,
    };

    cache.write().await.insert(ticker.symbol, tick.clone());
    let _ = tx.send(tick);
    Ok(())
}
