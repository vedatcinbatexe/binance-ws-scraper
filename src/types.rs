use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct ExchangeInfo {
    pub symbols: Vec<SymbolInfo>,
}

#[derive(Deserialize, Clone)]
pub struct SymbolInfo {
    pub symbol: String,
    pub status: String,
    #[serde(rename = "baseAsset")]
    pub base_asset: String,
    #[serde(rename = "quoteAsset")]
    pub quote_asset: String,
}

#[derive(Deserialize)]
pub struct StreamEnvelope {
    pub stream: String,
    pub data: serde_json::Value,
}

#[derive(Deserialize)]
pub struct TickerEvent {
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "c")]
    pub last_price: String,
    #[serde(rename = "p")]
    pub price_change: String,
    #[serde(rename = "P")]
    pub price_change_pct: String,
    #[serde(rename = "h")]
    pub high: String,
    #[serde(rename = "l")]
    pub low: String,
    #[serde(rename = "v")]
    pub base_volume: String,
    #[serde(rename = "q")]
    pub quote_volume: String,
    #[serde(rename = "b")]
    pub best_bid: String,
    #[serde(rename = "a")]
    pub best_ask: String,
    #[serde(rename = "n")]
    pub total_trades: u64,
    #[serde(rename = "E")]
    pub event_time: u64,
}

#[derive(Serialize, Clone)]
pub struct PriceTick {
    pub symbol: String,
    pub base: String,  // "BTC"
    pub quote: String, // "USDT"
    pub price: String,
    pub price_change_pct: String,
    pub high_24h: String,
    pub low_24h: String,
    pub volume_24h: String,
    pub quote_volume_24h: String,
    pub best_bid: String,
    pub best_ask: String,
    pub trades_24h: u64,
    pub timestamp: u64,
}

// Server -> Client
#[derive(Serialize, Clone)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsMessage {
    Snapshot { pairs: Vec<PriceTick> },
    Tick(PriceTick),
    Subscribed { symbol: String },
    Pong,
}

// Client -> Server
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    Subscribe { symbols: Vec<String> },
    Unsubscribe { symbols: Vec<String> },
    GetSnapshot,
    Ping,
}
