# Binance Real-Time WS Scraper

A high-performance Rust service that scrapes all trading pairs from Binance and
re-serves them as a WebSocket endpoint. Clients connect once and receive a
live stream of price ticks for all (or filtered) pairs.

## Architecture

```
Binance REST API
  └─ GET /api/v3/exchangeInfo ──► fetch all SPOT symbols (once on startup)

Binance WebSocket Streams
  └─ wss://stream.binance.com ──► <symbol>@ticker (one WS per 200 symbols)
        │
        ▼
  BinanceScraper (tokio tasks)
        │  broadcast::channel<PriceTick>
        │  RwLock<HashMap<Symbol, PriceTick>>  ← cache
        ▼
  actix-web Server
        ├─ GET  /health          → health + pair count
        ├─ GET  /pairs           → list all tracked symbols
        ├─ GET  /price/{symbol}  → latest cached tick for one symbol
        ├─ GET  /snapshot        → JSON dump of all cached ticks
        └─ GET  /ws              → WebSocket endpoint (real-time stream)

Binance UI
  └─ binance-ui

```

## Quick Start

```bash
# Build
cargo build --release

# Run (defaults to 0.0.0.0:8080)
./target/release/binance-ws-scraper

# Or with options
HOST=127.0.0.1 PORT=9000 RUST_LOG=debug ./target/release/binance-ws-scraper
```

### Docker

```bash
docker build -t binance-ws-scraper .
docker run -p 8080:8080 binance-ws-scraper
```

## Environment Variables

| Variable             | Default                         | Description              |
| -------------------- | ------------------------------- | ------------------------ |
| `HOST`               | `0.0.0.0`                       | Bind address             |
| `PORT`               | `8080`                          | Bind port                |
| `MAX_WS_CONNECTIONS` | `500`                           | Soft limit on WS clients |
| `RUST_LOG`           | `info,binance_ws_scraper=debug` | Log level                |

## REST API

### `GET /health`

```json
{ "status": "ok", "pairs_tracked": 2247 }
```

### `GET /pairs`

```json
{ "count": 2247, "symbols": ["1INCHBTC", "1INCHUSDT", ...] }
```

### `GET /price/BTCUSDT`

```json
{
  "symbol": "BTCUSDT",
  "base": "BTC",
  "quote": "USDT",
  "price": "67432.10",
  "price_change_pct": "+2.34",
  "high_24h": "68100.00",
  "low_24h": "65900.00",
  "volume_24h": "18432.561",
  "quote_volume_24h": "1234567890.00",
  "best_bid": "67432.00",
  "best_ask": "67432.10",
  "trades_24h": 1823456,
  "timestamp": 1711900000000
}
```

### `GET /snapshot`

Returns the full cache as `{ "count": N, "data": [...PriceTick] }`.

## WebSocket Protocol

Connect to `ws://localhost:8080/ws`.

### Server → Client Messages

**On connect** – full snapshot:

```json
{ "type": "snapshot", "pairs": [ ...PriceTick ] }
```

**Real-time updates:**

```json
{ "type": "tick", "symbol": "BTCUSDT", "price": "67432.10", ... }
```

**Subscription confirmation:**

```json
{ "type": "subscribed", "symbol": "ETHUSDT" }
```

### Client → Server Messages

**Subscribe to specific pairs** (default = all):

```json
{ "type": "subscribe", "symbols": ["BTCUSDT", "ETHUSDT"] }
```

**Subscribe to all:**

```json
{ "type": "subscribe", "symbols": [] }
```

**Unsubscribe:**

```json
{ "type": "unsubscribe", "symbols": ["SOLUSDT"] }
```

**Request fresh snapshot:**

```json
{ "type": "get_snapshot" }
```

**Ping:**

```json
{ "type": "ping" }
```

## Test Client

```bash
pip install websockets

# Stream all pairs
python3 test_client.py

# Stream specific symbols
python3 test_client.py --symbols BTCUSDT ETHUSDT SOLUSDT BNBUSDT
```

## Performance Notes

- **Multi-worker**: Symbols are split across multiple Binance WS connections
  (Binance limit: 200 streams per connection).
- **Broadcast channel**: A single `tokio::sync::broadcast` channel fans out
  ticks to all connected clients with zero copying.
- **RwLock cache**: Shared price cache uses `tokio::sync::RwLock` – many
  readers can hold the lock simultaneously.
- **Backpressure**: Slow clients that lag more than 1024 ticks get a warning
  and skip missed messages rather than blocking the broadcast.
- **Auto-reconnect**: Each WS worker reconnects automatically after 3 seconds
  on any network error or Binance-side close.

## Dependencies

| Crate                  | Purpose                              |
| ---------------------- | ------------------------------------ |
| `tokio`                | Async runtime                        |
| `actix-web`            | HTTP server                          |
| `actix-ws`             | WebSocket upgrade & session          |
| `reqwest`              | HTTP client for Binance REST API     |
| `tokio-tungstenite`    | WebSocket client for Binance streams |
| `serde` / `serde_json` | Serialization                        |
| `futures-util`         | Stream combinators                   |
| `tracing`              | Structured logging                   |
| `anyhow` / `thiserror` | Error handling                       |
| `chrono`               | Timestamps                           |
