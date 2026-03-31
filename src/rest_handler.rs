// src/rest_handler.rs

use std::sync::Arc;

use actix_web::{HttpResponse, Responder, web};

use crate::binance::BinanceScraper;

pub async fn health(scraper: web::Data<Arc<BinanceScraper>>) -> impl Responder {
    let tracked = scraper.cache.read().await.len();
    HttpResponse::Ok().json(serde_json::json!({
        "status": "ok",
        "pairs_tracked": tracked,
    }))
}

pub async fn list_pairs(scraper: web::Data<Arc<BinanceScraper>>) -> impl Responder {
    let cache = scraper.cache.read().await;
    let mut symbols: Vec<String> = cache.keys().cloned().collect();
    symbols.sort();
    HttpResponse::Ok().json(serde_json::json!({
        "count": symbols.len(),
        "symbols": symbols,
    }))
}

pub async fn get_price(
    path: web::Path<String>,
    scraper: web::Data<Arc<BinanceScraper>>,
) -> impl Responder {
    let symbol = path.into_inner().to_uppercase();
    let cache = scraper.cache.read().await;
    match cache.get(&symbol) {
        Some(tick) => HttpResponse::Ok().json(tick),
        None => HttpResponse::NotFound().json(serde_json::json!({
            "error": format!("'{}' not found", symbol)
        })),
    }
}

pub async fn snapshot(scraper: web::Data<Arc<BinanceScraper>>) -> impl Responder {
    let ticks = scraper.snapshot().await;
    HttpResponse::Ok().json(serde_json::json!({
        "count": ticks.len(),
        "data":  ticks,
    }))
}

/// GET /klines/{symbol}/{interval}?limit=200
/// Proxies Binance klines API and returns to client
pub async fn klines(
    path: web::Path<(String, String)>,
    query: web::Query<KlinesQuery>,
    scraper: web::Data<Arc<BinanceScraper>>,
) -> impl Responder {
    let (symbol, interval) = path.into_inner();
    let symbol = symbol.to_uppercase();
    let limit = query.limit.unwrap_or(200).min(1000);

    // Make sure the symbol is one we track
    if !scraper.meta.contains_key(&symbol) {
        return HttpResponse::NotFound().json(serde_json::json!({
            "error": format!("'{}' is not a tracked symbol", symbol)
        }));
    }

    let url = format!(
        "https://api.binance.com/api/v3/klines?symbol={symbol}&interval={interval}&limit={limit}"
    );

    let client = reqwest::Client::new();

    match client.get(&url).send().await {
        Ok(resp) => {
            match resp.json::<serde_json::Value>().await {
                Ok(data) => {
                    // Transform Binance raw array format into named fields
                    let candles: Vec<serde_json::Value> = data
                        .as_array()
                        .unwrap_or(&vec![])
                        .iter()
                        .map(|k| {
                            serde_json::json!({
                                "time":   k[0].as_u64().unwrap_or(0) / 1000,
                                "open":   k[1].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0),
                                "high":   k[2].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0),
                                "low":    k[3].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0),
                                "close":  k[4].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0),
                                "volume": k[5].as_str().unwrap_or("0").parse::<f64>().unwrap_or(0.0),
                            })
                        })
                        .collect();

                    HttpResponse::Ok().json(serde_json::json!({
                        "symbol":   symbol,
                        "interval": interval,
                        "candles":  candles,
                    }))
                }
                Err(e) => HttpResponse::BadGateway().json(serde_json::json!({
                    "error": format!("Failed to parse Binance response: {e}")
                })),
            }
        }
        Err(e) => HttpResponse::BadGateway().json(serde_json::json!({
            "error": format!("Failed to reach Binance: {e}")
        })),
    }
}

#[derive(serde::Deserialize)]
pub struct KlinesQuery {
    pub limit: Option<u32>,
}
