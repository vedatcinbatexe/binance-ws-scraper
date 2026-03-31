// src/main.rs

mod binance;
mod config;
mod error;
mod rest_handler;
mod types;
mod ws_handler;

use std::sync::Arc;

use actix_cors::Cors;
use actix_web::{App, HttpServer, web};
use tracing_subscriber::{EnvFilter, fmt};

use crate::config::Config;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    fmt()
        .with_env_filter(
            EnvFilter::from_default_env()
                .add_directive("binance_ws_scraper=debug".parse()?)
                .add_directive("info".parse()?),
        )
        .init();

    let cfg = Config::from_env();
    tracing::info!("Starting on {}", cfg.bind_addr());

    let scraper = binance::start().await?;
    tracing::info!("Scraper ready — {} symbols tracked", scraper.meta.len());

    let scraper_data = web::Data::new(Arc::clone(&scraper));
    let bind_addr = cfg.bind_addr();

    HttpServer::new(move || {
        let cors = Cors::default()
            .allow_any_origin() // in production: replace with your domain
            .allow_any_method()
            .allow_any_header();

        App::new()
            .wrap(cors)
            .app_data(scraper_data.clone())
            .route("/health", web::get().to(rest_handler::health))
            .route("/pairs", web::get().to(rest_handler::list_pairs))
            .route("/price/{symbol}", web::get().to(rest_handler::get_price))
            .route("/snapshot", web::get().to(rest_handler::snapshot))
            .route(
                "/klines/{symbol}/{interval}",
                web::get().to(rest_handler::klines),
            ) // ← new
            .route("/ws", web::get().to(ws_handler::ws_handler))
    })
    .workers(4)
    .bind(&bind_addr)?
    .run()
    .await?;

    Ok(())
}
