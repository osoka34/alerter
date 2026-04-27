use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use teloxide::prelude::*;
use tokio::sync::RwLock;
use tracing::{error, info, warn};

use crate::cmc::{build_rows, collect_instruments, CmcClient, Quote, Row};
use crate::config::Config;

pub struct Snapshot {
    pub updated_unix: i64,
    pub btc_usd: f64,
    pub rows: Vec<Row>,
    breach: HashMap<u64, bool>,
}

impl Snapshot {
    pub fn new() -> Self {
        Self {
            updated_unix: 0,
            btc_usd: 0.0,
            rows: Vec::new(),
            breach: HashMap::new(),
        }
    }
}

pub type SharedSnapshot = Arc<RwLock<Snapshot>>;

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub async fn run_monitor_loop(
    cfg: std::sync::Arc<Config>,
    cmc: CmcClient,
    snap: SharedSnapshot,
    bot: Option<Bot>,
    alert_chat: Option<ChatId>,
) {
    let secs = cfg.poll_interval_secs;
    loop {
        if let Err(e) = tick(cfg.as_ref(), &cmc, &snap, bot.as_ref(), alert_chat).await {
            error!("monitor: {e:#}");
        }
        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;
    }
}

async fn tick(
    cfg: &Config,
    cmc: &CmcClient,
    snap: &SharedSnapshot,
    bot: Option<&Bot>,
    alert_chat: Option<ChatId>,
) -> Result<()> {
    let metas = collect_instruments(cmc, cfg).await?;
    let mut ids: Vec<u64> = metas.iter().map(|m| m.id).collect();
    ids.push(cfg.btc_cmc_id);
    ids.sort_unstable();
    ids.dedup();

    let quotes: Vec<Quote> = cmc.quotes_by_ids(&ids).await?;
    let btc_price = quotes
        .iter()
        .find(|q| q.id == cfg.btc_cmc_id)
        .map(|q| q.price_usd)
        .unwrap_or(0.0);

    let rows = build_rows(&metas, &quotes, cfg.btc_cmc_id, cfg)?;

    let mut guard = snap.write().await;
    guard.updated_unix = now_unix();
    guard.btc_usd = btc_price;
    guard.rows = rows.clone();

    let thr = cfg.alert_delta_threshold_percent;

    for r in &rows {
        let above = r.delta_percent.abs() > thr;
        let was = guard.breach.get(&r.id).copied().unwrap_or(false);
        if above && !was {
            let text = format!(
                "⚠️ <b>{}</b> ({})\nдельта <b>{:+.2}%</b> при пороге ±{:.2}%\nцена ${:.4}, BTC ${:.2}",
                html_escape::encode_text(&r.symbol),
                html_escape::encode_text(&r.name),
                r.delta_percent,
                thr,
                r.price_usd,
                btc_price
            );
            if let (Some(bot), Some(chat)) = (bot, alert_chat) {
                if let Err(e) = bot
                    .send_message(chat, text)
                    .parse_mode(teloxide::types::ParseMode::Html)
                    .await
                {
                    warn!("telegram alert: {e}");
                } else {
                    info!("alert sent: {} delta={:.2}%", r.symbol, r.delta_percent);
                }
            }
        }
        guard.breach.insert(r.id, above);
    }

    Ok(())
}
