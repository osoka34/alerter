mod binance_weekly;
mod config;
mod cmc;
mod monitor;

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use cmc::CmcClient;
use config::Config;
use monitor::{run_monitor_loop, SharedSnapshot, Snapshot};
use teloxide::dispatching::Dispatcher;
use teloxide::dptree;
use teloxide::prelude::*;
use teloxide::types::ChatId;
use teloxide::requests::ResponseResult;
use teloxide::utils::command::BotCommands;
use tokio::sync::RwLock;
use tracing::info;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::binance_weekly::{PRICES_CSV_ENV, SYMBOL_FILTER_ENV};
use crate::cmc::Row;

const COL_SYM: usize = 10;
const COL_NAME: usize = 24;
const COL_PRICE: usize = 10;
const COL_DELTA: usize = 9;
const NAME_TRUNC_SUFFIX: &str = "...";

fn display_width(s: &str) -> usize {
    UnicodeWidthStr::width(s)
}

fn pad_right_display(s: &str, target: usize) -> String {
    let mut out = s.to_string();
    while display_width(&out) < target {
        out.push(' ');
    }
    out
}

/// Обрезка по **отображаемой** ширине (как в monospace / Telegram &lt;pre&gt;).
fn truncate_to_display_width(s: &str, max: usize) -> String {
    if display_width(s) <= max {
        return s.to_string();
    }
    let mut w = 0usize;
    let mut out = String::new();
    for ch in s.chars() {
        let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
        if w + cw > max {
            break;
        }
        w += cw;
        out.push(ch);
    }
    out
}

fn cell_symbol(symbol: &str) -> String {
    let sym: String = symbol.chars().take(COL_SYM).collect();
    pad_right_display(&sym, COL_SYM)
}

fn cell_name(name: &str) -> String {
    let sw = display_width(NAME_TRUNC_SUFFIX);
    if display_width(name) <= COL_NAME {
        return pad_right_display(name, COL_NAME);
    }
    let body_max = COL_NAME.saturating_sub(sw);
    let body = truncate_to_display_width(name, body_max);
    let mut out = body;
    out.push_str(NAME_TRUNC_SUFFIX);
    pad_right_display(&out, COL_NAME)
}

fn cell_price(v: f64) -> String {
    format!("{v:>COL_PRICE$.2}")
}

fn cell_delta_pct(v: f64) -> String {
    format!("{v:>+COL_DELTA$.2}")
}

/// Таблица в <pre> (HTML), полное XML-экранирование.
fn format_table_block(rows: &[Row], btc_usd: f64) -> String {
    let sep = format!(
        "{}+{}+{}+{}",
        "-".repeat(COL_SYM),
        "-".repeat(COL_NAME),
        "-".repeat(COL_PRICE),
        "-".repeat(COL_DELTA + 1)
    );
    let header = format!(
        "{} | {} | {} | {}%",
        pad_right_display("Символ", COL_SYM),
        pad_right_display("Название (обрез.)", COL_NAME),
        pad_right_display("Цена USD", COL_PRICE),
        pad_right_display("Дельта", COL_DELTA),
    );
    let mut lines = vec![header, sep];
    for r in rows {
        lines.push(format!(
            "{} | {} | {} | {}%",
            cell_symbol(&r.symbol),
            cell_name(&r.name),
            cell_price(r.price_usd),
            cell_delta_pct(r.delta_percent),
        ));
    }
    lines.push(String::new());
    lines.push(format!("Опорный BTC: ~{:.2} USD", btc_usd));
    let joined = lines.join("\n");
    format!("<pre>{}</pre>", html_escape::encode_text(&joined))
}

#[derive(BotCommands, Clone)]
#[command(rename_rule = "lowercase", description = "Команды:")]
enum Tg {
    /// Таблица (цена и дельта к BTC) — ответ в этот же чат
    List,
    /// То же, что /list
    #[command(rename = "table")]
    Table,
    /// Справка
    Start,
    /// Справка
    Help,
    /// Информация о чате
    ChatInfo,
}

async fn on_cmd(
    bot: Bot,
    snap: SharedSnapshot,
    cfg: Arc<Config>,
    msg: Message,
    cmd: Tg,
) -> ResponseResult<()> {
    let chat = msg.chat.id;
    match cmd {
        Tg::Start | Tg::Help => {
            let alerts = match cfg.telegram_alert_chat_id {
                Some(_) => "В конфиге задан telegram_alert_chat_id — фоновые алерты при большой дельте включены.",
                None => "telegram_alert_chat_id не задан — фоновых алертов нет, только ответы на команды.",
            };
            let t = format!(
                "{}\n\n{} /list и /table — таблица в этот чат.\nПорог дельты для будущих алертов: ±{:.2}%.\nДельта: отклонение от пега 1:1 к BTC (overrides в конфиге при необходимости).",
                Tg::descriptions(),
                alerts,
                cfg.alert_delta_threshold_percent
            );
            bot.send_message(chat, t).await?;
        }
        Tg::List | Tg::Table => {
            let g = snap.read().await;
            if g.rows.is_empty() {
                bot.send_message(
                    chat,
                    "Данных ещё нет — дождитесь первого обновления с CoinMarketCap.",
                )
                .await?;
                return Ok(());
            }
            let body = format_table_block(&g.rows, g.btc_usd);
            let header = chrono::Utc::now()
                .format("Обновлено: %Y-%m-%d %H:%M UTC\n\n")
                .to_string();
            let text = format!("{header}{body}");
            for chunk in split_telegram_html(&text) {
                bot.send_message(chat, chunk)
                    .parse_mode(teloxide::types::ParseMode::Html)
                    .await?;
            }
        }
        Tg::ChatInfo => {
            let text = format!("Чат: {}\nID: {}", msg.chat.title().unwrap_or_default(), msg.chat.id);
            bot.send_message(chat, text).await?;
        }
    }
    Ok(())
}

/// Лимит Telegram ~4096; режем по переносам строк.
fn split_telegram_html(s: &str) -> Vec<String> {
    const MAX: usize = 4000;
    if s.len() <= MAX {
        return vec![s.to_string()];
    }
    let mut v = Vec::new();
    let mut start = 0;
    let b = s.as_bytes();
    while start < s.len() {
        let end = (start + MAX).min(s.len());
        if end == s.len() {
            v.push(s[start..end].to_string());
            break;
        }
        let mut cut = end;
        while cut > start && b[cut - 1] != b'\n' {
            cut -= 1;
        }
        if cut <= start {
            cut = end;
        }
        v.push(s[start..cut].to_string());
        start = cut;
    }
    v
}

async fn list_categories_cmc() -> Result<()> {
    let key = std::env::var("CMC_API_KEY").context("нужен CMC_API_KEY в окружении")?;
    let c = CmcClient::new(&key)?;
    let mut start = 1u32;
    loop {
        let page = c.list_categories(start, 200).await?;
        if page.is_empty() {
            break;
        }
        for r in &page {
            let t = format!("{} {}", r.name, r.title).to_lowercase();
            if t.contains("wrap")
                || t.contains("btc")
                || t.contains("bitcoin")
                || t.contains("synthetic")
            {
                println!("{}\t{}", r.id, r.title);
            }
        }
        if page.len() < 200 {
            break;
        }
        start = start
            .checked_add(200)
            .context("много категорий")?;
    }
    Ok(())
}

async fn app_main(cfg: Config) -> Result<()> {
    let cmc = CmcClient::new(&cfg.cmc_api_key)?;
    let snap: SharedSnapshot = Arc::new(RwLock::new(Snapshot::new()));
    let cfg = Arc::new(cfg);

    let snap_mon = snap.clone();
    let cfg_mon = cfg.clone();
    let cmc_mon = cmc.clone();
    let alert_chat = cfg
        .telegram_alert_chat_id
        .map(ChatId);
    let bot_alert = if alert_chat.is_some() {
        Some(Bot::new(&cfg_mon.telegram_bot_token))
    } else {
        None
    };
    let bot_for_alerts = bot_alert.clone();
    tokio::spawn(async move {
        run_monitor_loop(cfg_mon, cmc_mon, snap_mon, bot_for_alerts, alert_chat).await;
    });

    let bot = Bot::new(&cfg.telegram_bot_token);
    let handler = dptree::entry().branch(
        Update::filter_message()
            .filter_command::<Tg>()
            .endpoint(on_cmd),
    );
    let cfg_bot = cfg.clone();
    let snap_bot = snap.clone();
    info!("bot polling…");
    Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![snap_bot, cfg_bot])
        .enable_ctrlc_handler()
        .build()
        .dispatch()
        .await;
    Ok(())
}

#[derive(Subcommand)]
enum Commands {
    /// Таблица в терминале (цикл): Binance spot, недельные свечи, ratio; пауза `poll_interval_secs` в TOML
    BinanceTable {
        /// TOML: poll_interval_secs, initial_waiting_weeks, short_multiplier, …
        #[arg(long, default_value = "binance.toml")]
        config: PathBuf,
        /// Только эти пары для отладки: база или полный символ, через запятую/пробел (`BTC,ETH`). Если не задано — env `BINANCE_DEBUG_SYMBOLS`, иначе весь рынок.
        #[arg(long)]
        symbols: Option<String>,
        /// Недельные свечи из CSV (`Coin,Open time,Open,High,Low,Close`) вместо API. Иначе env `BINANCE_PRICES_CSV`.
        #[arg(long)]
        prices_csv: Option<PathBuf>,
    },
}

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
    /// Конфиг CMC/Telegram (без подкоманды — режим бота)
    #[arg(long, default_value = "config.toml")]
    config: PathBuf,
    /// Напечатать id категорий CMC (нужен CMC_API_KEY)
    #[arg(long)]
    list_categories: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        "info,teloxide=warn"
            .parse()
            .expect("static env filter string")
    });
    tracing_subscriber::fmt().with_env_filter(filter).init();
    let cli = Cli::parse();
    if cli.list_categories {
        return list_categories_cmc().await;
    }
    if let Some(Commands::BinanceTable {
        config,
        symbols,
        prices_csv,
    }) = &cli.command
    {
        let symbol_filter = symbols
            .as_ref()
            .filter(|s| !s.trim().is_empty())
            .cloned()
            .or_else(|| {
                std::env::var(SYMBOL_FILTER_ENV)
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            });
        let prices_csv = prices_csv.clone().or_else(|| {
            std::env::var(PRICES_CSV_ENV)
                .ok()
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from)
        });
        return binance_weekly::run_table(config, symbol_filter, prices_csv).await;
    }
    let cfg = Config::load(&cli.config)?;
    app_main(cfg).await
}
