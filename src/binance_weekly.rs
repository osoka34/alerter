//! Недельные свечи Binance spot: отбор USDT-пар, кеш символов, фильтр «старого» касания shortPrice.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use chrono::Utc;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tracing::{info, warn};

const SPOT_BASE: &str = "https://api.binance.com";
const MS_PER_WEEK: i64 = 7 * 24 * 3600 * 1000;

#[derive(Debug, Deserialize)]
pub struct BinanceWeeklyFileConfig {
    /// Сколько первых недельных свечей после начала истории на бирже брать для initialMax.
    pub initial_waiting_weeks: u32,
    /// Множитель к initialMax → shortPrice.
    pub short_multiplier: f64,
    /// Если после окна был high > shortPrice и с **последнего** такого события прошло **строго больше**
    /// стольки недель — монета не попадает в таблицу.
    pub in_trade_waiting_weeks: u32,
    /// Игнор: базовый актив (`BTC`) или полный символ (`BTCUSDT`), без учёта регистра.
    #[serde(default)]
    pub ignore_symbols: Vec<String>,
    /// Куда сохранять отфильтрованный список символов.
    #[serde(default = "default_cache_path")]
    pub cache_path: String,
    /// Котируемая валюта (по умолчанию USDT).
    #[serde(default = "default_quote")]
    pub quote_asset: String,
    /// Сколько недельных свечей запрашивать (не больше 100 для веса 1 у /klines).
    #[serde(default = "default_kline_limit")]
    pub kline_limit: u32,
    /// Параллельных запросов klines (осторожно с лимитами Binance).
    #[serde(default = "default_concurrency")]
    pub concurrency: u32,
}

fn default_cache_path() -> String {
    "cache/binance_usdt_symbols.json".to_string()
}

fn default_quote() -> String {
    "USDT".to_string()
}

fn default_kline_limit() -> u32 {
    100
}

fn default_concurrency() -> u32 {
    8
}

#[derive(Debug, Clone)]
pub struct BinanceWeeklyConfig {
    pub initial_waiting_weeks: u32,
    pub short_multiplier: f64,
    pub in_trade_waiting_weeks: u32,
    pub ignore: HashSet<String>,
    pub cache_path: PathBuf,
    pub quote_asset: String,
    pub kline_limit: u32,
    pub concurrency: usize,
}

impl BinanceWeeklyFileConfig {
    pub fn into_resolved(self) -> Result<BinanceWeeklyConfig> {
        if self.initial_waiting_weeks == 0 {
            bail!("initial_waiting_weeks должен быть >= 1");
        }
        if self.short_multiplier <= 0.0 {
            bail!("short_multiplier должен быть > 0");
        }
        let kl = self.kline_limit;
        if kl == 0 || kl > 100 {
            bail!("kline_limit должен быть 1..=100 (вес API и достаточность истории)");
        }
        let conc = self.concurrency.max(1).min(32) as usize;
        let ignore: HashSet<String> = self
            .ignore_symbols
            .into_iter()
            .map(|s| s.trim().to_uppercase())
            .filter(|s| !s.is_empty())
            .collect();
        Ok(BinanceWeeklyConfig {
            initial_waiting_weeks: self.initial_waiting_weeks,
            short_multiplier: self.short_multiplier,
            in_trade_waiting_weeks: self.in_trade_waiting_weeks,
            ignore,
            cache_path: PathBuf::from(self.cache_path),
            quote_asset: self.quote_asset.trim().to_uppercase(),
            kline_limit: kl,
            concurrency: conc,
        })
    }
}

impl BinanceWeeklyConfig {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        let text = std::fs::read_to_string(p).with_context(|| format!("чтение {}", p.display()))?;
        let file: BinanceWeeklyFileConfig = toml::from_str(&text).context("парсинг TOML")?;
        file.into_resolved()
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct SymbolCache {
    updated_unix: i64,
    symbols: Vec<String>,
}

#[derive(Debug, Clone)]
struct Candle {
    open_time: i64,
    high: f64,
}

#[derive(Debug, Clone)]
pub struct TableRow {
    pub symbol: String,
    pub initial_max: f64,
    pub short_price: f64,
    pub actual_price: f64,
    pub ratio: f64,
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn is_stable_base(base_upper: &str) -> bool {
    matches!(
        base_upper,
        "USDT" | "USDC" | "BUSD" | "DAI" | "TUSD" | "FDUSD" | "USDD" | "USDP" | "GUSD"
            | "PYUSD" | "USDE" | "EUR" | "GBP" | "AEUR" | "PAX" | "UST" | "USDS"
    )
}

fn client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent(concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("request client")
}

async fn get_json(client: &reqwest::Client, url: Url) -> Result<Json> {
    let resp = client.get(url).send().await?.error_for_status()?;
    Ok(resp.json().await?)
}

/// USDT (или quote) spot, TRADING, не стейбл-база, не в ignore.
pub async fn collect_spot_symbols(cfg: &BinanceWeeklyConfig) -> Result<Vec<String>> {
    let client = client()?;
    let url = Url::parse(&format!("{SPOT_BASE}/api/v3/exchangeInfo")).unwrap();
    let v = get_json(&client, url).await?;
    let symbols = v
        .get("symbols")
        .and_then(|s| s.as_array())
        .context("exchangeInfo.symbols")?;
    let quote = cfg.quote_asset.as_str();
    let mut out: Vec<String> = Vec::new();
    for s in symbols {
        let status = s.get("status").and_then(|x| x.as_str()).unwrap_or("");
        if status != "TRADING" {
            continue;
        }
        let q = s.get("quoteAsset").and_then(|x| x.as_str()).unwrap_or("");
        if q != quote {
            continue;
        }
        let spot_ok = s
            .get("isSpotTradingAllowed")
            .and_then(|x| x.as_bool())
            .unwrap_or(true);
        if !spot_ok {
            continue;
        }
        let sym = s.get("symbol").and_then(|x| x.as_str()).unwrap_or("");
        let base = s.get("baseAsset").and_then(|x| x.as_str()).unwrap_or("");
        let base_u = base.to_uppercase();
        if is_stable_base(&base_u) {
            continue;
        }
        let sym_u = sym.to_uppercase();
        if cfg.ignore.contains(&base_u) || cfg.ignore.contains(&sym_u) {
            continue;
        }
        out.push(sym_u);
    }
    out.sort();
    out.dedup();
    Ok(out)
}

pub fn write_symbol_cache(path: &Path, symbols: &[String]) -> Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("mkdir {}", dir.display()))?;
    }
    let cache = SymbolCache {
        updated_unix: now_unix(),
        symbols: symbols.to_vec(),
    };
    let text = serde_json::to_string_pretty(&cache).context("serialize cache")?;
    std::fs::write(path, text).with_context(|| format!("запись {}", path.display()))?;
    Ok(())
}

fn parse_klines(arr: &[Json]) -> Result<Vec<Candle>> {
    let mut candles = Vec::with_capacity(arr.len());
    for row in arr {
        let r = row.as_array().context("kline row array")?;
        let open_time = r
            .get(0)
            .and_then(|x| x.as_i64().or_else(|| x.as_u64().map(|u| u as i64)))
            .context("kline open time")?;
        let high_s = r.get(2).and_then(|x| x.as_str()).context("kline high str")?;
        let high: f64 = high_s.parse().context("kline high parse")?;
        candles.push(Candle { open_time, high });
    }
    Ok(candles)
}

/// Последняя свеча (по времени открытия), у которой high > short_price, среди индексов [start_idx..].
fn last_index_high_above(candles: &[Candle], start_idx: usize, short_price: f64) -> Option<usize> {
    let mut last = None;
    for i in start_idx..candles.len() {
        if candles[i].high > short_price {
            last = Some(i);
        }
    }
    last
}

fn weeks_since_open(now_ms: i64, candle_open_ms: i64) -> f64 {
    (now_ms - candle_open_ms) as f64 / MS_PER_WEEK as f64
}

/// None — пропуск строки (мало свечей / «старая» сделка).
fn eval_symbol(
    cfg: &BinanceWeeklyConfig,
    symbol: &str,
    candles: &[Candle],
    actual_price: f64,
) -> Option<TableRow> {
    let iw = cfg.initial_waiting_weeks as usize;
    if candles.len() < iw {
        return None;
    }
    let initial_max = candles[..iw]
        .iter()
        .map(|c| c.high)
        .fold(f64::NEG_INFINITY, f64::max);
    if !initial_max.is_finite() || initial_max <= 0.0 {
        return None;
    }
    let short_price = initial_max * cfg.short_multiplier;
    let start_after = iw;
    if let Some(idx) = last_index_high_above(candles, start_after, short_price) {
        let open_ms = candles[idx].open_time;
        let now_ms = Utc::now().timestamp_millis();
        let w = weeks_since_open(now_ms, open_ms);
        if w > cfg.in_trade_waiting_weeks as f64 {
            return None;
        }
    }
    if !actual_price.is_finite() || actual_price <= 0.0 {
        return None;
    }
    let ratio = actual_price / initial_max;
    Some(TableRow {
        symbol: symbol.to_string(),
        initial_max,
        short_price,
        actual_price,
        ratio,
    })
}

async fn fetch_klines(client: &reqwest::Client, symbol: &str, limit: u32) -> Result<Vec<Candle>> {
    let mut url = Url::parse(&format!("{SPOT_BASE}/api/v3/klines")).unwrap();
    url.query_pairs_mut()
        .append_pair("symbol", symbol)
        .append_pair("interval", "1w")
        .append_pair("limit", &limit.to_string());
    let v = get_json(client, url).await?;
    let arr = v.as_array().context("klines array")?;
    parse_klines(arr)
}

async fn fetch_ticker_price(client: &reqwest::Client, symbol: &str) -> Result<f64> {
    let mut url = Url::parse(&format!("{SPOT_BASE}/api/v3/ticker/price")).unwrap();
    url.query_pairs_mut().append_pair("symbol", symbol);
    let v = get_json(client, url).await?;
    let s = v.get("price").and_then(|x| x.as_str()).context("ticker price")?;
    s.parse().context("ticker price parse")
}

pub async fn run_table(cfg_path: &Path) -> Result<()> {
    let cfg = BinanceWeeklyConfig::load(cfg_path)?;
    let client = Arc::new(client()?);

    info!("загрузка списка символов Binance spot…");
    let symbols = collect_spot_symbols(&cfg).await?;
    info!("после фильтров: {} пар", symbols.len());
    write_symbol_cache(&cfg.cache_path, &symbols)?;
    info!("кеш символов: {}", cfg.cache_path.display());

    let sem = Arc::new(Semaphore::new(cfg.concurrency));
    let mut tasks = tokio::task::JoinSet::new();
    let lim = cfg.kline_limit;
    for sym in symbols.clone() {
        let c = client.clone();
        let s = sem.clone();
        let cfg_c = cfg.clone();
        tasks.spawn(async move {
            let _permit = s
                .acquire()
                .await
                .expect("semaphore open while tasks run");
            let res: Result<Option<TableRow>> = async {
                let candles = fetch_klines(&c, &sym, lim).await?;
                let price = fetch_ticker_price(&c, &sym).await?;
                Ok(eval_symbol(&cfg_c, &sym, &candles, price))
            }
            .await;
            (sym, res)
        });
    }

    let mut rows: Vec<TableRow> = Vec::new();
    let mut errors = 0u32;
    while let Some(joined) = tasks.join_next().await {
        match joined {
            Ok((_sym, Ok(Some(r)))) => rows.push(r),
            Ok((_, Ok(None))) => {}
            Ok((sym, Err(e))) => {
                errors += 1;
                warn!("{sym}: {e:#}");
            }
            Err(e) => {
                errors += 1;
                warn!("join: {e}");
            }
        }
    }

    rows.sort_by(|a, b| {
        b.ratio
            .partial_cmp(&a.ratio)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    print_table(&rows, now_unix(), errors);
    Ok(())
}

fn print_table(rows: &[TableRow], updated_unix: i64, errors: u32) {
    let w_sym = 14usize;
    let w_p = 14usize;
    let w_r = 10usize;
    let sep = format!(
        "{}-+{}-+{}-+{}-+{}",
        "-".repeat(w_sym),
        "-".repeat(w_p),
        "-".repeat(w_p),
        "-".repeat(w_p),
        "-".repeat(w_r),
    );
    println!(
        "{:<w_sym$} | {:>w_p$} | {:>w_p$} | {:>w_p$} | {:>w_r$}",
        "symbol",
        "initial_max",
        "short_price",
        "actual",
        "ratio",
        w_sym = w_sym,
        w_p = w_p,
        w_r = w_r,
    );
    println!("{sep}");
    for r in rows {
        println!(
            "{:<w_sym$} | {:>w_p$.8} | {:>w_p$.8} | {:>w_p$.8} | {:>w_r$.6}",
            r.symbol,
            r.initial_max,
            r.short_price,
            r.actual_price,
            r.ratio,
            w_sym = w_sym,
            w_p = w_p,
            w_r = w_r,
        );
    }
    println!("{sep}");
    println!(
        "строк: {} | ошибок запросов: {} | кеш списка символов: unix {}",
        rows.len(),
        errors,
        updated_unix
    );
}
