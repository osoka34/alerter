//! Недельные свечи Binance spot: отбор USDT-пар, полная история klines от `onboardDate`, цикл таблицы, фильтр «старого» касания shortPrice.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value as Json;
use tokio::sync::Semaphore;
use tracing::{info, warn};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

const SPOT_BASE: &str = "https://api.binance.com";
const MS_PER_WEEK: i64 = 7 * 24 * 3600 * 1000;
/// Нижняя граница `startTime` для klines, если в `exchangeInfo` нет `onboardDate` (2017-07-01 UTC).
const FALLBACK_ONBOARD_MS: i64 = 1_498_867_200_000;
/// Защита от бесконечного цикла при пагинации klines.
const KLINES_MAX_PAGES: u32 = 2_000;

/// Ограничить `binance-table` только перечисленными парами (см. `apply_symbols_filter`).
/// Удобно задать в VS Code `launch.json` → `env`, без смены TOML.
pub const SYMBOL_FILTER_ENV: &str = "BINANCE_DEBUG_SYMBOLS";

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
    /// Пауза между полными проходами (exchangeInfo + klines + цены), секунды.
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
    /// Котируемая валюта (по умолчанию USDT).
    #[serde(default = "default_quote")]
    pub quote_asset: String,
    /// Размер страницы при пагинации `/klines` (1..=1000). История тянется от `onboardDate` до текущей недели.
    #[serde(default = "default_kline_limit")]
    pub kline_limit: u32,
    /// Параллельных запросов klines (осторожно с лимитами Binance).
    #[serde(default = "default_concurrency")]
    pub concurrency: u32,
}

fn default_poll_interval_secs() -> u64 {
    180
}

fn default_quote() -> String {
    "USDT".to_string()
}

fn default_kline_limit() -> u32 {
    1000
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
    pub poll_interval_secs: u64,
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
        if kl == 0 || kl > 1000 {
            bail!("kline_limit должен быть 1..=1000 (размер страницы /klines, Binance max)");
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
            poll_interval_secs: self.poll_interval_secs.max(30),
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

#[derive(Debug, Clone)]
struct Candle {
    open_time: i64,
    high: f64,
}

/// Спот-пара после фильтров + время листинга (`exchangeInfo.symbols[].onboardDate`).
#[derive(Debug, Clone)]
pub struct SpotSymbol {
    pub symbol: String,
    /// Мс Unix; для запроса klines с первой доступной недели после появления пары.
    pub onboard_date_ms: i64,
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
pub async fn collect_spot_symbols(cfg: &BinanceWeeklyConfig) -> Result<Vec<SpotSymbol>> {
    let client = client()?;
    let url = Url::parse(&format!("{SPOT_BASE}/api/v3/exchangeInfo")).unwrap();
    let v = get_json(&client, url).await?;
    let symbols = v
        .get("symbols")
        .and_then(|s| s.as_array())
        .context("exchangeInfo.symbols")?;
    let quote = cfg.quote_asset.as_str();
    let mut out: Vec<SpotSymbol> = Vec::new();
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
        let onboard_date_ms = s
            .get("onboardDate")
            .and_then(|x| x.as_i64().or_else(|| x.as_u64().map(|u| u as i64)))
            .unwrap_or(FALLBACK_ONBOARD_MS);
        out.push(SpotSymbol {
            symbol: sym_u,
            onboard_date_ms,
        });
    }
    out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    out.dedup_by(|a, b| a.symbol == b.symbol);
    Ok(out)
}

/// Сужает список после `collect_spot_symbols`: полный символ (`ETHUSDT`) или только база (`ETH`) → `{base}{quote}`.
fn apply_symbols_filter(
    exchange_symbols: &[SpotSymbol],
    raw: &str,
    quote: &str,
) -> Result<Vec<SpotSymbol>> {
    let map: HashMap<&str, &SpotSymbol> =
        exchange_symbols.iter().map(|s| (s.symbol.as_str(), s)).collect();
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for part in raw
        .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let u = part.to_uppercase();
        let spec = if let Some(sp) = map.get(u.as_str()) {
            *sp
        } else {
            let cand = format!("{u}{quote}");
            if let Some(sp) = map.get(cand.as_str()) {
                *sp
            } else {
                warn!(
                    "symbols filter: нет в списке spot после фильтров TOML ({}): {}",
                    quote, part
                );
                continue;
            }
        };
        if seen.insert(spec.symbol.clone()) {
            out.push((*spec).clone());
        }
    }
    if out.is_empty() {
        bail!(
            "фильтр символов: ни один тикер не найден среди допустимых пар (quote_asset={quote})"
        );
    }
    Ok(out)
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

/// Все недельные свечи от листинга (`start_ms` ≈ `onboardDate`) до текущей недели (пагинация `/klines`).
async fn fetch_all_weekly_klines(
    client: &reqwest::Client,
    symbol: &str,
    start_ms: i64,
    page_limit: u32,
) -> Result<Vec<Candle>> {
    let mut all: Vec<Candle> = Vec::new();
    let mut fetch_start = start_ms.max(0);

    for _ in 0..KLINES_MAX_PAGES {
        let mut url = Url::parse(&format!("{SPOT_BASE}/api/v3/klines")).unwrap();
        url.query_pairs_mut()
            .append_pair("symbol", symbol)
            .append_pair("interval", "1w")
            .append_pair("limit", &page_limit.to_string())
            .append_pair("startTime", &fetch_start.to_string());

        let v = get_json(client, url).await?;
        let arr = v.as_array().context("klines array")?;
        let batch = parse_klines(arr)?;
        if batch.is_empty() {
            break;
        }
        let last_open = batch
            .last()
            .map(|c| c.open_time)
            .context("klines: непустой batch без last")?;
        let got = batch.len() as u32;
        all.extend(batch);
        if got < page_limit {
            break;
        }
        fetch_start = last_open.saturating_add(1);
    }

    all.sort_by_key(|c| c.open_time);
    all.dedup_by_key(|c| c.open_time);
    if all.is_empty() {
        bail!("klines {symbol}: нет данных (startTime={start_ms})");
    }
    Ok(all)
}

/// Последняя свеча (по времени открытия), у которой high > short_price, среди индексов [start_idx..].
fn first_index_high_above(candles: &[Candle], start_idx: usize, short_price: f64) -> Option<usize> {
    let mut first = None;
    for i in start_idx..candles.len() {
        if candles[i].high > short_price {
            first = Some(i);
            break;
        }
    }
    first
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
        .fold(0.0, f64::max);
    if !initial_max.is_finite() || initial_max <= 0.0 {
        return None;
    }
    let short_price = initial_max * cfg.short_multiplier;
    let start_after = iw;
    if let Some(idx) = first_index_high_above(candles, start_after, short_price) {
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

async fn fetch_ticker_price(client: &reqwest::Client, symbol: &str) -> Result<f64> {
    let mut url = Url::parse(&format!("{SPOT_BASE}/api/v3/ticker/price")).unwrap();
    url.query_pairs_mut().append_pair("symbol", symbol);
    let v = get_json(client, url).await?;
    let s = v.get("price").and_then(|x| x.as_str()).context("ticker price")?;
    s.parse().context("ticker price parse")
}

pub async fn run_table(cfg_path: &Path, symbols_filter: Option<String>) -> Result<()> {
    let cfg = BinanceWeeklyConfig::load(cfg_path)?;
    let client = Arc::new(client()?);
    let filt = symbols_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if filt.is_some() {
        info!("binance-table: фильтр символов — только перечисленные пары");
    }
    info!(
        "binance-table: цикл каждые {} сек (Ctrl+C — выход)",
        cfg.poll_interval_secs
    );
    let pause = Duration::from_secs(cfg.poll_interval_secs);
    loop {
        if let Err(e) = run_table_once(&client, &cfg, filt).await {
            warn!("итерация: {e:#}");
        }
        tokio::time::sleep(pause).await;
    }
}

async fn run_table_once(
    client: &Arc<reqwest::Client>,
    cfg: &BinanceWeeklyConfig,
    symbols_filter: Option<&str>,
) -> Result<()> {
    info!("загрузка списка символов Binance spot…");
    let mut symbols = collect_spot_symbols(cfg).await?;
    if let Some(raw) = symbols_filter {
        symbols = apply_symbols_filter(&symbols, raw, cfg.quote_asset.as_str())?;
        info!("после фильтра отладки: {} пар", symbols.len());
    } else {
        info!("после фильтров: {} пар", symbols.len());
    }

    println!(
        "\n=== {} UTC | символов: {} ===",
        Utc::now().format("%Y-%m-%d %H:%M:%S"),
        symbols.len()
    );

    let sem = Arc::new(Semaphore::new(cfg.concurrency));
    let mut tasks = tokio::task::JoinSet::new();
    let lim = cfg.kline_limit;
    for spec in symbols.clone() {
        let sym = spec.symbol.clone();
        let onboard_ms = spec.onboard_date_ms;
        let c = client.clone();
        let s = sem.clone();
        let cfg_c = cfg.clone();
        tasks.spawn(async move {
            let _permit = s
                .acquire()
                .await
                .expect("semaphore open while tasks run");
            let res: Result<Option<TableRow>> = async {
                let candles = fetch_all_weekly_klines(&c, &sym, onboard_ms, lim).await?;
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
            Ok((sym, task_res)) => match task_res {
                Ok(Some(r)) => rows.push(r),
                Ok(None) => {}
                Err(e) => {
                    errors += 1;
                    warn!("{sym}: {e:#}");
                }
            },
            Err(e) => {
                errors += 1;
                warn!("join: {e:#}");
            }
        }
    }

    rows.sort_by(|a, b| {
        b.ratio
            .partial_cmp(&a.ratio)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });

    print_table(&rows, now_unix(), errors, cfg.quote_asset.as_str());
    Ok(())
}

fn display_cols(s: &str) -> usize {
    UnicodeWidthStr::width(s)
}

fn pad_right_display_cols(s: &str, target_cols: usize) -> String {
    let mut out = s.to_string();
    while display_cols(&out) < target_cols {
        out.push(' ');
    }
    out
}

fn truncate_display_cols(s: &str, max_cols: usize) -> String {
    if display_cols(s) <= max_cols {
        return s.to_string();
    }
    let mut w = 0usize;
    let mut out = String::new();
    for ch in s.chars() {
        let cw = UnicodeWidthChar::width(ch).unwrap_or(0);
        if w + cw > max_cols {
            break;
        }
        w += cw;
        out.push(ch);
    }
    out
}

fn print_table(rows: &[TableRow], updated_unix: i64, errors: u32, quote_asset: &str) {
    let price_prec = if quote_asset == "USDT" { 3usize } else { 8usize };
    // Верхняя граница ширины колонки symbol (экранные колонки терминала).
    const W_SYM_MAX: usize = 40;
    let w_sym = rows
        .iter()
        .map(|r| display_cols(&r.symbol))
        .chain(std::iter::once(display_cols("symbol")))
        .max()
        .unwrap_or(6)
        .clamp(6, W_SYM_MAX);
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
    let head_sym = pad_right_display_cols("symbol", w_sym);
    println!(
        "{} | {:>w_p$} | {:>w_p$} | {:>w_p$} | {:>w_r$}",
        head_sym,
        "initial_max",
        "short_price",
        "actual",
        "ratio",
        w_p = w_p,
        w_r = w_r,
    );
    println!("{sep}");
    for r in rows {
        let sym_cell = pad_right_display_cols(&truncate_display_cols(&r.symbol, w_sym), w_sym);
        println!(
            "{} | {:>w_p$.prec$} | {:>w_p$.prec$} | {:>w_p$.prec$} | {:>w_r$.6}",
            sym_cell,
            r.initial_max,
            r.short_price,
            r.actual_price,
            r.ratio,
            w_p = w_p,
            w_r = w_r,
            prec = price_prec,
        );
    }
    println!("{sep}");
    println!(
        "строк: {} | ошибок запросов: {} | unix {}",
        rows.len(),
        errors,
        updated_unix
    );
}
