//! Недельные свечи Binance spot: отбор USDT-пар, полная история klines от `onboardDate`, цикл таблицы, фильтр «старого» касания shortPrice.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use chrono::{NaiveDate, TimeZone, Utc};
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
/// Сколько строк печатать после сортировки по ratio (убывание).
const TABLE_TOP_N: usize = 20;

/// Ограничить `binance-table` только перечисленными парами (см. `apply_symbols_filter`).
/// Удобно задать в VS Code `launch.json` → `env`, без смены TOML.
pub const SYMBOL_FILTER_ENV: &str = "BINANCE_DEBUG_SYMBOLS";
/// Недельные свечи из CSV вместо `/klines` (офлайн-проверка логики таблицы).
pub const PRICES_CSV_ENV: &str = "BINANCE_PRICES_CSV";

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

#[derive(Debug, Clone)]
struct CsvSymbolData {
    candles: Vec<Candle>,
    last_close: f64,
}

#[derive(Debug)]
struct CsvPriceBook {
    /// Ключ — базовый актив в верхнем регистре (`BTC`).
    by_base: HashMap<String, CsvSymbolData>,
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

/// Фильтр имени базового актива как в Power Query (по `baseAsset`, верхний регистр).
fn is_excluded_coin_name(base_upper: &str) -> bool {
        base_upper.starts_with("PAX")
        || base_upper.contains("UP")
        || base_upper.contains("DOWN")
        || base_upper.contains("USD")
        || base_upper.contains("GBP")
        || base_upper.contains("EUR")
        || base_upper.contains("UST")
        || base_upper.contains("BTC")
        || base_upper == "AUD"
        || base_upper == "PAX"
        || base_upper == "DAI"
        || base_upper.ends_with("BEAR")
        || base_upper.ends_with("BULL")
}

fn passes_symbol_filters(base_u: &str, sym_u: &str, cfg: &BinanceWeeklyConfig) -> bool {
    !is_stable_base(base_u)
        && !is_excluded_coin_name(base_u)
        && !cfg.ignore.contains(base_u)
        && !cfg.ignore.contains(sym_u)
}

fn trim_csv_field(s: &str) -> &str {
    s.trim().trim_start_matches('\u{feff}')
}

fn parse_csv_open_time_ms(date_s: &str) -> Result<i64> {
    let d = NaiveDate::parse_from_str(date_s.trim(), "%Y-%m-%d")
        .with_context(|| format!("дата свечи: {date_s:?}"))?;
    Ok(Utc
        .from_utc_datetime(&d.and_hms_opt(0, 0, 0).context("полночь UTC")?)
        .timestamp_millis())
}

fn load_prices_csv(path: &Path) -> Result<CsvPriceBook> {
    let f = File::open(path).with_context(|| format!("открытие {}", path.display()))?;
    let reader = BufReader::new(f);
    let mut by_base: HashMap<String, Vec<(i64, f64, f64)>> = HashMap::new();
    for (line_no, line) in reader.lines().enumerate() {
        let line = line.with_context(|| format!("{}:{}", path.display(), line_no + 1))?;
        let line = trim_csv_field(&line);
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split(',');
        let coin = trim_csv_field(parts.next().context("CSV: coin")?).to_uppercase();
        if coin.eq_ignore_ascii_case("COIN") {
            continue;
        }
        let open_time_s = trim_csv_field(parts.next().context("CSV: open time")?);
        let _open = parts.next().context("CSV: open")?;
        let high_s = trim_csv_field(parts.next().context("CSV: high")?);
        let _low = parts.next().context("CSV: low")?;
        let close_s = trim_csv_field(parts.next().context("CSV: close")?);
        let open_time = parse_csv_open_time_ms(open_time_s)?;
        let high: f64 = high_s.parse().with_context(|| format!("high {high_s}"))?;
        let close: f64 = close_s.parse().with_context(|| format!("close {close_s}"))?;
        by_base
            .entry(coin)
            .or_default()
            .push((open_time, high, close));
    }
    if by_base.is_empty() {
        bail!("{}: нет строк с данными", path.display());
    }
    let mut out = HashMap::new();
    for (base, mut rows) in by_base {
        rows.sort_by_key(|r| r.0);
        rows.dedup_by_key(|r| r.0);
        let last_close = rows
            .last()
            .map(|r| r.2)
            .context("пустые свечи после dedup")?;
        let candles = rows
            .into_iter()
            .map(|(open_time, high, _)| Candle { open_time, high })
            .collect();
        out.insert(
            base,
            CsvSymbolData {
                candles,
                last_close,
            },
        );
    }
    Ok(CsvPriceBook { by_base: out })
}

/// Символы из CSV: те же фильтры базового актива, что и у `collect_spot_symbols`.
fn collect_symbols_from_csv(cfg: &BinanceWeeklyConfig, book: &CsvPriceBook) -> Vec<SpotSymbol> {
    let quote = cfg.quote_asset.as_str();
    let mut out: Vec<SpotSymbol> = Vec::new();
    for (base_u, data) in &book.by_base {
        let sym_for_ignore = format!("{base_u}{quote}");
        if !passes_symbol_filters(base_u, &sym_for_ignore, cfg) {
            continue;
        }
        let onboard_date_ms = data
            .candles
            .first()
            .map(|c| c.open_time)
            .unwrap_or(FALLBACK_ONBOARD_MS);
        out.push(SpotSymbol {
            symbol: base_u.clone(),
            onboard_date_ms,
        });
    }
    out.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    out.dedup_by(|a, b| a.symbol == b.symbol);
    out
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

/// USDT (или quote) spot, TRADING, не стейбл-база, не leveraged-имя (UP/DOWN/BEAR/BULL/USD…), не в ignore.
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
        let sym_u = sym.to_uppercase();
        if !passes_symbol_filters(&base_u, &sym_u, cfg) {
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
    now_ms: i64,
) -> Option<TableRow> {
    let iw = cfg.initial_waiting_weeks as usize;
    if candles.len() <= iw {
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
        // if candles.len() - idx > (cfg.in_trade_waiting_weeks * 2) as usize {
        //     return None;
        // }
        let open_ms = candles[idx].open_time;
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

pub async fn run_table(
    cfg_path: &Path,
    symbols_filter: Option<String>,
    prices_csv: Option<PathBuf>,
) -> Result<()> {
    let cfg = BinanceWeeklyConfig::load(cfg_path)?;
    let client = Arc::new(client()?);
    let filt = symbols_filter
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if filt.is_some() {
        info!("binance-table: фильтр символов — только перечисленные пары");
    }
    if let Some(p) = &prices_csv {
        info!(
            "binance-table: свечи и цены из CSV {} (без Binance klines/ticker)",
            p.display()
        );
    }
    info!(
        "binance-table: цикл каждые {} сек (Ctrl+C — выход)",
        cfg.poll_interval_secs
    );
    let pause = Duration::from_secs(cfg.poll_interval_secs);
    loop {
        if let Err(e) = run_table_once(&client, &cfg, filt, prices_csv.as_deref()).await {
            warn!("итерация: {e:#}");
        }
        tokio::time::sleep(pause).await;
    }
}

async fn run_table_once(
    client: &Arc<reqwest::Client>,
    cfg: &BinanceWeeklyConfig,
    symbols_filter: Option<&str>,
    prices_csv: Option<&Path>,
) -> Result<()> {
    let csv_book = prices_csv
        .map(load_prices_csv)
        .transpose()
        .context("CSV prices")?;

    let mut symbols = if let Some(ref book) = csv_book {
        info!("символы из CSV (фильтры как у spot)…");
        collect_symbols_from_csv(cfg, book)
    } else {
        info!("загрузка списка символов Binance spot…");
        collect_spot_symbols(cfg).await?
    };
    if let Some(raw) = symbols_filter {
        symbols = apply_symbols_filter(&symbols, raw, cfg.quote_asset.as_str())?;
        info!("после фильтра отладки: {} пар", symbols.len());
    } else {
        info!("после фильтров: {} пар", symbols.len());
    }

    let source = if csv_book.is_some() {
        "CSV"
    } else {
        "Binance"
    };
    println!(
        "\n=== {} UTC | источник: {source} | символов: {} ===",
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
        let csv_row = csv_book
            .as_ref()
            .and_then(|book| book.by_base.get(sym.as_str()).cloned());
        tasks.spawn(async move {
            let _permit = s
                .acquire()
                .await
                .expect("semaphore open while tasks run");
            let res: Result<Option<TableRow>> = async {
                let (candles, price, now_ms) = if let Some(data) = csv_row {
                    let now_ms = data
                        .candles
                        .last()
                        .map(|c| c.open_time.saturating_add(MS_PER_WEEK))
                        .unwrap_or_else(|| Utc::now().timestamp_millis());
                    (data.candles, data.last_close, now_ms)
                } else {
                    let candles =
                        fetch_all_weekly_klines(&c, &sym, onboard_ms, lim).await?;
                    let price = fetch_ticker_price(&c, &sym).await?;
                    let now_ms = Utc::now().timestamp_millis();
                    (candles, price, now_ms)
                };
                Ok(eval_symbol(&cfg_c, &sym, &candles, price, now_ms))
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

    let total_rows = rows.len();
    rows.truncate(TABLE_TOP_N);
    print_table(
        &rows,
        total_rows,
        now_unix(),
        errors,
        cfg.quote_asset.as_str(),
    );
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

fn print_table(
    rows: &[TableRow],
    total_rows: usize,
    updated_unix: i64,
    errors: u32,
    quote_asset: &str,
) {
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
    let rows_note = if total_rows > rows.len() {
        format!("{} из {}", rows.len(), total_rows)
    } else {
        rows.len().to_string()
    };
    println!(
        "строк: {rows_note} | ошибок запросов: {errors} | unix {updated_unix}"
    );
}
