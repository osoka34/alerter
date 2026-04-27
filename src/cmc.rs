use std::collections::HashSet;

use anyhow::{anyhow, Context, Result};
use tracing::warn;
use reqwest::header::HeaderMap;
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value as Json;

use crate::config::Config;

const BASE: &str = "https://pro-api.coinmarketcap.com";

#[derive(Clone)]
pub struct CmcClient {
    client: reqwest::Client,
    api_key: String,
}

#[derive(Debug, Clone)]
pub struct CoinMeta {
    pub id: u64,
    pub name: String,
    pub symbol: String,
    #[allow(dead_code)]
    pub slug: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CategoryRow {
    pub id: String,
    pub name: String,
    pub title: String,
    #[serde(default)]
    #[allow(dead_code)]
    pub num_tokens: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct CmcStatus {
    error_code: i32,
    error_message: Option<String>,
}

impl CmcClient {
    pub fn new(api_key: impl Into<String>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent(concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            client,
            api_key: api_key.into(),
        })
    }

    fn headers(&self) -> Result<HeaderMap> {
        let mut m = HeaderMap::new();
        m.insert("X-CMC_PRO_API_KEY", self.api_key.parse()?);
        m.insert("Accept", "application/json".parse()?);
        Ok(m)
    }

    fn check_status(v: &Json) -> Result<()> {
        let status: CmcStatus = serde_json::from_value(
            v.get("status")
                .cloned()
                .ok_or_else(|| anyhow!("CMC: нет status"))?,
        )?;
        if status.error_code != 0 {
            return Err(anyhow!(
                "CMC error {}: {}",
                status.error_code,
                status.error_message.unwrap_or_default()
            ));
        }
        Ok(())
    }

    /// Список категорий (для --list-categories).
    pub async fn list_categories(&self, start: u32, limit: u32) -> Result<Vec<CategoryRow>> {
        let u = Url::parse_with_params(
            &format!("{}/v1/cryptocurrency/categories", BASE),
            [("start", start.to_string()), ("limit", limit.to_string())],
        )?;
        let v: Json = self
            .client
            .get(u)
            .headers(self.headers()?)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Self::check_status(&v)?;
        let data = v
            .get("data")
            .and_then(|d| d.as_array())
            .ok_or_else(|| anyhow!("CMC: нет data"))?;
        let mut out = Vec::new();
        for x in data {
            let row: CategoryRow = serde_json::from_value(x.clone())?;
            out.push(row);
        }
        Ok(out)
    }

    /// Монеты из категории (постранично).
    pub async fn category_coins(&self, category_id: &str) -> Result<Vec<CoinMeta>> {
        let mut start = 1u32;
        let limit = 200u32;
        let mut all = Vec::new();
        loop {
            let u = Url::parse_with_params(
                &format!("{}/v1/cryptocurrency/category", BASE),
                [
                    ("id", category_id.to_string()),
                    ("start", start.to_string()),
                    ("limit", limit.to_string()),
                    ("convert", "USD".into()),
                ],
            )?;
            let v: Json = self
                .client
                .get(u)
                .headers(self.headers()?)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            Self::check_status(&v)?;
            // Ответ: data -> { "0" | "1" | id : { "coins": [ ... ] } }
            let coins = v
                .get("data")
                .and_then(|d| d.as_object())
                .and_then(|m| m.values().next())
                .and_then(|inner| inner.get("coins").and_then(|c| c.as_array()))
                .ok_or_else(|| anyhow!("CMC category: нет data.*.coins"))?;
            if coins.is_empty() {
                break;
            }
            for c in coins {
                let id = c
                    .get("id")
                    .and_then(|x| x.as_u64())
                    .ok_or_else(|| anyhow!("coin id"))?;
                all.push(CoinMeta {
                    id,
                    name: c
                        .get("name")
                        .and_then(|x| x.as_str())
                        .unwrap_or("?")
                        .to_string(),
                    symbol: c
                        .get("symbol")
                        .and_then(|x| x.as_str())
                        .unwrap_or("?")
                        .to_string(),
                    slug: c
                        .get("slug")
                        .and_then(|x| x.as_str())
                        .unwrap_or("?")
                        .to_string(),
                });
            }
            if coins.len() < limit as usize {
                break;
            }
            start = start
                .checked_add(coins.len() as u32)
                .context("pagination overflow")?;
        }
        Ok(all)
    }

    /// CMC id по символу.
    pub async fn map_symbols(&self, symbols: &[String]) -> Result<Vec<CoinMeta>> {
        if symbols.is_empty() {
            return Ok(vec![]);
        }
        let list = symbols.join(",");
        let u = Url::parse_with_params(
            &format!("{}/v1/cryptocurrency/map", BASE),
            [("symbol", list.as_str())],
        )?;
        let v: Json = self
            .client
            .get(u)
            .headers(self.headers()?)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Self::check_status(&v)?;
        let data = v
            .get("data")
            .and_then(|d| d.as_array())
            .ok_or_else(|| anyhow!("CMC map: нет data"))?;
        let want: HashSet<String> = symbols.iter().map(|s| s.to_uppercase()).collect();
        let mut out = Vec::new();
        for c in data {
            let id = c.get("id").and_then(|x| x.as_u64());
            let sym = c
                .get("symbol")
                .and_then(|x| x.as_str())
                .map(|s| s.to_uppercase());
            if let (Some(id), Some(sym)) = (id, sym) {
                if want.contains(&sym) {
                    out.push(CoinMeta {
                        id,
                        name: c
                            .get("name")
                            .and_then(|x| x.as_str())
                            .unwrap_or("?")
                            .to_string(),
                        symbol: sym,
                        slug: c
                            .get("slug")
                            .and_then(|x| x.as_str())
                            .unwrap_or("?")
                            .to_string(),
                    });
                }
            }
        }
        Ok(out)
    }

    /// CMC id по slug (как в URL coinmarketcap.com/currencies/<slug>/).
    /// По одному запросу: неверный slug не ломает остальные.
    pub async fn map_slugs(&self, slugs: &[String]) -> Result<Vec<CoinMeta>> {
        let mut out = Vec::new();
        for raw in slugs {
            let st = raw.trim();
            if st.is_empty() {
                continue;
            }
            let u = Url::parse_with_params(
                &format!("{}/v1/cryptocurrency/map", BASE),
                [("slug", st)],
            )?;
            let resp = match self
                .client
                .get(u)
                .headers(self.headers()?)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    warn!(slug = %st, "CMC map slug: сеть: {e}");
                    continue;
                }
            };
            if !resp.status().is_success() {
                warn!(slug = %st, status = %resp.status(), "CMC map slug: HTTP");
                continue;
            }
            let v: Json = match resp.json().await {
                Ok(j) => j,
                Err(e) => {
                    warn!(slug = %st, "CMC map slug: JSON: {e}");
                    continue;
                }
            };
            if let Err(e) = Self::check_status(&v) {
                warn!(slug = %st, "CMC map slug: {e}");
                continue;
            }
            let Some(data) = v.get("data").and_then(|d| d.as_array()) else {
                warn!(slug = %st, "CMC map slug: нет data");
                continue;
            };
            let want = st.to_lowercase();
            let mut matched = false;
            for c in data {
                let id = c.get("id").and_then(|x| x.as_u64());
                let slug_lc = c
                    .get("slug")
                    .and_then(|x| x.as_str())
                    .map(|s| s.to_lowercase());
                if let (Some(id), Some(sl_raw)) = (id, slug_lc) {
                    if sl_raw == want {
                        let slug_canon = c
                            .get("slug")
                            .and_then(|x| x.as_str())
                            .unwrap_or("?")
                            .to_string();
                        out.push(CoinMeta {
                            id,
                            name: c
                                .get("name")
                                .and_then(|x| x.as_str())
                                .unwrap_or("?")
                                .to_string(),
                            symbol: c
                                .get("symbol")
                                .and_then(|x| x.as_str())
                                .unwrap_or("?")
                                .to_uppercase(),
                            slug: slug_canon,
                        });
                        matched = true;
                        break;
                    }
                }
            }
            if !matched {
                warn!(slug = %st, "CMC map slug: монета не найдена (опечатка в slug?)");
            }
        }
        Ok(out)
    }

    /// Цены (USD) по id, чанками.
    pub async fn quotes_by_ids(&self, ids: &[u64]) -> Result<Vec<Quote>> {
        if ids.is_empty() {
            return Ok(vec![]);
        }
        const CHUNK: usize = 100;
        let mut out = Vec::new();
        for chunk in ids.chunks(CHUNK) {
            let id_list: String = chunk
                .iter()
                .map(|i| i.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let u = format!(
                "{}/v2/cryptocurrency/quotes/latest?id={}&convert=USD",
                BASE, id_list
            );
            let v: Json = self
                .client
                .get(&u)
                .headers(self.headers()?)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            Self::check_status(&v)?;
            let data = v
                .get("data")
                .and_then(|d| d.as_object())
                .ok_or_else(|| anyhow!("quotes: data"))?;
            for id in chunk {
                let Some(c) = data.get(&id.to_string()) else {
                    warn!(id, "CMC quotes: нет записи для id");
                    continue;
                };
                let price = c
                    .pointer("/quote/USD/price")
                    .and_then(|p| p.as_f64().or_else(|| p.as_str()?.parse().ok()));
                let Some(price) = price else {
                    warn!(id, "CMC quotes: нет USD price (делист / неактив)");
                    continue;
                };
                out.push(Quote { id: *id, price_usd: price });
            }
        }
        Ok(out)
    }
}

#[derive(Debug, Clone)]
pub struct Quote {
    pub id: u64,
    pub price_usd: f64,
}

/// Собрать `CoinMeta` по конфигу: категория + extra_symbols + extra_slugs, минус exclude.
pub async fn collect_instruments(cmc: &CmcClient, cfg: &Config) -> Result<Vec<CoinMeta>> {
    let exclude: HashSet<u64> = cfg.exclude_cmc_ids.iter().copied().collect();
    let mut by_id: std::collections::BTreeMap<u64, CoinMeta> = std::collections::BTreeMap::new();

    if let Some(ref cat) = cfg.cmc_category_id {
        for c in cmc.category_coins(cat).await? {
            if !exclude.contains(&c.id) {
                by_id.insert(c.id, c);
            }
        }
    }

    for c in cmc.map_symbols(&cfg.extra_symbols).await? {
        if !exclude.contains(&c.id) {
            by_id.insert(c.id, c);
        }
    }

    for c in cmc.map_slugs(&cfg.extra_slugs).await? {
        if !exclude.contains(&c.id) {
            by_id.insert(c.id, c);
        }
    }

    if by_id.is_empty() {
        return Err(anyhow!(
            "список инструментов пуст: проверьте cmc_category_id, extra_slugs и extra_symbols"
        ));
    }
    Ok(by_id.into_values().collect())
}

#[derive(Debug, Clone)]
pub struct Row {
    pub id: u64,
    pub symbol: String,
    pub name: String,
    pub price_usd: f64,
    /// (eff / btc - 1) * 100, eff = price_usd / expected_btc_per_token.
    pub delta_percent: f64,
}

pub fn build_rows(
    metas: &[CoinMeta],
    quotes: &[Quote],
    btc_cmc_id: u64,
    cfg: &Config,
) -> Result<Vec<Row>> {
    let btc = quotes
        .iter()
        .find(|q| q.id == btc_cmc_id)
        .ok_or_else(|| anyhow!("нет цены для BTC (id={})", btc_cmc_id))?
        .price_usd;
    if btc <= 0.0 {
        return Err(anyhow!("некорректная цена BTC"));
    }

    let qmap: std::collections::HashMap<u64, f64> = quotes.iter().map(|q| (q.id, q.price_usd)).collect();

    let mut rows = Vec::new();
    for m in metas {
        if m.id == btc_cmc_id {
            continue;
        }
        let Some(&p) = qmap.get(&m.id) else {
            warn!(id = m.id, sym = %m.symbol, "пропуск строки: нет цены в котировках");
            continue;
        };
        let exp = crate::config::InstrumentOverride::find(&cfg.overrides, m.id)
            .map(|o| o.expected_btc_per_token)
            .unwrap_or(1.0);
        if exp <= 0.0 {
            return Err(anyhow!("некорректный override для id={}", m.id));
        }
        let eff = p / exp;
        let delta = (eff / btc - 1.0) * 100.0;
        rows.push(Row {
            id: m.id,
            symbol: m.symbol.clone(),
            name: m.name.clone(),
            price_usd: p,
            delta_percent: delta,
        });
    }
    rows.sort_by(|a, b| a.symbol.cmp(&b.symbol));
    Ok(rows)
}
