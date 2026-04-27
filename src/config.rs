use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::Deserialize;

const DEFAULT_BTC_CMC_ID: u64 = 1;

/// Переопределение для нетривиальных контрактов: сколько «целевых» BTC в одном токене (1.0 = пег 1:1).
#[derive(Debug, Clone, Deserialize)]
pub struct InstrumentOverride {
    pub cmc_id: u64,
    pub expected_btc_per_token: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct FileConfig {
    /// Ключ Pro API. Можно не указывать, если задан `CMC_API_KEY` в окружении.
    pub cmc_api_key: Option<String>,
    /// ID категории CMC, см. `GET /v1/cryptocurrency/categories` (пример: категория «Wrapped» / BTC-деривативы).
    pub cmc_category_id: Option<String>,
    /// Доп. тикеры (CMC), которые не попали в категорию.
    #[serde(default)]
    pub extra_symbols: Vec<String>,
    /// Доп. монеты по slug страницы CMC (`/currencies/<slug>`) — надёжнее при дублях тикера.
    #[serde(default)]
    pub extra_slugs: Vec<String>,
    /// Исключить CMC id из мониторинга (по умолчанию: сам BTC = 1).
    pub exclude_cmc_ids: Option<Vec<u64>>,
    /// Порог |дельта| % для алерта (сравнение с 1:1 пегу или с `expected_btc_per_token`).
    pub alert_delta_threshold_percent: f64,
    pub poll_interval_secs: u64,
    /// Токен @BotFather. Можно задать через `TELEGRAM_BOT_TOKEN`.
    pub telegram_bot_token: Option<String>,
    /// Куда слать оповещения. Если `None` — уведомления о пороге не отправляются, только /таблица.
    pub telegram_alert_chat_id: Option<i64>,
    pub btc_cmc_id: Option<u64>,
    pub overrides: Option<Vec<InstrumentOverride>>,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub cmc_api_key: String,
    pub cmc_category_id: Option<String>,
    pub extra_symbols: Vec<String>,
    pub extra_slugs: Vec<String>,
    pub exclude_cmc_ids: Vec<u64>,
    pub alert_delta_threshold_percent: f64,
    pub poll_interval_secs: u64,
    pub telegram_bot_token: String,
    pub telegram_alert_chat_id: Option<i64>,
    pub btc_cmc_id: u64,
    pub overrides: Vec<InstrumentOverride>,
}

impl FileConfig {
    pub fn into_resolved(self) -> Result<Config> {
        let cmc_api_key = std::env::var("CMC_API_KEY")
            .ok()
            .or(self.cmc_api_key)
            .filter(|s| !s.is_empty())
            .context("нужен CMC API key: поле cmc_api_key в конфиге или CMC_API_KEY")?;

        let telegram_bot_token = std::env::var("TELEGRAM_BOT_TOKEN")
            .ok()
            .or(self.telegram_bot_token)
            .filter(|s| !s.is_empty())
            .context("нужен telegram_bot_token в конфиге или TELEGRAM_BOT_TOKEN")?;

        if self.cmc_category_id.is_none()
            && self.extra_symbols.is_empty()
            && self.extra_slugs.is_empty()
        {
            bail!("укажите cmc_category_id и/или extra_symbols и/или extra_slugs (хотя бы одно непусто)");
        }

        let mut exclude = self.exclude_cmc_ids.unwrap_or_default();
        let bid = self.btc_cmc_id.unwrap_or(DEFAULT_BTC_CMC_ID);
        if !exclude.contains(&bid) {
            exclude.push(bid);
        }

        Ok(Config {
            cmc_api_key,
            cmc_category_id: self.cmc_category_id,
            extra_symbols: self.extra_symbols,
            extra_slugs: self.extra_slugs,
            exclude_cmc_ids: exclude,
            alert_delta_threshold_percent: self.alert_delta_threshold_percent,
            poll_interval_secs: self.poll_interval_secs.max(30),
            telegram_bot_token,
            telegram_alert_chat_id: self.telegram_alert_chat_id,
            btc_cmc_id: self.btc_cmc_id.unwrap_or(DEFAULT_BTC_CMC_ID),
            overrides: self.overrides.unwrap_or_default(),
        })
    }
}

impl Config {
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let p = path.as_ref();
        let text = std::fs::read_to_string(p)
            .with_context(|| format!("чтение {}", p.display()))?;
        let file: FileConfig = toml::from_str(&text).context("парсинг TOML")?;
        file.into_resolved()
    }
}

impl InstrumentOverride {
    pub fn find(overrides: &[InstrumentOverride], cmc_id: u64) -> Option<&Self> {
        overrides.iter().find(|o| o.cmc_id == cmc_id)
    }
}
