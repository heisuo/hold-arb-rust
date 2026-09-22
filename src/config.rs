use crate::types::*;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    pub accounts: crate::balances::PublicAccounts,
    pub mode: String,
    pub data_dir: PathBuf,
    pub ipc_dir: PathBuf,
    pub predict_credentials: PathBuf,
    pub poly_credentials: PathBuf,
    pub strategy: StrategyConfig,
    pub notifications: NotificationConfig,
    pub collector: CollectorConfig,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyConfig {
    pub version: u64,
    #[serde(default)]
    pub strict_entry_threshold: bool,
    #[serde(default)]
    pub single_shot_exit: bool,
    #[serde(default)]
    pub predict_tp_min_bid: Fixed,
    #[serde(default)]
    pub fill_based_tp: bool,
    /// Temporarily suppress normal take-profit, including recovered holdings.
    /// Emergency exits remain enabled.
    #[serde(default)]
    pub settlement_only: bool,
    /// Keep a single filled entry leg and retry the missing leg at its original ask or better.
    #[serde(default)]
    pub retry_missing_entry: bool,
    pub shares: Fixed,
    pub predict_min_price: Fixed,
    pub max_quote_age_ms: u64,
    pub balance_age_seconds: u64,
    pub entry_cutoff_ms: u64,
    pub max_inflight: usize,
    pub shadow_cash: [Fixed; 2],
    pub tiers: Vec<Tier>,
    pub exit_retry_ms: u64,
    pub max_exit_attempts: u32,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tier {
    #[serde(default = "archive_default")]
    pub enabled: bool,
    pub entry_sum: Fixed,
    pub exit_policy: String,
    pub tp_bid_sum: Option<Fixed>,
    pub predict_yes: Option<PolicyConfig>,
    pub predict_no: Option<PolicyConfig>,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    pub exit_policy: String,
    pub tp_bid_sum: Option<Fixed>,
}
fn policy(s: &str, target: Option<Fixed>) -> Result<ExitPolicy> {
    match s {
        "settlement" => {
            ensure!(target.is_none(), "settlement has no TP target");
            Ok(ExitPolicy::Settlement)
        }
        "take_profit" => {
            let b = target.ok_or_else(|| anyhow::anyhow!("take_profit needs tp_bid_sum"))?;
            ensure!(b.0 > 0 && b.0 < 2 * UNIT, "invalid TP target");
            Ok(ExitPolicy::TakeProfit { bid_sum: b })
        }
        _ => anyhow::bail!("unknown exit policy"),
    }
}
impl Tier {
    pub fn policy(&self, d: Direction) -> Result<ExitPolicy> {
        let p = match d {
            Direction::PredictYes => &self.predict_yes,
            Direction::PredictNo => &self.predict_no,
        };
        match p {
            Some(p) => policy(&p.exit_policy, p.tp_bid_sum),
            None => policy(&self.exit_policy, self.tp_bid_sum),
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorConfig {
    #[serde(default = "archive_default")]
    pub archive_enabled: bool,
    pub ring_capacity: usize,
    pub archive_queue: usize,
    pub rounds_per_archive: usize,
    pub prewarm_seconds: u64,
    pub min_free_bytes: u64,
}
fn archive_default() -> bool {
    true
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NotificationConfig {
    pub enabled: bool,
    #[serde(default = "notification_channel_default")]
    pub channel: String,
    pub token_env: String,
    pub alert_repeat_seconds: u64,
    pub max_attempts: u32,
    pub timeout_seconds: u64,
}
fn notification_channel_default() -> String {
    "wechat".into()
}
impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let c: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        c.validate()?;
        Ok(c)
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.strategy.predict_tp_min_bid.0 < UNIT,
            "invalid Predict TP bid floor"
        );
        ensure!(
            ["app", "wechat"].contains(&self.notifications.channel.as_str()),
            "unsupported notification channel"
        );
        ensure!(
            ["shadow", "replay", "live"].contains(&self.mode.as_str()),
            "unknown mode"
        );
        ensure!(
            self.strategy.shares.0 == FIVE,
            "first version requires exactly five gross shares"
        );
        ensure!(
            self.strategy.predict_min_price.0 == UNIT / 5,
            "Predict floor must be .20"
        );
        ensure!(
            self.strategy.tiers.len() == 10,
            "exactly ten tiers required"
        );
        for (i, t) in self.strategy.tiers.iter().enumerate() {
            ensure!(
                t.entry_sum.0 == 950_000_000 - i as u64 * 50_000_000,
                "tiers must descend .95 through .50"
            );
            t.policy(Direction::PredictYes)?;
            t.policy(Direction::PredictNo)?;
        }
        ensure!(
            (1..=20).contains(&self.strategy.max_inflight),
            "max_inflight must be 1..20"
        );
        ensure!(
            self.collector.ring_capacity.is_power_of_two() && self.collector.ring_capacity >= 64,
            "ring capacity must be power of two >=64"
        );
        ensure!(
            self.collector.rounds_per_archive == 60 && self.collector.prewarm_seconds == 30,
            "collector requires 60 rounds and 30s prewarm"
        );
        ensure!(
            self.strategy.max_quote_age_ms > 0 && self.strategy.max_quote_age_ms <= 10_000,
            "invalid quote age"
        );
        ensure!(
            self.notifications.max_attempts > 0 && self.notifications.max_attempts <= 5,
            "notification attempts 1..5"
        );
        Ok(())
    }
    pub fn namespace(&self) -> PathBuf {
        self.data_dir.join(&self.mode)
    }
}
