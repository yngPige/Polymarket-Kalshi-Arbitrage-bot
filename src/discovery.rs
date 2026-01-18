//! Market discovery for Kalshi-only trading.

use anyhow::Result;
use std::sync::Arc;
use tracing::info;

use crate::config::{LeagueConfig, get_league_configs, get_league_config};
use crate::kalshi::KalshiApiClient;
use crate::types::{MarketPair, MarketType, DiscoveryResult, KalshiMarket, KalshiEvent};

/// Market discovery client for Kalshi
pub struct DiscoveryClient {
    kalshi: Arc<KalshiApiClient>,
}

impl DiscoveryClient {
    pub fn new(kalshi: KalshiApiClient) -> Self {
        Self {
            kalshi: Arc::new(kalshi),
        }
    }

    /// Discover all markets (per league) and return matched metadata
    pub async fn discover_all(&self, leagues: &[&str]) -> DiscoveryResult {
        let configs: Vec<_> = if leagues.is_empty() {
            get_league_configs()
        } else {
            leagues.iter()
                .filter_map(|l| get_league_config(l))
                .collect()
        };

        let mut result = DiscoveryResult::default();

        for config in configs {
            let league_result = self.discover_league(&config).await;
            match league_result {
                Ok(mut partial) => {
                    result.kalshi_events_found += partial.kalshi_events_found;
                    result.pairs.append(&mut partial.pairs);
                    result.errors.append(&mut partial.errors);
                }
                Err(e) => {
                    result.errors.push(format!("{} discovery failed: {}", config.league_code, e));
                }
            }
        }

        result
    }

    /// Force full discovery (alias for discover_all in Kalshi-only mode)
    pub async fn discover_all_force(&self, leagues: &[&str]) -> DiscoveryResult {
        self.discover_all(leagues).await
    }

    async fn discover_league(&self, config: &LeagueConfig) -> Result<DiscoveryResult> {
        info!("🔍 Discovering {} markets...", config.league_code);

        let market_types = [MarketType::Moneyline, MarketType::Spread, MarketType::Total, MarketType::Btts];

        let mut result = DiscoveryResult::default();

        for market_type in market_types {
            if let Some(series) = self.get_series_for_type(config, market_type) {
                match self.discover_series(config, series, market_type).await {
                    Ok(mut pairs) => {
                        result.kalshi_events_found += pairs.len();
                        result.pairs.append(&mut pairs);
                    }
                    Err(e) => {
                        result.errors.push(format!("{} {}: {}", config.league_code, market_type, e));
                    }
                }
            }
        }

        Ok(result)
    }

    fn get_series_for_type(&self, config: &LeagueConfig, market_type: MarketType) -> Option<&'static str> {
        match market_type {
            MarketType::Moneyline => Some(config.kalshi_series_game),
            MarketType::Spread => config.kalshi_series_spread,
            MarketType::Total => config.kalshi_series_total,
            MarketType::Btts => config.kalshi_series_btts,
        }
    }

    async fn discover_series(
        &self,
        config: &LeagueConfig,
        series: &str,
        market_type: MarketType,
    ) -> Result<Vec<MarketPair>> {
        let events = self.kalshi.get_events(series, 50).await?;
        let mut pairs = Vec::new();

        for event in events {
            let markets = self.kalshi.get_markets(&event.event_ticker).await?;
            pairs.extend(self.build_pairs(config, &event, &markets, market_type));
        }

        Ok(pairs)
    }

    fn build_pairs(
        &self,
        config: &LeagueConfig,
        event: &KalshiEvent,
        markets: &[KalshiMarket],
        market_type: MarketType,
    ) -> Vec<MarketPair> {
        markets
            .iter()
            .map(|market| MarketPair {
                pair_id: Arc::from(market.ticker.as_str()),
                league: Arc::from(config.league_code),
                market_type,
                description: Arc::from(format!("{} - {}", event.title, market.title)),
                kalshi_event_ticker: Arc::from(event.event_ticker.as_str()),
                kalshi_market_ticker: Arc::from(market.ticker.as_str()),
                line_value: market.floor_strike,
                team_suffix: None,
            })
            .collect()
    }
}
