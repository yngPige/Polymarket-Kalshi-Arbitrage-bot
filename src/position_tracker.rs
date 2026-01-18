//! Position tracking for Kalshi-only execution.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::info;

const POSITION_FILE: &str = "positions.json";

/// A single position leg on Kalshi
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PositionLeg {
    /// Number of contracts held
    pub contracts: f64,
    /// Total cost paid (in dollars)
    pub cost_basis: f64,
    /// Average price per contract
    pub avg_price: f64,
}

impl PositionLeg {
    pub fn add(&mut self, contracts: f64, price: f64) {
        let new_cost = contracts * price;
        self.cost_basis += new_cost;
        self.contracts += contracts;
        if self.contracts > 0.0 {
            self.avg_price = self.cost_basis / self.contracts;
        }
    }
}

/// A paired position (YES/NO on Kalshi)
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ArbPosition {
    /// Market identifier (Kalshi ticker)
    pub market_id: String,
    /// Description for logging
    pub description: String,
    /// Kalshi YES position
    pub kalshi_yes: PositionLeg,
    /// Kalshi NO position
    pub kalshi_no: PositionLeg,
    /// Total fees paid
    pub total_fees: f64,
    /// Timestamp when position was opened
    pub opened_at: String,
    /// Status: "open", "closed", "resolved"
    pub status: String,
    /// Realized P&L (set when position closes/resolves)
    pub realized_pnl: Option<f64>,
}

impl ArbPosition {
    pub fn new(market_id: &str, description: &str) -> Self {
        Self {
            market_id: market_id.to_string(),
            description: description.to_string(),
            status: "open".to_string(),
            opened_at: chrono::Utc::now().to_rfc3339(),
            ..Default::default()
        }
    }
}

/// Summary of all positions
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PositionSummary {
    /// Total cost basis across all open positions
    pub total_cost_basis: f64,
    /// Total realized P&L from closed/resolved positions
    pub realized_pnl: f64,
    /// Number of open positions
    pub open_positions: usize,
}

/// Position tracker with persistence
#[derive(Debug, Serialize, Deserialize)]
pub struct PositionTracker {
    /// All positions keyed by market_id
    positions: HashMap<String, ArbPosition>,
    /// Daily realized P&L
    pub daily_realized_pnl: f64,
    /// Daily trading date (for reset)
    pub trading_date: String,
    /// Cumulative all-time P&L
    pub all_time_pnl: f64,
}

impl PositionTracker {
    pub fn new() -> Self {
        Self {
            positions: HashMap::new(),
            daily_realized_pnl: 0.0,
            trading_date: chrono::Utc::now().format("%Y-%m-%d").to_string(),
            all_time_pnl: 0.0,
        }
    }

    /// Record a fill in the tracker
    pub fn record_fill(&mut self, fill: &FillRecord) {
        let pos = self.positions.entry(fill.market_id.clone())
            .or_insert_with(|| ArbPosition::new(&fill.market_id, &fill.description));

        match fill.side.as_str() {
            "yes" => pos.kalshi_yes.add(fill.contracts, fill.price),
            "no" => pos.kalshi_no.add(fill.contracts, fill.price),
            _ => {}
        }

        pos.total_fees += fill.fee;
    }

    /// Load positions from disk
    pub fn load() -> Self {
        if Path::new(POSITION_FILE).exists() {
            if let Ok(data) = std::fs::read_to_string(POSITION_FILE) {
                if let Ok(tracker) = serde_json::from_str::<PositionTracker>(&data) {
                    return tracker;
                }
            }
        }
        Self::new()
    }

    /// Save positions to disk
    pub fn save(&self) -> Result<()> {
        let data = serde_json::to_string_pretty(self)?;
        std::fs::write(POSITION_FILE, data)?;
        Ok(())
    }

    /// Get a lightweight summary
    pub fn summary(&self) -> PositionSummary {
        let mut summary = PositionSummary::default();
        for position in self.positions.values() {
            summary.total_cost_basis += position.kalshi_yes.cost_basis + position.kalshi_no.cost_basis + position.total_fees;
        }
        summary.open_positions = self.positions.len();
        summary.realized_pnl = self.all_time_pnl;
        summary
    }
}

/// Fill record sent from execution engine
#[derive(Debug, Clone)]
pub struct FillRecord {
    pub market_id: String,
    pub description: String,
    pub platform: String,
    pub side: String,
    pub contracts: f64,
    pub price: f64,
    pub fee: f64,
    pub order_id: String,
}

impl FillRecord {
    pub fn new(
        market_id: &str,
        description: &str,
        platform: &str,
        side: &str,
        contracts: f64,
        price: f64,
        fee: f64,
        order_id: &str,
    ) -> Self {
        Self {
            market_id: market_id.to_string(),
            description: description.to_string(),
            platform: platform.to_string(),
            side: side.to_string(),
            contracts,
            price,
            fee,
            order_id: order_id.to_string(),
        }
    }
}

/// Position channel type alias
pub type PositionChannel = mpsc::Sender<FillRecord>;

/// Create bounded position channel
pub fn create_position_channel() -> (PositionChannel, mpsc::Receiver<FillRecord>) {
    mpsc::channel(1024)
}

/// Async writer loop to update tracker from fills
pub async fn position_writer_loop(
    mut rx: mpsc::Receiver<FillRecord>,
    tracker: Arc<RwLock<PositionTracker>>,
) {
    while let Some(fill) = rx.recv().await {
        let mut guard = tracker.write().await;
        guard.record_fill(&fill);
        if let Err(e) = guard.save() {
            tracing::warn!("Failed to persist positions: {}", e);
        }
    }
    info!("[POSITION] writer loop terminated");
}
