//! Core type definitions and data structures for the Kalshi-only arbitrage system.

use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use rustc_hash::FxHashMap;

// === Market Types ===

/// Market category
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MarketType {
    /// Moneyline/outright winner market
    Moneyline,
    /// Point spread market
    Spread,
    /// Total/over-under market
    Total,
    /// Both teams to score market
    Btts,
}

impl std::fmt::Display for MarketType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MarketType::Moneyline => write!(f, "moneyline"),
            MarketType::Spread => write!(f, "spread"),
            MarketType::Total => write!(f, "total"),
            MarketType::Btts => write!(f, "btts"),
        }
    }
}

/// Metadata for a Kalshi market
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketPair {
    /// Unique identifier for this market
    pub pair_id: Arc<str>,
    /// Sports league identifier (e.g., "epl", "nba")
    pub league: Arc<str>,
    /// Type of market (moneyline, spread, total, etc.)
    pub market_type: MarketType,
    /// Human-readable market description
    pub description: Arc<str>,
    /// Kalshi event ticker identifier
    pub kalshi_event_ticker: Arc<str>,
    /// Kalshi market ticker identifier
    pub kalshi_market_ticker: Arc<str>,
    /// Line value for spread/total markets (if applicable)
    pub line_value: Option<f64>,
    /// Team suffix for team-specific markets
    pub team_suffix: Option<Arc<str>>,
}

/// Price representation in cents (1-99 for $0.01-$0.99), 0 indicates no price available
pub type PriceCents = u16;

/// Size representation in cents (dollar amount × 100)
pub type SizeCents = u16;

/// Maximum number of concurrently tracked markets
pub const MAX_MARKETS: usize = 1024;

/// Sentinel value indicating no price is currently available
pub const NO_PRICE: PriceCents = 0;

/// Pack orderbook state into a single u64 for atomic operations.
/// Bit layout: [yes_ask:16][no_ask:16][yes_size:16][no_size:16]
#[inline(always)]
pub fn pack_orderbook(yes_ask: PriceCents, no_ask: PriceCents, yes_size: SizeCents, no_size: SizeCents) -> u64 {
    ((yes_ask as u64) << 48) | ((no_ask as u64) << 32) | ((yes_size as u64) << 16) | (no_size as u64)
}

/// Unpack a u64 orderbook representation back into its component values
#[inline(always)]
pub fn unpack_orderbook(packed: u64) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
    let yes_ask = ((packed >> 48) & 0xFFFF) as PriceCents;
    let no_ask = ((packed >> 32) & 0xFFFF) as PriceCents;
    let yes_size = ((packed >> 16) & 0xFFFF) as SizeCents;
    let no_size = (packed & 0xFFFF) as SizeCents;
    (yes_ask, no_ask, yes_size, no_size)
}

/// Lock-free orderbook state for Kalshi
#[repr(align(64))]
pub struct AtomicOrderbook {
    /// Packed orderbook state: [yes_ask:16][no_ask:16][yes_size:16][no_size:16]
    packed: AtomicU64,
}

impl AtomicOrderbook {
    pub const fn new() -> Self {
        Self { packed: AtomicU64::new(0) }
    }

    /// Load current state
    #[inline(always)]
    pub fn load(&self) -> (PriceCents, PriceCents, SizeCents, SizeCents) {
        unpack_orderbook(self.packed.load(Ordering::Acquire))
    }

    /// Store new state
    #[inline(always)]
    pub fn store(&self, yes_ask: PriceCents, no_ask: PriceCents, yes_size: SizeCents, no_size: SizeCents) {
        self.packed.store(pack_orderbook(yes_ask, no_ask, yes_size, no_size), Ordering::Release);
    }

    /// Update YES side only
    #[inline(always)]
    pub fn update_yes(&self, yes_ask: PriceCents, yes_size: SizeCents) {
        let mut current = self.packed.load(Ordering::Acquire);
        loop {
            let (_, no_ask, _, no_size) = unpack_orderbook(current);
            let new = pack_orderbook(yes_ask, no_ask, yes_size, no_size);
            match self.packed.compare_exchange_weak(current, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }

    /// Update NO side only
    #[inline(always)]
    pub fn update_no(&self, no_ask: PriceCents, no_size: SizeCents) {
        let mut current = self.packed.load(Ordering::Acquire);
        loop {
            let (yes_ask, _, yes_size, _) = unpack_orderbook(current);
            let new = pack_orderbook(yes_ask, no_ask, yes_size, no_size);
            match self.packed.compare_exchange_weak(current, new, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => break,
                Err(c) => current = c,
            }
        }
    }
}

impl Default for AtomicOrderbook {
    fn default() -> Self {
        Self::new()
    }
}

/// Complete market state tracking Kalshi orderbook for a single market
pub struct AtomicMarketState {
    /// Kalshi platform orderbook state
    pub kalshi: AtomicOrderbook,
    /// Market metadata (immutable after discovery phase)
    pub pair: Option<Arc<MarketPair>>,
    /// Unique market identifier for O(1) lookups
    pub market_id: u16,
}

impl AtomicMarketState {
    pub fn new(market_id: u16) -> Self {
        Self {
            kalshi: AtomicOrderbook::new(),
            pair: None,
            market_id,
        }
    }

    /// Check for Kalshi-only arbitrage (YES ask + NO ask + fees < threshold)
    #[inline(always)]
    pub fn check_arbs(&self, threshold_cents: PriceCents) -> u8 {
        let (k_yes, k_no, _, _) = self.kalshi.load();
        if k_yes == NO_PRICE || k_no == NO_PRICE {
            return 0;
        }

        let k_yes_fee = KALSHI_FEE_TABLE[k_yes as usize];
        let k_no_fee = KALSHI_FEE_TABLE[k_no as usize];
        let total_cost = k_yes + k_yes_fee + k_no + k_no_fee;
        if total_cost < threshold_cents { 1 } else { 0 }
    }
}

/// Precomputed Kalshi trading fee lookup table (101 entries for prices 0-100 cents).
/// Fee formula: ceil(0.07 × P × (1-P)) in cents, where P is price in cents.
static KALSHI_FEE_TABLE: [u16; 101] = {
    let mut table = [0u16; 101];
    let mut p = 1u32;
    while p < 100 {
        // fee = ceil(7 × p × (100-p) / 10000)
        let numerator = 7 * p * (100 - p) + 9999;
        table[p as usize] = (numerator / 10000) as u16;
        p += 1;
    }
    table
};

/// Calculate Kalshi trading fee in cents for a single contract at the given price.
#[inline(always)]
pub fn kalshi_fee_cents(price_cents: PriceCents) -> PriceCents {
    if price_cents > 100 {
        return 0;
    }
    KALSHI_FEE_TABLE[price_cents as usize]
}

/// Convert f64 price (0.01-0.99) to PriceCents (1-99)
#[inline(always)]
pub fn price_to_cents(price: f64) -> PriceCents {
    ((price * 100.0).round() as PriceCents).clamp(0, 99)
}

/// Convert PriceCents back to f64
#[inline(always)]
pub fn cents_to_price(cents: PriceCents) -> f64 {
    cents as f64 / 100.0
}

/// Arbitrage opportunity type (Kalshi only)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArbType {
    /// Same-platform: Buy Kalshi YES + Kalshi NO
    KalshiOnly,
}

/// High-priority execution request for an arbitrage opportunity
#[derive(Debug, Clone, Copy)]
pub struct FastExecutionRequest {
    /// Market identifier (index into GlobalState.markets array)
    pub market_id: u16,
    /// YES outcome ask price in cents
    pub yes_price: PriceCents,
    /// NO outcome ask price in cents
    pub no_price: PriceCents,
    /// YES outcome available size in cents
    pub yes_size: SizeCents,
    /// NO outcome available size in cents
    pub no_size: SizeCents,
    /// Arbitrage type (determines execution strategy)
    pub arb_type: ArbType,
    /// Detection timestamp in nanoseconds since system start
    pub detected_ns: u64,
}

impl FastExecutionRequest {
    #[inline(always)]
    pub fn profit_cents(&self) -> i16 {
        100 - (self.yes_price as i16 + self.no_price as i16 + self.estimated_fee_cents() as i16)
    }

    #[inline(always)]
    pub fn estimated_fee_cents(&self) -> PriceCents {
        kalshi_fee_cents(self.yes_price) + kalshi_fee_cents(self.no_price)
    }
}

/// Global market state manager
pub struct GlobalState {
    /// Market states indexed by market_id for O(1) access
    pub markets: Vec<AtomicMarketState>,
    /// Next available market identifier (monotonically increasing)
    next_market_id: u16,
    /// O(1) lookup map: pre-hashed Kalshi ticker → market_id
    pub kalshi_to_id: FxHashMap<u64, u16>,
}

impl GlobalState {
    pub fn new() -> Self {
        // Allocate market slots
        let markets: Vec<AtomicMarketState> = (0..MAX_MARKETS)
            .map(|i| AtomicMarketState::new(i as u16))
            .collect();

        Self {
            markets,
            next_market_id: 0,
            kalshi_to_id: FxHashMap::default(),
        }
    }

    /// Add a market, returns market_id
    pub fn add_pair(&mut self, pair: MarketPair) -> Option<u16> {
        if self.next_market_id as usize >= MAX_MARKETS {
            return None;
        }

        let market_id = self.next_market_id;
        self.next_market_id += 1;

        // Pre-compute hashes
        let kalshi_hash = fxhash_str(&pair.kalshi_market_ticker);

        // Update lookup maps
        self.kalshi_to_id.insert(kalshi_hash, market_id);

        // Store pair
        self.markets[market_id as usize].pair = Some(Arc::new(pair));

        Some(market_id)
    }

    /// Get market by Kalshi ticker hash (O(1))
    #[inline(always)]
    pub fn get_by_kalshi_hash(&self, hash: u64) -> Option<&AtomicMarketState> {
        let id = *self.kalshi_to_id.get(&hash)?;
        Some(&self.markets[id as usize])
    }

    /// Get market_id by Kalshi ticker hash
    #[inline(always)]
    pub fn id_by_kalshi_hash(&self, hash: u64) -> Option<u16> {
        self.kalshi_to_id.get(&hash).copied()
    }

    /// Get market by ID
    #[inline(always)]
    pub fn get_by_id(&self, id: u16) -> Option<&AtomicMarketState> {
        if (id as usize) < self.markets.len() {
            Some(&self.markets[id as usize])
        } else {
            None
        }
    }

    pub fn market_count(&self) -> usize {
        self.next_market_id as usize
    }
}

impl Default for GlobalState {
    fn default() -> Self {
        Self::new()
    }
}

/// Fast string hashing function using FxHash for O(1) lookups
#[inline(always)]
pub fn fxhash_str(s: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = rustc_hash::FxHasher::default();
    s.hash(&mut hasher);
    hasher.finish()
}

// === Kalshi API Types ===

#[derive(Debug, Deserialize)]
pub struct KalshiEventsResponse {
    pub events: Vec<KalshiEvent>,
    #[serde(default)]
    #[allow(dead_code)]
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct KalshiEvent {
    pub event_ticker: String,
    pub title: String,
    #[serde(default)]
    #[allow(dead_code)]
    pub sub_title: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct KalshiMarketsResponse {
    pub markets: Vec<KalshiMarket>,
}

#[derive(Debug, Deserialize, Clone)]
#[allow(dead_code)]
pub struct KalshiMarket {
    pub ticker: String,
    pub title: String,
    pub yes_ask: Option<i64>,
    pub yes_bid: Option<i64>,
    pub no_ask: Option<i64>,
    pub no_bid: Option<i64>,
    #[serde(default)]
    pub yes_sub_title: Option<String>,
    #[serde(default)]
    pub floor_strike: Option<f64>,
    pub volume: Option<i64>,
    pub liquidity: Option<i64>,
}

// === Discovery Result ===

#[derive(Debug, Default)]
pub struct DiscoveryResult {
    pub pairs: Vec<MarketPair>,
    pub kalshi_events_found: usize,
    pub errors: Vec<String>,
}

// =============================================================================
// TESTS
// =============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_price_conversions() {
        assert_eq!(price_to_cents(0.505), 51);
        assert_eq!(price_to_cents(1.2), 99);
        assert!((cents_to_price(50) - 0.50).abs() < 1e-6);
    }

    #[test]
    fn test_atomic_orderbook_store_and_update() {
        let book = AtomicOrderbook::new();
        book.store(40, 60, 100, 200);
        let (y, n, ys, ns) = book.load();
        assert_eq!((y, n, ys, ns), (40, 60, 100, 200));

        book.update_yes(42, 150);
        book.update_no(58, 175);
        let (y, n, ys, ns) = book.load();
        assert_eq!((y, ys), (42, 150));
        assert_eq!((n, ns), (58, 175));
    }

    #[test]
    fn test_kalshi_fee_cents() {
        assert_eq!(kalshi_fee_cents(50), 2);
        assert_eq!(kalshi_fee_cents(10), 1);
        assert_eq!(kalshi_fee_cents(0), 0);
    }

    #[test]
    fn test_check_arbs_kalshi_only() {
        let market = AtomicMarketState::new(0);
        market.kalshi.store(44, 44, 1000, 1000);
        assert_eq!(market.check_arbs(100), 1);
    }

    #[test]
    fn test_global_state_add_and_lookup() {
        let mut state = GlobalState::new();
        let pair = MarketPair {
            pair_id: "001".into(),
            league: "epl".into(),
            market_type: MarketType::Moneyline,
            description: "Test Market".into(),
            kalshi_event_ticker: "KXEPLGAME-001".into(),
            kalshi_market_ticker: "KXEPLGAME-001-YES".into(),
            line_value: None,
            team_suffix: None,
        };
        let ticker = pair.kalshi_market_ticker.clone();
        let id = state.add_pair(pair).unwrap();
        let hash = fxhash_str(&ticker);
        assert_eq!(state.id_by_kalshi_hash(hash), Some(id));
    }

    #[test]
    fn test_execution_request_profit_cents_kalshi_only() {
        let req = FastExecutionRequest {
            market_id: 0,
            yes_price: 40,
            no_price: 40,
            yes_size: 1000,
            no_size: 1000,
            arb_type: ArbType::KalshiOnly,
            detected_ns: 0,
        };
        assert_eq!(req.profit_cents(), 16);
    }

    #[test]
    fn test_discovery_result_default() {
        let result = DiscoveryResult::default();
        assert_eq!(result.pairs.len(), 0);
        assert_eq!(result.kalshi_events_found, 0);
        assert!(result.errors.is_empty());
    }
}
