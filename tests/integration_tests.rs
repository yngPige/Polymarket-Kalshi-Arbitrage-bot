// Minimal integration tests for Kalshi-only arbitrage components

use prediction_market_arbitrage::types::*;
use prediction_market_arbitrage::position_tracker::*;
use prediction_market_arbitrage::circuit_breaker::*;

#[test]
fn test_kalshi_only_arb_detection() {
    let state = AtomicMarketState::new(0);
    state.kalshi.store(44, 44, 1000, 1000);
    let mask = state.check_arbs(100);
    assert_eq!(mask, 1);
}

#[test]
fn test_position_tracker_records_fill() {
    let mut tracker = PositionTracker::new();
    tracker.record_fill(&FillRecord::new(
        "TEST-MARKET",
        "Test Market",
        "kalshi",
        "yes",
        10.0,
        0.50,
        0.10,
        "order123",
    ));

    let summary = tracker.summary();
    assert_eq!(summary.open_positions, 1);
    assert!(summary.total_cost_basis > 0.0);
}

fn test_config() -> CircuitBreakerConfig {
    CircuitBreakerConfig {
        max_position_per_market: 50,
        max_total_position: 200,
        max_daily_loss: 25.0,
        max_consecutive_errors: 3,
        cooldown_secs: 60,
        enabled: true,
    }
}

#[tokio::test]
async fn test_circuit_breaker_allows_within_limits() {
    let cb = CircuitBreaker::new(test_config());
    let result = cb.can_execute("market1", 10).await;
    assert!(result.is_ok());
}
