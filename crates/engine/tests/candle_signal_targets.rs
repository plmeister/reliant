//! Regression tests for the `CandleSignal` target-level (S/R) guard.
//!
//! The guard must only reject a target when a support/resistance level is
//! actually known *and* lies ahead of entry. When no level box is wired the
//! context has no `support`/`resistance`, and previously the code defaulted
//! both to the entry close, which made every target fail its check and
//! silently produced zero trades.

use reliant_datamodel::{Event, Symbol, Timeframe};
use reliant_engine::{CandleSignal, MarketContext, Node};

fn swing_event(symbol: &Symbol, timeframe: &Timeframe, close: f64) -> Event {
    Event::SwingPivotEvent {
        symbol: symbol.clone(),
        timeframe: timeframe.clone(),
        name: "swing".to_string(),
        index: 0,
        timestamp: 0,
        kind: -1, // swing low -> long when direction == 0
        price: close,
        atr: 1.0,
        open: close,
        high: close,
        low: close,
        close,
    }
}

fn signal_node() -> CandleSignal {
    // when=true, auto direction, swing trigger; stop 1 ATR, target 2 ATR.
    CandleSignal::with_params(
        "sig", "true", 0, 1.0, 2.0, 15, "ema", "atr", "swing", "swing",
    )
}

fn emitted_signal(node: &mut CandleSignal, ctx: &mut MarketContext, event: &Event) -> bool {
    node.on_event("enrichment", event, ctx)
        .iter()
        .any(|(topic, e)| topic == "signal" && matches!(e, Event::SetupSignal { .. }))
}

#[test]
fn emits_signal_when_no_level_box_is_wired() {
    let symbol = Symbol("AUDJPY".into());
    let timeframe = Timeframe::D1;
    let mut node = signal_node();
    let mut ctx = MarketContext::new();
    ctx.get_or_create(symbol.clone(), timeframe.clone())
        .indicators
        .insert("ema".into(), 100.0);

    assert!(
        emitted_signal(
            &mut node,
            &mut ctx,
            &swing_event(&symbol, &timeframe, 100.0)
        ),
        "no known S/R must not veto the target"
    );
}

#[test]
fn rejects_target_that_would_cross_resistance_ahead() {
    let symbol = Symbol("AUDJPY".into());
    let timeframe = Timeframe::D1;
    let mut node = signal_node();
    let mut ctx = MarketContext::new();
    let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
    c.indicators.insert("ema".into(), 100.0);
    // Entry 100, target 102 (2 ATR). Resistance 101.5 sits ahead but the
    // margin (0.5 ATR) demands the target stays below 101.0 -> reject.
    c.indicators.insert("resistance".into(), 101.5);

    assert!(
        !emitted_signal(
            &mut node,
            &mut ctx,
            &swing_event(&symbol, &timeframe, 100.0)
        ),
        "target crossing a known resistance must be rejected"
    );
}

#[test]
fn ignores_resistance_behind_entry() {
    let symbol = Symbol("AUDJPY".into());
    let timeframe = Timeframe::D1;
    let mut node = signal_node();
    let mut ctx = MarketContext::new();
    let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
    c.indicators.insert("ema".into(), 100.0);
    // Resistance below entry has already been broken and must not veto.
    c.indicators.insert("resistance".into(), 99.0);

    assert!(
        emitted_signal(
            &mut node,
            &mut ctx,
            &swing_event(&symbol, &timeframe, 100.0)
        ),
        "a level behind entry must not veto the target"
    );
}
