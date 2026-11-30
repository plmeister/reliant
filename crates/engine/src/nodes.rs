use crate::expr;
use crate::expr::Expr;
use crate::graph::Node;
use crate::context::MarketContext;
use reliant_datamodel::{Candle, Event, Symbol, Timeframe};
use reliant_indicators::{Atr, Ema, Indicator, SwingDetector, SwingPivot};

pub struct CandleSource {
    pub id: String,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub candles: Vec<Candle>,
    emitted: bool,
}

impl CandleSource {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe, candles: Vec<Candle>) -> Self {
        Self { id: id.to_string(), symbol, timeframe, candles, emitted: false }
    }
}

impl Node for CandleSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["control"]
    }

    fn on_event(&mut self, _topic: &str, event: &Event, _ctx: &mut MarketContext) -> Vec<(String, Event)> {
        match event {
            Event::Start => {
                if self.emitted {
                    return Vec::new();
                }
                self.emitted = true;
                self.candles
                    .iter()
                    .map(|c| ("ingress".to_string(), Event::CandleClosed {
                        symbol: self.symbol.clone(),
                        timeframe: self.timeframe.clone(),
                        candle: c.clone(),
                    }))
                    .collect()
            }
            _ => Vec::new(),
        }
    }
}

pub struct AtrNode {
    pub id: String,
    /// Processor / fact key inside the market context. Defaults to `atr14`
    /// (legacy), set from the DSL box name by the builder.
    pub key: String,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub period: usize,
}

impl AtrNode {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe, period: usize) -> Self {
        Self::with_key(id, "atr14", symbol, timeframe, period)
    }

    pub fn with_key(
        id: &str,
        key: &str,
        symbol: Symbol,
        timeframe: Timeframe,
        period: usize,
    ) -> Self {
        Self { id: id.to_string(), key: key.to_string(), symbol, timeframe, period }
    }
}

impl Node for AtrNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["ingress"]
    }

    fn init_context(&self, ctx: &mut MarketContext) {
        let c = ctx.get_or_create(self.symbol.clone(), self.timeframe.clone());
        if !c.processors.contains_key(&self.key) {
            c.register(Box::new(Atr::new(&self.key, self.period)));
        }
    }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::CandleClosed { symbol, timeframe, candle } = event {
            if symbol != &self.symbol || timeframe != &self.timeframe {
                return Vec::new();
            }
            let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
            if !c.processors.contains_key(&self.key) {
                c.register(Box::new(Atr::new(&self.key, self.period)));
            }
            if let Some(p) = c.processors.get_mut(&self.key) { p.apply(candle); }
            if let Some(proc) = c.processors.get(&self.key) {
                if let Some(atr) = proc.as_any().downcast_ref::<Atr>() {
                    if let Some(v) = atr.value() {
                        c.indicators.insert(self.key.clone(), v);
                        return vec![("enrichment".to_string(), Event::IndicatorUpdated { symbol: symbol.clone(), timeframe: timeframe.clone(), name: self.key.clone(), value: v })];
                    }
                }
            }
        }
        Vec::new()
    }
}

pub struct EmaNode {
    pub id: String,
    /// Processor / fact key inside the market context. Defaults to `ema20`
    /// (legacy), set from the DSL box name by the builder.
    pub key: String,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub period: usize,
}

impl EmaNode {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe, period: usize) -> Self {
        Self::with_key(id, "ema20", symbol, timeframe, period)
    }

    pub fn with_key(
        id: &str,
        key: &str,
        symbol: Symbol,
        timeframe: Timeframe,
        period: usize,
    ) -> Self {
        Self { id: id.to_string(), key: key.to_string(), symbol, timeframe, period }
    }
}

impl Node for EmaNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["ingress"]
    }

    fn init_context(&self, ctx: &mut MarketContext) {
        let c = ctx.get_or_create(self.symbol.clone(), self.timeframe.clone());
        if !c.processors.contains_key(&self.key) {
            c.register(Box::new(Ema::new(&self.key, self.period)));
        }
    }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::CandleClosed { symbol, timeframe, candle } = event {
            if symbol != &self.symbol || timeframe != &self.timeframe {
                return Vec::new();
            }
            let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
            if !c.processors.contains_key(&self.key) {
                c.register(Box::new(Ema::new(&self.key, self.period)));
            }
            if let Some(p) = c.processors.get_mut(&self.key) { p.apply(candle); }
            if let Some(proc) = c.processors.get(&self.key) {
                if let Some(ema) = proc.as_any().downcast_ref::<Ema>() {
                    if let Some(v) = ema.value() {
                        c.indicators.insert(self.key.clone(), v);
                        return vec![("enrichment".to_string(), Event::IndicatorUpdated { symbol: symbol.clone(), timeframe: timeframe.clone(), name: self.key.clone(), value: v })];
                    }
                }
            }
        }
        Vec::new()
    }
}

pub struct SwingNode {
    pub id: String,
    /// Processor / fact key inside the market context. Defaults to `swing`
    /// (legacy), set from the DSL box name by the builder.
    pub key: String,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub k: f64,
    pub lookback: usize,
}

impl SwingNode {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe, k: f64, lookback: usize) -> Self {
        Self::with_key(id, "swing", symbol, timeframe, k, lookback)
    }

    pub fn with_key(
        id: &str,
        key: &str,
        symbol: Symbol,
        timeframe: Timeframe,
        k: f64,
        lookback: usize,
    ) -> Self {
        Self {
            id: id.to_string(),
            key: key.to_string(),
            symbol,
            timeframe,
            k,
            lookback,
        }
    }
}

impl Node for SwingNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["ingress"]
    }

    fn init_context(&self, ctx: &mut MarketContext) {
        let c = ctx.get_or_create(self.symbol.clone(), self.timeframe.clone());
        if !c.processors.contains_key(&self.key) {
            c.register(Box::new(SwingDetector::new(&self.key, self.k, self.lookback)));
        }
    }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::CandleClosed { symbol, timeframe, candle } = event {
            if symbol != &self.symbol || timeframe != &self.timeframe {
                return Vec::new();
            }
            let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
            if !c.processors.contains_key(&self.key) {
                c.register(Box::new(SwingDetector::new(&self.key, self.k, self.lookback)));
            }
            let signals = if let Some(proc) = c.processors.get_mut(&self.key) {
                if let Some(det) = proc.as_any_mut().downcast_mut::<SwingDetector>() {
                    det.apply_with_signals(candle)
                } else { Vec::new() }
            } else { Vec::new() };
            return signals
                .into_iter()
                .map(|sp: SwingPivot| ("enrichment".to_string(), Event::SwingPivotEvent {
                    symbol: self.symbol.clone(),
                    timeframe: self.timeframe.clone(),
                    name: self.key.clone(),
                    index: sp.index,
                    timestamp: candle.timestamp.timestamp(),
                    kind: match sp.kind {
                        reliant_indicators::PivotKind::High => 1,
                        reliant_indicators::PivotKind::Low => -1,
                    },
                    price: sp.price,
                    atr: sp.atr_confirm,
                    open: candle.open,
                    high: candle.high,
                    low: candle.low,
                    close: candle.close,
                }))
                .collect();
        }
        Vec::new()
    }
}

// ---- StructureNode: detects HH/HL or LL/LH swing sequences ----
//
// Tracks recent swing pivots and classifies market structure:
//   uptrend   = higher highs + higher lows (HH/HL)
//   downtrend = lower lows + lower highs (LL/LH)
//   ranging   = neither (horizontal or mixed)
//
// Also checks time window (max_gap_bars) and minimum slope (min_slope).

#[derive(Debug, Clone)]
struct SwingRecord {
    index: i64,
    kind: i8,  // 1 = high, -1 = low
    price: f64,
    timestamp: i64,
}

pub struct StructureNode {
    pub id: String,
    pub lookback: usize,
    pub min_swings: usize,
    pub max_gap_bars: usize,
    pub min_slope: f64,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    highs: Vec<SwingRecord>,
    lows: Vec<SwingRecord>,
    last_close: f64,
    last_atr: f64,
}

impl StructureNode {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe, lookback: usize, min_swings: usize, max_gap_bars: usize, min_slope: f64) -> Self {
        Self {
            id: id.to_string(),
            lookback: lookback.max(4),
            min_swings: min_swings.max(2),
            max_gap_bars: max_gap_bars.max(3),
            min_slope: min_slope.max(0.0),
            symbol,
            timeframe,
            highs: Vec::new(),
            lows: Vec::new(),
            last_close: 0.0,
            last_atr: 1.0,
        }
    }

    /// Classify structure from recent swings.
    /// Returns (trend, last_high, last_low, quality) where trend: 1=up, -1=down, 0=range
    fn classify(&self) -> (i8, f64, f64, f64) {
        // Filter to recent swings within max_gap_bars of the last swing
        let last_ts_high = self.highs.last().map(|s| s.timestamp).unwrap_or(0);
        let last_ts_low = self.lows.last().map(|s| s.timestamp).unwrap_or(0);
        let last_ts = last_ts_high.max(last_ts_low);
        let highs: Vec<&SwingRecord> = self.highs.iter()
            .filter(|s| (last_ts - s.timestamp).abs() <= self.max_gap_bars as i64 * 86400)
            .collect();
        let lows: Vec<&SwingRecord> = self.lows.iter()
            .filter(|s| (last_ts - s.timestamp).abs() <= self.max_gap_bars as i64 * 86400)
            .collect();

        if highs.len() + lows.len() < self.min_swings {
            return (0, 0.0, 0.0, 0.0);
        }

        if highs.len() < 2 || lows.len() < 2 {
            return (0, 0.0, 0.0, 0.0);
        }

        let last_high = highs.last().map(|s| s.price).unwrap_or(0.0);
        let last_low = lows.last().map(|s| s.price).unwrap_or(0.0);

        // Overall direction: compare first to last swing
        let first_high = highs.first().map(|s| s.price).unwrap_or(last_high);
        let first_low = lows.first().map(|s| s.price).unwrap_or(last_low);
        let hh_overall = last_high > first_high;
        let hl_overall = last_low > first_low;
        let ll_overall = last_low < first_low;
        let lh_overall = last_high < first_high;

        // Count how many consecutive swings follow the trend (quality)
        let mut hh_count = 0usize;
        for i in 1..highs.len() {
            if highs[i].price > highs[i-1].price { hh_count += 1; }
        }
        let mut hl_count = 0usize;
        for i in 1..lows.len() {
            if lows[i].price > lows[i-1].price { hl_count += 1; }
        }
        let mut ll_count = 0usize;
        for i in 1..lows.len() {
            if lows[i].price < lows[i-1].price { ll_count += 1; }
        }
        let mut lh_count = 0usize;
        for i in 1..highs.len() {
            if highs[i].price < highs[i-1].price { lh_count += 1; }
        }

        // Quality = fraction of swings that follow the trend
        let up_quality = if highs.len() + lows.len() > 2 {
            (hh_count + hl_count) as f64 / (highs.len().saturating_sub(1) + lows.len().saturating_sub(1)).max(1) as f64
        } else { 0.0 };
        let down_quality = if highs.len() + lows.len() > 2 {
            (ll_count + lh_count) as f64 / (highs.len().saturating_sub(1) + lows.len().saturating_sub(1)).max(1) as f64
        } else { 0.0 };

        // Slope check: price change over time, normalized by ATR
        let first_ts = highs.first().or(lows.first()).map(|s| s.timestamp).unwrap_or(last_ts);
        let time_span = (last_ts - first_ts) as f64 / 86400.0;
        let price_change = if highs.len() >= 2 {
            highs.last().unwrap().price - highs.first().unwrap().price
        } else { 0.0 };
        let atr = self.last_atr.max(1e-10);
        let slope = (price_change / atr) / time_span.max(1.0);
        let slope_ok = slope.abs() >= self.min_slope;

        // Classify: overall direction only (slope and quality as bonus)
        // Classify primarily by slope (overall direction), with HH/HL or
        // LL/LH as confirmation. This is more robust than requiring every
        // swing to follow the trend.
        let slope_threshold = self.min_slope;
        let slope_ok = slope_threshold <= 0.0 || slope.abs() >= slope_threshold;
        let (trend, quality) = if hh_overall && hl_overall && slope_ok {
            (1, up_quality.max(0.3))
        } else if ll_overall && lh_overall && slope_ok {
            (-1, down_quality.max(0.3))
        } else if hh_overall && hl_overall {
            (1, 0.2)
        } else if ll_overall && lh_overall {
            (-1, 0.2)
        } else {
            (0, 0.0)
        };

        if trend != 0 {

        }
        (trend, last_high, last_low, quality)
    }
}

impl Node for StructureNode {
    fn id(&self) -> &str { &self.id }
    fn subscriptions(&self) -> &[&'static str] { &["enrichment"] }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        match event {
            Event::SwingPivotEvent { symbol, timeframe, name: _, kind, price, atr, timestamp, .. } => {
                if symbol != &self.symbol || timeframe != &self.timeframe {
                    return Vec::new();
                }
                // Update ATR
                if *atr > 0.0 { self.last_atr = *atr; }

                // Classify using EXISTING swings (before adding this one)
                let (trend, last_high, last_low, quality) = self.classify();

                // Now track this swing
                let rec = SwingRecord {
                    index: 0,
                    kind: *kind,
                    price: *price,
                    timestamp: *timestamp,
                };
                if *kind > 0 {
                    self.highs.push(rec);
                    if self.highs.len() > self.lookback * 2 { self.highs.drain(0..self.highs.len() - self.lookback * 2); }
                } else {
                    self.lows.push(rec);
                    if self.lows.len() > self.lookback * 2 { self.lows.drain(0..self.lows.len() - self.lookback * 2); }
                }

                // Classify and publish (using pre-swing structure)
                let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                c.indicators.insert("structure_trend".to_string(), trend as f64);
                c.indicators.insert("structure_last_high".to_string(), last_high);
                c.indicators.insert("structure_last_low".to_string(), last_low);
                c.indicators.insert("structure_quality".to_string(), quality);

                return vec![
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "structure_trend".to_string(),
                        value: trend as f64,
                    }),
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "structure_last_high".to_string(),
                        value: last_high,
                    }),
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "structure_last_low".to_string(),
                        value: last_low,
                    }),
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "structure_quality".to_string(),
                        value: quality,
                    }),
                ];
            }
            Event::CandleClosed { symbol, timeframe, candle } => {
                if symbol != &self.symbol || timeframe != &self.timeframe {
                    return Vec::new();
                }
                self.last_close = candle.close;
                Vec::new()
            }
            _ => Vec::new(),
        }
    }
}

pub struct StrategyNode {
    pub id: String,
    pub k: f64,
    pub stop_atr_mult: f64,
    pub target_atr_mult: f64,
    pub direction_sign: f64,
    pub max_hold_bars: usize,
    pub htf_ema_key: String,
    pub htf_filter: String,
    pub timeframe: Timeframe,
    /// Names of the fact slots this box is wired to. The legacy constructor
    /// keeps the pre-DSL defaults; the DSL builder resolves them from the
    /// input edges, so `ema: ema_fast` really reads `ema_fast`.
    pub ema_key: String,
    pub atr_key: String,
    pub swing_key: String,
}

impl StrategyNode {
    pub fn new(id: &str, k: f64) -> Self {
        Self::with_params(id, k, 1.5, 3.0, -1.0, 15, String::new(), "none".to_string(), "ema20", "atr14", "swing", Timeframe::D1)
    }

    pub fn with_inputs(
        id: &str,
        k: f64,
        ema_key: impl Into<String>,
        atr_key: impl Into<String>,
        swing_key: impl Into<String>,
    ) -> Self {
        Self::with_params(id, k, 1.5, 3.0, -1.0, 15, String::new(), "none".to_string(), ema_key, atr_key, swing_key, Timeframe::D1)
    }

    pub fn with_params(
        id: &str,
        k: f64,
        stop_atr_mult: f64,
        target_atr_mult: f64,
        direction_sign: f64,
        max_hold_bars: usize,
        htf_ema_key: String,
        htf_filter: String,
        ema_key: impl Into<String>,
        atr_key: impl Into<String>,
        swing_key: impl Into<String>,
        timeframe: Timeframe,
    ) -> Self {
        Self {
            id: id.to_string(),
            k,
            stop_atr_mult,
            target_atr_mult,
            direction_sign,
            max_hold_bars,
            htf_ema_key,
            htf_filter,
            ema_key: ema_key.into(),
            atr_key: atr_key.into(),
            swing_key: swing_key.into(),
            timeframe,
        }
    }
}

impl Node for StrategyNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["enrichment"]
    }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        match event {
            Event::IndicatorUpdated { symbol, timeframe: _, name, value } => {
                // Store under the strategy's own (trade) timeframe so that
                // HTF indicators (e.g. ema_1w) are visible alongside trade-TF
                // ones when a trade-TF swing arrives.
                let c = ctx.get_or_create(symbol.clone(), self.timeframe.clone());
                c.indicators.insert(name.clone(), *value);
                Vec::new()
            }
            Event::SwingPivotEvent { symbol, timeframe, name, kind, price, atr, index: _, timestamp, close, .. } => {
                // Older audit files carry no pivot name; accept those, but when
                // a name is present it must be the wired swing producer.
                if !name.is_empty() && name != &self.swing_key {
                    return Vec::new();
                }
                // Read EMA/ATR from context (may have been populated by
                // enricher-side indicators or strategy-side IndicatorUpdated).
                let (ema, atr_v) = {
                    let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                    let ema = c.indicators.get(&self.ema_key).copied().or_else(|| {
                        c.processors.get(&self.ema_key)
                            .and_then(|p| p.as_any().downcast_ref::<Ema>())
                            .and_then(|e| e.value())
                    });
                    let atr_cached = c.indicators.get(&self.atr_key).copied().or_else(|| {
                        c.processors.get(&self.atr_key)
                            .and_then(|p| p.as_any().downcast_ref::<Atr>())
                            .and_then(|a| a.value())
                    });
                    let ema = match ema { Some(v) => v, None => return Vec::new() };
                    let atr_v = if *atr > 0.0 { *atr } else { atr_cached.unwrap_or(1.0) };
                    (ema, atr_v)
                };
                let deviation = (*price - ema).abs();
                if deviation < self.k * atr_v {
                    return Vec::new();
                }
                let direction: i8 = (self.direction_sign * *kind as i8 as f64) as i8;
                // Higher-timeframe trend alignment filter (optional). The HTF
                // indicator arrives via the enrichment bus (e.g. an `ema_1w`
                // box) and is stored in this context under `htf_ema_key`.
                if !self.htf_ema_key.is_empty() && self.htf_filter == "align" {
                    let htf_ema = ctx.get_or_create(symbol.clone(), timeframe.clone()).indicators.get(&self.htf_ema_key).copied();
                    if let Some(htf_ema) = htf_ema {
                        let aligned = if direction > 0 {
                            *price > htf_ema
                        } else {
                            *price < htf_ema
                        };
                        if !aligned {
                            return Vec::new();
                        }
                    }
                }
                let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                if c.open_trade || c.trade_pending || c.trade_pending_market {
                    return Vec::new();
                }
                // Entry at current price (confirmation bar's close), not the
                // historical swing pivot price.
                let entry = *close;
                let stop = entry - (direction as f64) * self.stop_atr_mult * atr_v;
                let target = entry + (direction as f64) * self.target_atr_mult * atr_v;
                vec![("signal".to_string(), Event::SetupSignal {
                    symbol: symbol.clone(),
                    timeframe: timeframe.clone(),
                    direction,
                    entry,
                    stop,
                    target,
                    max_hold_secs: self.max_hold_bars as f64 * timeframe.bar_seconds() as f64,
                    timestamp: *timestamp,
                    source: self.id.clone(),
                })]
            }
            _ => Vec::new(),
        }
    }
}

pub struct GeometryNode {
    pub id: String,
    pub balance: f64,
    pub risk_pct: f64,
    /// If non-empty, only size setups whose `source` matches this value.
    /// Empty = size all setups (default).
    pub source_filter: String,
}

impl GeometryNode {
    pub fn new(id: &str, balance: f64, risk_pct: f64) -> Self {
        Self { id: id.to_string(), balance, risk_pct, source_filter: String::new() }
    }

    pub fn with_source(id: &str, balance: f64, risk_pct: f64, source_filter: String) -> Self {
        Self { id: id.to_string(), balance, risk_pct, source_filter }
    }
}

impl Node for GeometryNode {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscriptions(&self) -> &[&'static str] {
        &["signal"]
    }

    fn on_event(&mut self, _topic: &str, event: &Event, _ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::SetupSignal { symbol, timeframe, direction, entry, stop, target, max_hold_secs, timestamp, source, .. } = event {
            if !self.source_filter.is_empty() && source != &self.source_filter {
                return Vec::new();
            }
            let risk = self.balance * self.risk_pct;
            let stop_dist = (*entry - *stop).abs();
            let size = if stop_dist > 0.0 { risk / stop_dist } else { 0.0 };
            return vec![("trade".to_string(), Event::TradeSignal {
                symbol: symbol.clone(),
                timeframe: timeframe.clone(),
                direction: *direction,
                entry: *entry,
                stop: *stop,
                target: *target,
                max_hold_secs: *max_hold_secs,
                size,
                timestamp: *timestamp,
                source: source.clone(),
            })];
        }
        Vec::new()
    }
}

// ---- DummyBroker: param-driven order management ----

pub struct DummyBroker {
    pub id: String,
    pub symbol: Symbol,
    pub timeframe: Timeframe,
    pub entry_mode: String,
    pub limit_valid_bars: usize,
}

impl DummyBroker {
    pub fn new(id: &str, symbol: Symbol, timeframe: Timeframe) -> Self {
        Self::with_params(id, symbol, timeframe, "limit".to_string(), 3)
    }

    pub fn with_params(
        id: &str,
        symbol: Symbol,
        timeframe: Timeframe,
        entry_mode: String,
        limit_valid_bars: usize,
    ) -> Self {
        Self { id: id.to_string(), symbol, timeframe, entry_mode, limit_valid_bars }
    }
}

impl Node for DummyBroker {
    fn id(&self) -> &str { &self.id }
    fn subscriptions(&self) -> &[&'static str] { &["ingress", "trade"] }

    fn on_event(&mut self, topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        match event {
            Event::TradeSignal { symbol, timeframe, direction, entry, stop, target, max_hold_secs, size, timestamp, source, .. } => {
                if symbol == &self.symbol && timeframe == &self.timeframe && topic == "trade" {
                    let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                    if c.open_trade || c.trade_pending || c.trade_pending_market {
                        // Already busy: ignore.
                    } else {
                        let bars = (*max_hold_secs / timeframe.bar_seconds() as f64).ceil().max(1.0) as usize;
                        if self.entry_mode == "immediate" {
                            c.open_trade = true;
                            c.trade_entry = Some(*entry);
                            c.trade_stop = Some(*stop);
                            c.trade_target = Some(*target);
                            c.trade_direction = Some(*direction);
                            c.trade_max_hold = Some(bars);
                            c.trade_bars = 0;
                            c.trade_entry_ts = Some(if *timestamp != 0 { *timestamp } else { 0 });
                            c.trade_size = Some(*size);
                            c.trade_source = Some(source.clone());
                        } else if self.entry_mode == "next_open" {
                            c.trade_pending_market = true;
                            c.trade_pending_entry = Some(*entry);
                            c.trade_pending_stop = Some(*stop);
                            c.trade_pending_target = Some(*target);
                            c.trade_pending_direction = Some(*direction);
                            c.trade_pending_max_hold = Some(bars);
                            c.trade_pending_size = Some(*size);
                            c.trade_pending_entry_ts = Some(if *timestamp != 0 { *timestamp } else { 0 });
                            c.trade_pending_valid = 1;
                            c.trade_source = Some(source.clone());
                        } else {
                            c.trade_pending = true;
                            c.trade_pending_entry = Some(*entry);
                            c.trade_pending_stop = Some(*stop);
                            c.trade_pending_target = Some(*target);
                            c.trade_pending_direction = Some(*direction);
                            c.trade_pending_max_hold = Some(bars);
                            c.trade_pending_size = Some(*size);
                            c.trade_pending_entry_ts = Some(if *timestamp != 0 { *timestamp } else { 0 });
                            c.trade_pending_valid = self.limit_valid_bars.max(1);
                            c.trade_source = Some(source.clone());
                        }
                    }
                }
                Vec::new()
            }
            Event::CandleClosed { symbol, timeframe, candle } => {
                if symbol != &self.symbol || timeframe != &self.timeframe || topic != "ingress" {
                    return Vec::new();
                }
                let mut out: Vec<(String, Event)> = Vec::new();
                // Resolve a carried position first.
                {
                    let c = match ctx.get(symbol, timeframe) { Some(c) => c, None => return Vec::new() };
                    if c.open_trade {
                        c.trade_bars += 1;
                        let entry = c.trade_entry.unwrap();
                        let stop = c.trade_stop.unwrap();
                        let target = c.trade_target.unwrap();
                        let direction = c.trade_direction.unwrap();
                        let max_hold = c.trade_max_hold.unwrap();
                        let bars = c.trade_bars;
                        let (exit_price, reason) = if direction > 0 {
                            if candle.low <= stop { (stop, "stop") }
                            else if candle.high >= target { (target, "target") }
                            else if bars >= max_hold { (candle.close, "timeout") }
                            else { return out; }
                        } else {
                            if candle.high >= stop { (stop, "stop") }
                            else if candle.low <= target { (target, "target") }
                            else if bars >= max_hold { (candle.close, "timeout") }
                            else { return out; }
                        };
                        let r_dist = (entry - stop).abs();
                        let pnl_r = if r_dist > 0.0 { (direction as f64) * (exit_price - entry) / r_dist } else { 0.0 };
                        let entry_ts = c.trade_entry_ts.unwrap_or(0);
                        let size = c.trade_size.unwrap_or(0.0);
                        let source = c.trade_source.clone().unwrap_or_default();
                        let c = ctx.get(symbol, timeframe).unwrap();
                        c.open_trade = false;
                        c.trade_entry = None;
                        c.trade_stop = None;
                        c.trade_target = None;
                        c.trade_direction = None;
                        c.trade_max_hold = None;
                        c.trade_bars = 0;
                        c.trade_entry_ts = None;
                        c.trade_size = None;
                        c.trade_source = None;
                        out.push(("trade".to_string(), Event::TradeResult {
                            pnl_r,
                            reason: reason.to_string(),
                            symbol: Some(symbol.0.clone()),
                            timeframe: Some(timeframe.as_str().to_string()),
                            direction,
                            entry,
                            stop,
                            target,
                            entry_ts,
                            exit_ts: candle.timestamp.timestamp(),
                            exit_price,
                            size,
                            source,
                        }));
                    }
                }

                // Resting limit / pending market: fill when conditions met.
                let c = match ctx.get(symbol, timeframe) { Some(c) => c, None => return out };
                if !c.open_trade && (c.trade_pending || c.trade_pending_market) {
                    let is_market = c.trade_pending_market;
                    let entry = c.trade_pending_entry.unwrap();
                    let stop = c.trade_pending_stop.unwrap();
                    let target = c.trade_pending_target.unwrap();
                    let direction = c.trade_pending_direction.unwrap();
                    let max_hold = c.trade_pending_max_hold.unwrap();
                    let size = c.trade_pending_size.unwrap_or(0.0);

                    let touched = if is_market { true } else if direction > 0 {
                        candle.low <= entry
                    } else {
                        candle.high >= entry
                    };
                    let gap_through = if is_market { true } else if direction > 0 {
                        candle.open < entry
                    } else {
                        candle.open > entry
                    };
                    if touched {
                        let fill = if is_market { candle.open } else if gap_through { candle.open } else { entry };
                        let c = ctx.get(symbol, timeframe).unwrap();
                        c.trade_pending = false;
                        c.trade_pending_market = false;
                        c.trade_pending_entry = None;
                        c.trade_pending_stop = None;
                        c.trade_pending_target = None;
                        c.trade_pending_direction = None;
                        c.trade_pending_max_hold = None;
                        c.trade_pending_size = None;
                        c.trade_pending_entry_ts = None;
                        c.trade_pending_valid = 0;

                        c.open_trade = true;
                        c.trade_entry = Some(fill);
                        c.trade_stop = Some(stop);
                        c.trade_target = Some(target);
                        c.trade_direction = Some(direction);
                        c.trade_max_hold = Some(max_hold);
                        c.trade_bars = 1;
                        c.trade_entry_ts = Some(candle.timestamp.timestamp());
                        c.trade_size = Some(size);

                        let entry = c.trade_entry.unwrap();
                        let stop = c.trade_stop.unwrap();
                        let target = c.trade_target.unwrap();
                        let direction = c.trade_direction.unwrap();
                        let max_hold = c.trade_max_hold.unwrap();
                        let bars = c.trade_bars;
                        let (exit_price, reason) = if direction > 0 {
                            if candle.low <= stop { (stop, "stop") }
                            else if candle.high >= target { (target, "target") }
                            else if bars >= max_hold { (candle.close, "timeout") }
                            else { (0.0, "") }
                        } else {
                            if candle.high >= stop { (stop, "stop") }
                            else if candle.low <= target { (target, "target") }
                            else if bars >= max_hold { (candle.close, "timeout") }
                            else { (0.0, "") }
                        };
                        if reason.is_empty() {
                            return out;
                        }
                        let r_dist = (entry - stop).abs();
                        let pnl_r = if r_dist > 0.0 { (direction as f64) * (exit_price - entry) / r_dist } else { 0.0 };
                        let entry_ts = c.trade_entry_ts.unwrap_or(0);
                        let size = c.trade_size.unwrap_or(0.0);
                        let source = c.trade_source.clone().unwrap_or_default();
                        let c = ctx.get(symbol, timeframe).unwrap();
                        c.open_trade = false;
                        c.trade_entry = None;
                        c.trade_stop = None;
                        c.trade_target = None;
                        c.trade_direction = None;
                        c.trade_max_hold = None;
                        c.trade_bars = 0;
                        c.trade_entry_ts = None;
                        c.trade_size = None;
                        c.trade_source = None;
                        out.push(("trade".to_string(), Event::TradeResult {
                            pnl_r,
                            reason: reason.to_string(),
                            symbol: Some(symbol.0.clone()),
                            timeframe: Some(timeframe.as_str().to_string()),
                            direction,
                            entry,
                            stop,
                            target,
                            entry_ts,
                            exit_ts: candle.timestamp.timestamp(),
                            exit_price,
                            size,
                            source,
                        }));
                    } else {
                        let c = ctx.get(symbol, timeframe).unwrap();
                        if c.trade_pending {
                            c.trade_pending_valid = c.trade_pending_valid.saturating_sub(1);
                            if c.trade_pending_valid == 0 {
                                c.trade_pending = false;
                                c.trade_pending_market = false;
                                c.trade_pending_entry = None;
                                c.trade_pending_stop = None;
                                c.trade_pending_target = None;
                                c.trade_pending_direction = None;
                                c.trade_pending_max_hold = None;
                                c.trade_pending_size = None;
                                c.trade_pending_entry_ts = None;
                            }
                        }
                    }
                }
                out
            }
            _ => Vec::new(),
        }
    }
}

// ---- FilterNode ----

pub struct FilterNode {
    pub id: String,
    pub when: String,
    parsed: Option<Expr>,
    seen: std::collections::HashSet<(String, i64)>,
}

impl FilterNode {
    pub fn new(id: &str, when: &str) -> Self {
        Self { id: id.to_string(), when: when.to_string(), parsed: expr::parse(when).ok(), seen: std::collections::HashSet::new() }
    }
}

impl Node for FilterNode {
    fn id(&self) -> &str { &self.id }
    fn subscriptions(&self) -> &[&'static str] { &["enrichment"] }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::SwingPivotEvent { symbol, timeframe, name: _, kind, price, atr, index, timestamp, open, high, low, close } = event {
            if !self.seen.insert((symbol.0.clone(), *index)) {
                return Vec::new();
            }
            let mut vars: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
            if let Some(c) = ctx.get(symbol, timeframe) {
                for (k, v) in &c.indicators {
                    vars.insert(k.clone(), *v);
                }
            }
            vars.insert("price".to_string(), *price);
            vars.insert("open".to_string(), *open);
            vars.insert("high".to_string(), *high);
            vars.insert("low".to_string(), *low);
            vars.insert("close".to_string(), *close);
            vars.insert("atr".to_string(), *atr);
            vars.insert("kind".to_string(), *kind as f64);
            vars.insert("index".to_string(), *index as f64);

            let pass = match &self.parsed {
                Some(e) => expr::eval_bool(e, &vars),
                None => true,
            };
            if pass {
                return vec![("enrichment".to_string(), Event::SwingPivotEvent {
                    symbol: symbol.clone(),
                    timeframe: timeframe.clone(),
                    name: self.id.clone(),
                    kind: *kind,
                    price: *price,
                    atr: *atr,
                    index: *index,
                    timestamp: *timestamp,
                    open: *open,
                    high: *high,
                    low: *low,
                    close: *close,
                })];
            }
        }
        Vec::new()
    }
}

// ---- LevelDetector ----

pub struct LevelDetector {
    pub id: String,
    pub lookback: usize,
    pub min_tests: usize,
    pub cluster_pct: f64,
    highs: std::collections::VecDeque<f64>,
    lows: std::collections::VecDeque<f64>,
    volumes: std::collections::VecDeque<f64>,
}

impl LevelDetector {
    pub fn new(id: &str, lookback: usize) -> Self {
        Self::with_params(id, lookback, 2, 0.005)
    }

    pub fn with_params(id: &str, lookback: usize, min_tests: usize, cluster_pct: f64) -> Self {
        Self {
            id: id.to_string(),
            lookback: lookback.max(2),
            min_tests: min_tests.max(1),
            cluster_pct: cluster_pct.max(0.0001),
            highs: std::collections::VecDeque::new(),
            lows: std::collections::VecDeque::new(),
            volumes: std::collections::VecDeque::new(),
        }
    }

    /// Find the most-tested level among recent highs/lows.
    /// Returns (level, test_count) if a cluster has >= min_tests touches.
    fn find_clustered_level(values: &std::collections::VecDeque<f64>, cluster_pct: f64, min_tests: usize) -> Option<(f64, usize)> {
        if values.is_empty() { return None; }
        // For each value, count how many values are within cluster_pct of it
        let mut best_center = 0.0f64;
        let mut best_count = 0usize;
        for &v in values {
            let tolerance = v * cluster_pct;
            let count = values.iter().filter(|&&x| (x - v).abs() <= tolerance).count();
            if count > best_count {
                best_count = count;
                best_center = v;
            }
        }
        // Refine: average of all values in the cluster
        if best_count >= min_tests {
            let tolerance = best_center * cluster_pct;
            let cluster_vals: Vec<f64> = values.iter().filter(|&&x| (x - best_center).abs() <= tolerance).cloned().collect();
            let avg = cluster_vals.iter().sum::<f64>() / cluster_vals.len() as f64;
            Some((avg, cluster_vals.len()))
        } else {
            None
        }
    }
}

impl Node for LevelDetector {
    fn id(&self) -> &str { &self.id }
    fn subscriptions(&self) -> &[&'static str] { &["ingress"] }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if let Event::CandleClosed { symbol, timeframe, candle } = event {
            // Compute from PRIOR bars so a breakout is "current high exceeds
            // the prior rolling max" (resistance excludes the current bar).
            // Use clustered levels: only emit if a level has >= min_tests touches.
            let resistance = Self::find_clustered_level(&self.highs, self.cluster_pct, self.min_tests)
                .map(|(level, _)| level);
            let support = Self::find_clustered_level(&self.lows, self.cluster_pct, self.min_tests)
                .map(|(level, _)| level);

            self.highs.push_back(candle.high);
            self.lows.push_back(candle.low);
            self.volumes.push_back(candle.volume);
            while self.highs.len() > self.lookback { self.highs.pop_front(); }
            while self.lows.len() > self.lookback { self.lows.pop_front(); }
            while self.volumes.len() > self.lookback { self.volumes.pop_front(); }

            // Track average volume for volume confirmation
            let avg_volume = if !self.volumes.is_empty() {
                self.volumes.iter().sum::<f64>() / self.volumes.len() as f64
            } else { 0.0 };

            if let (Some(resistance), Some(support)) = (resistance, support) {
                let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                c.indicators.insert("support".to_string(), support);
                c.indicators.insert("resistance".to_string(), resistance);
                c.indicators.insert("avg_volume".to_string(), avg_volume);
                return vec![
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "support".to_string(),
                        value: support,
                    }),
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "resistance".to_string(),
                        value: resistance,
                    }),
                    ("enrichment".to_string(), Event::IndicatorUpdated {
                        symbol: symbol.clone(),
                        timeframe: timeframe.clone(),
                        name: "avg_volume".to_string(),
                        value: avg_volume,
                    }),
                ];
            } else {
                // Still track avg_volume even without clustered levels
                let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                c.indicators.insert("avg_volume".to_string(), avg_volume);
            }
        }
        Vec::new()
    }
}

// ---- CandleSignal: signal on a condition, no deviation check ----

pub struct CandleSignal {
    pub id: String,
    pub when: String,
    parsed: Option<Expr>,
    pub direction: i8,
    pub stop_atr_mult: f64,
    pub target_atr_mult: f64,
    pub max_hold_bars: usize,
    pub ema_key: String,
    pub atr_key: String,
    pub swing_key: String,
    pub trigger: String,
    pub margin: f64,
    pub vol_mult: f64,
    pub body_min: f64,
    pub close_pos_min: f64,
    pub sr_margin: f64,
}

impl CandleSignal {
    pub fn new(id: &str, when: &str, direction: i8) -> Self {
        Self {
            id: id.to_string(),
            when: when.to_string(),
            parsed: expr::parse(when).ok(),
            direction,
            stop_atr_mult: 1.5,
            target_atr_mult: 3.0,
            max_hold_bars: 15,
            ema_key: "ema".to_string(),
            atr_key: "atr".to_string(),
            swing_key: "swing".to_string(),
            trigger: "swing".to_string(),
            margin: 1.0,
            vol_mult: 1.5,
            body_min: 0.5,
            close_pos_min: 0.7,
            sr_margin: 0.5,
        }
    }
    pub fn with_params(
        id: &str,
        when: &str,
        direction: i8,
        stop_atr_mult: f64,
        target_atr_mult: f64,
        max_hold_bars: usize,
        ema_key: impl Into<String>,
        atr_key: impl Into<String>,
        swing_key: impl Into<String>,
        trigger: impl Into<String>,
    ) -> Self {
        Self {
            id: id.to_string(),
            when: when.to_string(),
            parsed: expr::parse(when).ok(),
            direction,
            stop_atr_mult,
            target_atr_mult,
            max_hold_bars,
            ema_key: ema_key.into(),
            atr_key: atr_key.into(),
            swing_key: swing_key.into(),
            trigger: trigger.into(),
            margin: 1.0,
            vol_mult: 1.5,
            body_min: 0.5,
            close_pos_min: 0.7,
            sr_margin: 0.5,
        }
    }

    pub fn with_filters(mut self, margin: f64, vol_mult: f64, body_min: f64, close_pos_min: f64, sr_margin: f64) -> Self {
        self.margin = margin;
        self.vol_mult = vol_mult;
        self.body_min = body_min;
        self.close_pos_min = close_pos_min;
        self.sr_margin = sr_margin;
        self
    }
}

impl Node for CandleSignal {
    fn id(&self) -> &str { &self.id }
    fn subscriptions(&self) -> &[&'static str] {
        if self.trigger == "bar" { &["ingress", "enrichment"] } else { &["enrichment"] }
    }

    fn on_event(&mut self, _topic: &str, event: &Event, ctx: &mut MarketContext) -> Vec<(String, Event)> {
        if self.trigger == "bar" {
            if let Event::CandleClosed { symbol, timeframe, candle } = event {
                let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
                let ema = c.indicators.get(&self.ema_key).copied();
                let atr_cached = c.indicators.get(&self.atr_key).copied();
                let atr_v = atr_cached.unwrap_or(1.0);
                let ema_v = ema.unwrap_or(candle.close);
                let resistance = c.indicators.get("resistance").copied();
                let support = c.indicators.get("support").copied();

                let mut vars: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
                for (k, v) in &c.indicators { vars.insert(k.clone(), *v); }
                vars.insert("price".to_string(), candle.close);
                vars.insert("open".to_string(), candle.open);
                vars.insert("high".to_string(), candle.high);
                vars.insert("low".to_string(), candle.low);
                vars.insert("close".to_string(), candle.close);
                vars.insert("volume".to_string(), candle.volume);
                vars.insert("margin".to_string(), self.margin);
                vars.insert("vol_mult".to_string(), self.vol_mult);
                vars.insert("body_min".to_string(), self.body_min);
                vars.insert("close_pos_min".to_string(), self.close_pos_min);
                let range = (candle.high - candle.low).max(1e-10);
                let body = (candle.close - candle.open).abs();
                vars.insert("body".to_string(), body);
                vars.insert("range".to_string(), range);
                vars.insert("body_ratio".to_string(), body / range);
                vars.insert("close_pos".to_string(), (candle.close - candle.low) / range);
                vars.insert("atr".to_string(), atr_v);
                vars.insert("ema".to_string(), ema_v);
                vars.insert("resistance".to_string(), resistance.unwrap_or(candle.close));
                vars.insert("support".to_string(), support.unwrap_or(candle.close));
                vars.insert("kind".to_string(), 0.0);
                vars.insert("index".to_string(), candle.timestamp.timestamp() as f64);

                let pass = match &self.parsed {
                    Some(e) => expr::eval_bool(e, &vars),
                    None => false
                };
                if !pass { return Vec::new(); }

                let direction = if self.direction == 0 {
                    if candle.high > resistance.unwrap_or(candle.close) { 1 }
                    else if candle.low < support.unwrap_or(candle.close) { -1 }
                    else { return Vec::new(); }
                } else { self.direction };

                let entry = candle.close;
                let stop = entry - (direction as f64) * self.stop_atr_mult * atr_v;
                let target = entry + (direction as f64) * self.target_atr_mult * atr_v;
                // Target-level validation: only reject when a level is actually
                // known AND lies ahead of entry. A level at/behind entry has
                // already been broken and must not veto the target.
                let target_ok = if direction > 0 {
                    match resistance {
                        Some(r) if r > entry => target < r - self.sr_margin * atr_v,
                        _ => true,
                    }
                } else {
                    match support {
                        Some(s) if s < entry => target > s + self.sr_margin * atr_v,
                        _ => true,
                    }
                };
                if !target_ok { return Vec::new(); }
                return vec![("signal".to_string(), Event::SetupSignal {
                    symbol: symbol.clone(),
                    timeframe: timeframe.clone(),
                    direction,
                    entry,
                    stop,
                    target,
                    max_hold_secs: self.max_hold_bars as f64 * timeframe.bar_seconds() as f64,
                    timestamp: candle.timestamp.timestamp(),
                    source: self.id.clone(),
                })];
            }
        }
        if let Event::IndicatorUpdated { symbol, timeframe, name, value } = event {
            let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
            c.indicators.insert(name.clone(), *value);
            return Vec::new();
        }
        if let Event::SwingPivotEvent { symbol, timeframe, name, kind, price, atr, index, timestamp, open, high, low, close } = event {
            if !name.is_empty() && name != &self.swing_key {
                return Vec::new();
            }
            let c = ctx.get_or_create(symbol.clone(), timeframe.clone());
            let ema = c.indicators.get(&self.ema_key).copied();
            let atr_cached = c.indicators.get(&self.atr_key).copied();
            let atr_v = if *atr > 0.0 { *atr } else { atr_cached.unwrap_or(1.0) };
            let ema_v = ema.unwrap_or(*price);

            let mut vars: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
            for (k, v) in &c.indicators { vars.insert(k.clone(), *v); }
            vars.insert("price".to_string(), *price);
            vars.insert("open".to_string(), *open);
            vars.insert("high".to_string(), *high);
            vars.insert("low".to_string(), *low);
            vars.insert("close".to_string(), *close);
            vars.insert("volume".to_string(), 0.0);
            vars.insert("margin".to_string(), self.margin);
            vars.insert("vol_mult".to_string(), self.vol_mult);
            vars.insert("body_min".to_string(), self.body_min);
            vars.insert("close_pos_min".to_string(), self.close_pos_min);
            let range = (*high - *low).max(1e-10);
            let body = (*close - *open).abs();
            vars.insert("body".to_string(), body);
            vars.insert("range".to_string(), range);
            vars.insert("body_ratio".to_string(), body / range);
            vars.insert("close_pos".to_string(), (*close - *low) / range);
            vars.insert("atr".to_string(), atr_v);
            vars.insert("ema".to_string(), ema_v);
            vars.insert("kind".to_string(), *kind as f64);
            vars.insert("index".to_string(), *index as f64);


            let pass = match &self.parsed {
                Some(e) => expr::eval_bool(e, &vars),
                None => false,
            };
            if !pass {
                return Vec::new();
            }
            // Auto-direction (direction==0): swing low → long, swing high → short.
            // This supports both uptrend (HH/HL) longs and downtrend (LL/LH) shorts.
            let direction = if self.direction == 0 {
                if *kind < 0 { 1 } else { -1 }
            } else {
                self.direction
            };
            // Entry at current price (the confirmation bar's close), not the
            // historical swing pivot price. The swing pivot identifies the setup;
            // the reversal bar is where we enter.
            let entry = *close;
            let stop = entry - (direction as f64) * self.stop_atr_mult * atr_v;
            let target = entry + (direction as f64) * self.target_atr_mult * atr_v;
            let resistance = vars.get("resistance").copied();
            let support = vars.get("support").copied();
            // Target-level validation: only reject when a level is actually
            // known AND lies ahead of entry (see bar branch for rationale).
            let target_ok = if direction > 0 {
                match resistance {
                    Some(r) if r > entry => target < r - self.sr_margin * atr_v,
                    _ => true,
                }
            } else {
                match support {
                    Some(s) if s < entry => target > s + self.sr_margin * atr_v,
                    _ => true,
                }
            };
            if !target_ok {
                return Vec::new();
            }
            return vec![("signal".to_string(), Event::SetupSignal {
                symbol: symbol.clone(),
                timeframe: timeframe.clone(),
                direction,
                entry,
                stop,
                target,
                max_hold_secs: self.max_hold_bars as f64 * timeframe.bar_seconds() as f64,
                timestamp: *timestamp,
                source: self.id.clone(),
            })];
        }
        Vec::new()
    }
}
