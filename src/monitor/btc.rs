//! Display-only reference prices. Never used for orders or settlement accounting.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Default, Debug, Serialize, Deserialize, PartialEq)]
pub struct WindowPrice {
    pub target: Option<f64>,
    pub final_price: Option<f64>,
    pub source: String,
}
#[derive(Clone, Default, Debug, Serialize, Deserialize)]
pub struct Point {
    pub price: f64,
    pub source_ms: u64,
    pub received_ms: u64,
}
pub type Windows = BTreeMap<u64, [WindowPrice; 2]>;
#[derive(Clone, Default, Serialize)]
pub struct View {
    pub target: Option<f64>,
    pub current: Option<f64>,
    pub final_price: Option<f64>,
    pub source: String,
    pub current_source: &'static str,
    pub updated_ms: Option<u64>,
    pub stale: bool,
}
pub fn number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str()?.parse().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
}
pub fn predict(v: &Value) -> WindowPrice {
    let d = &v["data"];
    let x = if d["variantDetails"]["crypto"].is_object() {
        &d["variantDetails"]["crypto"]
    } else {
        &d["variantData"]
    };
    WindowPrice {
        target: number(&x["startPrice"]),
        final_price: number(&x["endPrice"]),
        source: format!(
            "Predict · {} · {}",
            x["priceFeedProvider"].as_str().unwrap_or("参考价"),
            x["priceFeedSymbol"].as_str().unwrap_or("BTC")
        ),
    }
}
pub fn poly(v: &Value) -> WindowPrice {
    WindowPrice {
        target: number(&v["eventMetadata"]["priceToBeat"]),
        final_price: number(&v["eventMetadata"]["finalPrice"]),
        source: "Polymarket · Chainlink BTC/USD".into(),
    }
}
pub fn point(vi: usize, v: &Value, received_ms: u64) -> Option<Point> {
    let (price, stamp) = if vi == 0 {
        if v["topic"] != "chainlinkAssetPriceUpdate/1" || v["data"]["priceFeedId"] != 1 {
            return None;
        }
        (
            number(&v["data"]["price"])?,
            v["data"]["publishTime"].as_u64()?.checked_mul(1000)?,
        )
    } else {
        if v["topic"] != "crypto_prices_chainlink" || v["payload"]["symbol"] != "btc/usd" {
            return None;
        }
        (
            number(&v["payload"]["value"])?,
            v["payload"]["timestamp"].as_u64()?,
        )
    };
    if stamp == 0 || stamp > received_ms.saturating_add(2000) {
        return None;
    }
    Some(Point {
        price,
        source_ms: stamp,
        received_ms,
    })
}
pub fn view(w: &WindowPrice, p: Option<&Point>, vi: usize, window: u64, now_ms: u64) -> View {
    let fresh = p.is_some_and(|p| {
        p.source_ms >= window * 1000
            && now_ms < (window + 300) * 1000
            && now_ms.saturating_sub(p.source_ms) <= 5000
            && now_ms.saturating_sub(p.received_ms) <= 5000
    });
    View {
        target: w.target,
        final_price: w.final_price,
        current: fresh.then(|| p.unwrap().price),
        source: w.source.clone(),
        current_source: if vi == 0 {
            "Predict · Chainlink BTCUSDT"
        } else {
            "Polymarket · Chainlink BTC/USD"
        },
        updated_ms: p.map(|p| p.source_ms),
        stale: !fresh,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn venue_prices_are_independent_and_missing_final_stays_unknown() {
        let a =
            predict(&json!({"data":{"variantData":{"startPrice":86168.255,"endPrice":86062.595}}}));
        let b = poly(
            &json!({"eventMetadata":{"priceToBeat":86118.54018724362,"finalPrice":86068.50804349418}}),
        );
        assert_ne!(a.target, b.target);
        assert_ne!(a.final_price, b.final_price);
        assert_eq!(poly(&json!({"closed":true})).final_price, None);
        assert_eq!(number(&json!(0)), None);
    }
    #[test]
    fn stale_wrong_source_and_next_window_price_are_never_live() {
        let raw = json!({"topic":"chainlinkAssetPriceUpdate/1","data":{"price":85735.835,"priceFeedId":1,"publishTime":1000}});
        let p = point(0, &raw, 1_000_500).unwrap();
        assert!(point(1, &raw, 1_000_500).is_none());
        assert!(
            view(&WindowPrice::default(), Some(&p), 0, 900, 1_001_000)
                .current
                .is_some()
        );
        assert!(
            view(&WindowPrice::default(), Some(&p), 0, 900, 1_006_001)
                .current
                .is_none()
        );
        assert!(
            view(&WindowPrice::default(), Some(&p), 0, 600, 1_001_000)
                .current
                .is_none()
        );
        assert!(
            view(&WindowPrice::default(), Some(&p), 0, 1200, 1_201_000)
                .current
                .is_none()
        );
    }
}
