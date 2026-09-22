use hold_arb::venues::api_geography;
use serde_json::json;

#[test]
fn frontend_flag_is_distinct_from_api_policy() {
    for country in ["IE", "JP", "NL", "KR"] {
        assert_eq!(
            api_geography(&json!({"blocked":true,"country":country})),
            "frontend_only_official_policy"
        );
    }
    for country in ["US", "GB", "IR", "MT", "XX"] {
        assert_eq!(
            api_geography(&json!({"blocked":true,"country":country})),
            "api_restricted_or_unverified"
        );
    }
    assert_eq!(
        api_geography(&json!({"blocked":false,"country":"ES"})),
        "api_unrestricted_endpoint"
    );
}

#[test]
fn missing_or_malformed_response_is_not_eligibility() {
    for response in [
        json!({}),
        json!({"blocked":"false","country":"IE"}),
        json!({"blocked":false}),
    ] {
        assert_eq!(api_geography(&response), "unknown");
    }
}
