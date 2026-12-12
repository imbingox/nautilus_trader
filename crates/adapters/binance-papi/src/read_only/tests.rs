// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use nautilus_core::UUID4;
use nautilus_model::{
    accounts::{Account, MarginAccount},
    enums::{OrderStatus, PositionSide},
    identifiers::InstrumentId,
    types::{Currency, Money},
};
use rstest::rstest;
use serde_json::{Value, json};

use super::*;
use crate::{
    http::error::PapiHttpError,
    reports::parse::PapiCommissionError,
    testing::{self, MockServer, Reply, TRADE_TIME, ms},
};

#[rstest]
#[case("/papi/v1/balance")]
#[case("/papi/v1/account")]
#[case("/papi/v1/um/account")]
#[case("/papi/v2/um/account")]
#[case("/papi/v1/um/openOrders")]
#[case("/papi/v1/um/algo/openAlgoOrders")]
#[case("/papi/v1/cm/positionRisk")]
#[case("/papi/v1/cm/openOrders")]
#[case("/papi/v1/margin/openOrders")]
#[tokio::test]
async fn account_query_never_reuses_failed_source(#[case] endpoint: &'static str) {
    let fail = Arc::new(AtomicBool::new(false));
    let server_fail = Arc::clone(&fail);
    let server = MockServer::new(move |request| {
        if request.path == endpoint && server_fail.load(Ordering::Acquire) {
            return Reply::raw(403, r#"{"code":-2015,"msg":"Invalid permissions"}"#);
        }
        testing::supported_trading(request)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let first = client.query_account_state().await.unwrap();
    fail.store(true, Ordering::Release);
    let error = client.query_account_state().await.unwrap_err().to_string();
    assert!(error.contains(endpoint), "{error}");
    fail.store(false, Ordering::Release);
    let third = client.query_account_state().await.unwrap();
    assert_ne!(first.event_id, third.event_id);
    assert_eq!(
        third.info.as_ref().unwrap()["papi"]["sources"][0]["generation"],
        3
    );
}

#[rstest]
#[case(json!({"uniMMR": "2"}), "actualEquity")]
#[case(json!({"actualEquity": "1"}), "uniMMR")]
#[case(json!({"actualEquity": null, "uniMMR": "2"}), "actualEquity")]
#[case(json!({"actualEquity": "1", "uniMMR": "NaN"}), "uniMMR")]
#[tokio::test]
async fn account_query_requires_exact_summary_fields(
    #[case] mut summary: Value,
    #[case] field: &str,
) {
    summary["accountStatus"] = json!("NORMAL");
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/account" {
            return Reply::json(&summary);
        }
        testing::supported_trading(request)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let error = client.query_account_state().await.unwrap_err().to_string();
    assert!(error.contains("/papi/v1/account"), "{error}");
    assert!(error.contains(field), "{error}");
}

#[tokio::test]
async fn account_query_preserves_optional_summary_fields() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/account" {
            return Reply::json(&json!({
                "actualEquity": "2234.1234567800",
                "uniMMR": "51.12345678",
                "accountEquity": "2250.9876543200",
                "accountMaintMargin": "0.0000000000000000000000000001",
                "accountStatus": "FUTURE_STATUS",
                "updateTime": 1617939110373_u64,
            }));
        }
        testing::supported_trading(request)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let state = client.query_account_state().await.unwrap();
    let info = &state.info.as_ref().unwrap()["papi"];
    let summary = &info["portfolio_margin"];
    assert_eq!(summary["actual_equity"], "2234.1234567800");
    assert_eq!(summary["account_equity"], "2250.9876543200");
    assert_eq!(
        summary["account_maint_margin"],
        "0.0000000000000000000000000001"
    );
    assert_eq!(summary["account_status"], "FUTURE_STATUS");
    assert_eq!(summary["units"]["account_equity"], "USD");
    assert_eq!(summary["units"]["account_maint_margin"], "USD");
    assert_eq!(summary["ts_source"], 1_617_939_110_373_000_000_u64);
    let source = info["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|source| source["endpoint"] == "/papi/v1/account")
        .unwrap();
    assert_eq!(summary["ts_received"], source["ts_received"]);
}

#[rstest]
#[case(json!({}))]
#[case(json!({"accountEquity": null, "accountMaintMargin": null, "accountStatus": null}))]
#[case(json!({"accountEquity": "", "accountMaintMargin": "", "accountStatus": ""}))]
#[case(json!({"accountEquity": "NaN", "accountMaintMargin": "Infinity", "accountStatus": 1}))]
#[case(json!({"accountEquity": 123, "accountMaintMargin": {}, "accountStatus": false}))]
#[case(json!({"accountEquity": "79228162514264337593543950336", "accountMaintMargin": "0.00000000000000000000000000001", "accountStatus": []}))]
#[tokio::test]
async fn account_query_optional_fields_never_reuse_prior_values(#[case] optional: Value) {
    let partial = Arc::new(AtomicBool::new(false));
    let server_partial = Arc::clone(&partial);
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/account" {
            let mut summary = if server_partial.load(Ordering::Acquire) {
                optional.clone()
            } else {
                json!({
                    "accountEquity": "2250.9876543200",
                    "accountMaintMargin": "0.000",
                    "accountStatus": "REDUCE_ONLY",
                })
            };
            summary["actualEquity"] = json!("2234.1234567800");
            summary["uniMMR"] = json!("51.12345678");
            return Reply::json(&summary);
        }
        testing::supported_trading(request)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let first = client.query_account_state().await.unwrap();
    let first_summary = &first.info.as_ref().unwrap()["papi"]["portfolio_margin"];
    assert_eq!(first_summary["account_equity"], "2250.9876543200");
    assert_eq!(first_summary["account_maint_margin"], "0.000");
    assert_eq!(first_summary["account_status"], "REDUCE_ONLY");

    partial.store(true, Ordering::Release);
    client.inner.clock.set_time(ms(1_800_000_001_000));
    let second = client.query_account_state().await.unwrap();
    let summary = &second.info.as_ref().unwrap()["papi"]["portfolio_margin"];
    assert_ne!(first.event_id, second.event_id);
    assert_eq!(summary["actual_equity"], "2234.1234567800");
    assert_eq!(summary["uni_mmr"], "51.12345678");

    for field in ["account_equity", "account_maint_margin", "account_status"] {
        assert_eq!(summary.get(field), Some(&Value::Null), "{field}");
    }
    assert!(summary["ts_source"].is_null());
    assert!(
        summary["ts_received"].as_u64().unwrap() > first_summary["ts_received"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn account_query_preserves_unknown_source_time_and_explicit_zero() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/account" => {
            Reply::json(&json!({"actualEquity": "0.000", "uniMMR": "0", "accountStatus": "NORMAL"}))
        }
        "/papi/v1/balance" => Reply::json(&json!([{
            "asset": "USDT", "totalWalletBalance": "0.00000000",
            "crossMarginBorrowed": "0", "crossMarginInterest": "0",
        }])),
        _ => testing::supported_trading(request),
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let state = client.query_account_state().await.unwrap();
    let info = &state.info.as_ref().unwrap()["papi"];
    assert_eq!(info["portfolio_margin"]["actual_equity"], "0.000");
    assert!(info["portfolio_margin"]["ts_source"].is_null());
    assert!(info["wallet"]["asset_times"][0]["ts_source"].is_null());
    assert_eq!(state.total_only_balances.len(), 1);
    assert!(state.total_only_balances[0].as_decimal().is_zero());
}

#[tokio::test]
async fn account_query_summary_is_event_local_after_balance_delta() {
    let server = MockServer::new(testing::supported_trading).await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let state = client.query_account_state().await.unwrap();
    let summary = state.info.clone();
    let mut account = MarginAccount::new(state.clone(), false);
    let mut delta = state;
    delta.event_id = UUID4::new();
    delta.info = None;
    delta.total_only_balances = vec![Money::from("0 USDT")];
    account.apply(delta).unwrap();
    assert!(account.last_event().unwrap().info.is_none());
    assert_eq!(
        account.balance_total(Some(Currency::USDT())).unwrap(),
        Money::from("0 USDT")
    );
    assert_eq!(
        summary.as_ref().unwrap()["papi"]["portfolio_margin"]["actual_equity"],
        "1000"
    );
}

#[rstest]
#[case("/papi/v1/balance", 10, 0)]
#[case("/papi/v2/um/account", 13, 3)]
#[tokio::test]
async fn test_dropped_refresh_marks_every_source_canceled(
    #[case] delayed_endpoint: &'static str,
    #[case] request_count: usize,
    #[case] completed_sources: usize,
) {
    let delay = Arc::new(AtomicBool::new(false));
    let trigger = Arc::clone(&delay);
    let server = MockServer::new(move |request| {
        let mut reply = testing::quiet(request);

        if request.path == delayed_endpoint && trigger.load(Ordering::Acquire) {
            reply.delay = Duration::from_secs(10);
        }

        reply
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    delay.store(true, Ordering::Release);
    let refreshing = client.clone();

    // This task must stay on the test runtime with the mock server
    let task = tokio::spawn(async move { refreshing.refresh_account_observations().await }); // tokio-import-ok
    server.wait_for_requests(request_count).await;
    let pending: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();

    for (index, source) in pending.as_array().unwrap().iter().enumerate() {
        assert_eq!(
            source["receipt_status"],
            if index < completed_sources {
                "recent"
            } else {
                "refreshing"
            }
        );
    }
    let pending_snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(pending_snapshot["wallet"]["status"], "refreshing");
    assert_eq!(
        pending_snapshot["portfolio_margin_risk"]["status"],
        if completed_sources >= 2 {
            "available"
        } else {
            "refreshing"
        }
    );

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let retained: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();

    for (index, source) in retained.as_array().unwrap().iter().enumerate() {
        assert_eq!(source["receipt_status"], "canceled");
        assert_eq!(source["failure"]["state"], "canceled");
        assert_eq!(
            source["observation"]["generation"],
            if index < completed_sources { 2 } else { 1 }
        );
    }

    delay.store(false, Ordering::Release);
    client.refresh_account_observations().await.unwrap();
    let recovered: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert!(recovered.as_array().unwrap().iter().all(|source| {
        source["receipt_status"] == "recent" && source["observation"]["generation"] == 3
    }));
}

#[rstest]
fn test_account_snapshot_reports_missing_sources_before_refresh() {
    let config = testing::config("https://papi.binance.com");
    let client =
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "missing");
    assert_eq!(snapshot["portfolio_margin_risk"]["status"], "missing");
    assert!(snapshot["wallet"]["value"].is_null());
}

#[tokio::test]
async fn test_snapshot_json_retains_bounds_coverage_and_safe_request_metadata() {
    let server = MockServer::new(testing::quiet).await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let snapshot = client
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap();
    let serialized = snapshot.to_json().unwrap();
    let evidence: Value = serde_json::from_str(&serialized).unwrap();

    assert_eq!(evidence["window_end"], TRADE_TIME * 1_000_000);
    assert_eq!(evidence["mass_status"]["reports_complete"], false);
    assert_eq!(
        evidence["mass_status"]["lookback_start"],
        (TRADE_TIME - 2_000) * 1_000_000
    );
    assert_eq!(evidence["instrument_ids"], json!(["BTCUSDT-PERP.BINANCE"]));
    assert!(!evidence["issues"].as_array().unwrap().is_empty());
    assert!(
        evidence["responses"]
            .as_array()
            .unwrap()
            .iter()
            .all(|response| {
                response["status"] == 200
                    && response["endpoint"].as_str().unwrap().starts_with("/papi/")
            })
    );
    assert!(!serialized.contains(testing::API_KEY));
    assert!(!serialized.contains(testing::API_SECRET));
    assert!(!serialized.contains("signature"));
}

#[tokio::test]
async fn test_partial_account_refresh_retains_failed_source_and_updates_other_sources() {
    let fail = Arc::new(AtomicBool::new(false));
    let trigger = Arc::clone(&fail);
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/account" && trigger.load(Ordering::Acquire) {
            Reply::raw(503, "{}")
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let first: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(first[1]["receipt_status"], "recent");
    fail.store(true, Ordering::Release);
    assert!(client.refresh_account_observations().await.is_err());
    let next: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(next[1]["receipt_status"], "failed");
    assert_eq!(next[1]["failure"]["state"], "failed");
    assert_eq!(
        next[1]["failure"]["reason"],
        "PAPI server failure (status 503)"
    );
    assert_eq!(next[1]["observation"], first[1]["observation"]);
    assert_eq!(next[1]["metadata"], first[1]["metadata"]);
    assert_eq!(
        next[1]["timing"]["collection_span_ns"],
        first[1]["timing"]["collection_span_ns"]
    );
    assert_eq!(next[0]["observation"]["generation"], 2);
    assert_eq!(next[0]["receipt_status"], "recent");
    assert!(next[0]["failure"].is_null());
    assert_eq!(next[2]["observation"]["generation"], 2);
    assert_eq!(next[3]["observation"]["generation"], 2);
    assert_eq!(next[3]["endpoint"], "/papi/v2/um/account");
}

#[tokio::test]
async fn test_account_snapshot_separates_wallet_and_pm_risk_validity() {
    let server = MockServer::new(testing::quiet).await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["account_id"], "BINANCE-PAPI-001");
    assert_eq!(snapshot["trading_authorized"], false);
    assert_eq!(snapshot["wallet"]["status"], "unsupported");
    assert!(snapshot["wallet"]["value"].is_null());
    assert!(
        snapshot["wallet"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|issue| issue
                .as_str()
                .unwrap()
                .contains("USDT: Null PAPI field crossMarginFree"))
    );
    let risk = &snapshot["portfolio_margin_risk"];
    assert_eq!(risk["status"], "available");
    assert!(risk["issues"].as_array().unwrap().is_empty());
    assert_eq!(risk["value"]["endpoint"], "/papi/v1/account");
    assert_eq!(risk["value"]["generation"], 1);
    assert_eq!(risk["value"]["status_recognized"], false);
    assert_eq!(risk["value"]["units"]["account_equity"], "USD");
    assert_eq!(
        risk["value"]["units"]["account_initial_margin"],
        "unverified"
    );
    assert_eq!(
        risk["value"]["account_summary"]["accountEquity"]["value"],
        "1234.12345678"
    );
}

#[tokio::test]
async fn test_account_snapshot_publishes_complete_totals_only_state() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "available");
    assert!(snapshot["wallet"]["issues"].as_array().unwrap().is_empty());
    assert_eq!(snapshot["wallet"]["sources"].as_array().unwrap().len(), 7);
    assert!(snapshot["wallet"]["collection_span_ns"].as_u64().is_some());

    for source in snapshot["wallet"]["sources"].as_array().unwrap() {
        assert_eq!(source["receipt_status"], "recent");
        assert_eq!(source["generation"], 1);
        assert_eq!(source["response_metadata"]["status"], 200);
        assert!(
            source["response_metadata"]["ts_requested"]
                .as_u64()
                .is_some()
        );
        assert!(
            source["response_metadata"]["ts_received"]
                .as_u64()
                .is_some()
        );
    }

    let state = &snapshot["wallet"]["value"];
    assert_eq!(state["account_id"], "BINANCE-PAPI-001");
    assert_eq!(state["account_type"], "MARGIN");
    assert_eq!(state["base_currency"], Value::Null);
    assert_eq!(state["balances"], json!([]));
    assert_eq!(state["margins"], json!([]));
    assert_eq!(state["is_reported"], true);
    assert_eq!(
        state["total_only_balances"],
        json!(["1.00000000 BTC", "-10.00000000 USDT"])
    );
}

#[tokio::test]
async fn wallet_differences_preserve_mixed_scales_at_decimal_limits() {
    let server = MockServer::new(|request| {
        if request.path != "/papi/v1/balance" {
            return testing::quiet(request);
        }
        let mut rows = testing::supported_balances();
        rows[0]["crossMarginFree"] = json!("79228162514264337593543950335");
        rows[0]["crossMarginBorrowed"] = rows[0]["crossMarginFree"].clone();
        rows[0]["crossMarginLocked"] = json!("1");
        rows[0]["crossMarginInterest"] = json!("0.0000000000000000000000000001");
        Reply::json(&rows)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    let assets = &snapshot["wallet"]["value"]["info"]["papi_wallet"]["assets"];
    assert_eq!(
        assets[0]["cross_margin_asset_delta"],
        "0.0000000000000000000000000001"
    );
    assert_eq!(assets[0]["total_wallet_balance_delta"], "0");
    assert_eq!(assets[1]["cross_margin_asset_delta"], Value::Null);
}

#[tokio::test]
async fn test_account_snapshot_supports_united_stables_balance() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/balance" {
            let mut row = testing::supported_balances().as_array().unwrap()[0].clone();
            row["asset"] = json!("U");
            Reply::json(&json!([row]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "available");
    assert_eq!(
        snapshot["wallet"]["value"]["total_only_balances"],
        json!(["1.00000000 U"])
    );
}

#[rstest]
#[case("/papi/v1/cm/positionRisk", json!([{"pair":"BTCUSD","positionAmt":"1"}]), "CM exposure")]
#[case("/papi/v1/cm/openOrders", json!([{"symbol":"BTCUSD_PERP"}]), "CM open orders")]
#[case("/papi/v1/margin/openOrders", json!([{"symbol":"BTCUSDT"}]), "cross-margin open orders")]
#[case("/papi/v1/um/openOrders", json!([{"symbol":"ETHUSDT"}]), "in-scope instrument")]
#[tokio::test]
async fn test_account_snapshot_rejects_unsupported_product_scope(
    #[case] endpoint: &'static str,
    #[case] body: Value,
    #[case] expected: &str,
) {
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else if request.path == endpoint {
            Reply::json(&body)
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "unsupported");
    assert!(snapshot["wallet"]["value"].is_null());
    assert!(
        snapshot["wallet"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|issue| issue.as_str().unwrap().contains(expected))
    );
}

#[rstest]
#[case("borrowed_missing", "Missing PAPI field crossMarginBorrowed")]
#[case("borrowed_null", "Null PAPI field crossMarginBorrowed")]
#[case("interest_invalid", "Invalid PAPI field crossMarginInterest")]
#[case("total_missing", "Missing PAPI field totalWalletBalance")]
#[case("total_null", "Null PAPI field totalWalletBalance")]
#[case("total_invalid", "Invalid PAPI field totalWalletBalance")]
#[case("negative_borrowed", "Negative crossMarginBorrowed")]
#[case("missing_liability_component", "Missing PAPI field crossMarginFree")]
#[case("inexact_total", "loses precision")]
#[tokio::test]
async fn test_account_snapshot_rejects_unavailable_or_inexact_wallet_fields(
    #[case] scenario: &'static str,
    #[case] expected: &'static str,
) {
    let server = MockServer::new(move |request| {
        if request.path != "/papi/v1/balance" {
            return testing::quiet(request);
        }

        let mut rows = testing::supported_balances();
        let row = &mut rows.as_array_mut().unwrap()[0];

        match scenario {
            "borrowed_missing" => {
                row.as_object_mut().unwrap().remove("crossMarginBorrowed");
            }
            "borrowed_null" => row["crossMarginBorrowed"] = Value::Null,
            "interest_invalid" => row["crossMarginInterest"] = json!(false),
            "total_missing" => {
                row.as_object_mut().unwrap().remove("totalWalletBalance");
            }
            "total_null" => row["totalWalletBalance"] = Value::Null,
            "total_invalid" => row["totalWalletBalance"] = json!(1),
            "negative_borrowed" => row["crossMarginBorrowed"] = json!("-1"),
            "missing_liability_component" => {
                row["crossMarginBorrowed"] = json!("1");
                row.as_object_mut().unwrap().remove("crossMarginFree");
            }
            "inexact_total" => row["totalWalletBalance"] = json!("1.000000001"),
            _ => unreachable!(),
        }

        Reply::json(&rows)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "unsupported");
    assert!(snapshot["wallet"]["value"].is_null());
    assert!(
        snapshot["wallet"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|issue| issue.as_str().unwrap().contains(expected)),
        "{scenario}"
    );
}

#[rstest]
#[case(
    "/papi/v2/um/account",
    json!({"assets":[],"positions":[{"symbol":"ETHUSDT","positionSide":"BOTH","positionAmt":"1"}]}),
    "in-scope instrument"
)]
#[case(
    "/papi/v1/cm/positionRisk",
    json!([{"positionAmt":"0"}]),
    "no valid pair or symbol"
)]
#[case(
    "/papi/v1/cm/positionRisk",
    json!([{"pair":"BTC USD","positionAmt":"0"}]),
    "invalid pair or symbol"
)]
#[case(
    "/papi/v1/cm/positionRisk",
    json!([{"pair":"BTCUSD","positionAmt":0}]),
    "Invalid PAPI field positionAmt"
)]
#[tokio::test]
async fn test_account_snapshot_rejects_ambiguous_scope_rows(
    #[case] endpoint: &'static str,
    #[case] body: Value,
    #[case] expected: &'static str,
) {
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else if request.path == endpoint {
            Reply::json(&body)
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "unsupported");
    assert!(snapshot["wallet"]["value"].is_null());
    assert!(
        snapshot["wallet"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|issue| issue.as_str().unwrap().contains(expected))
    );
}

#[tokio::test]
async fn test_account_snapshot_preserves_positive_negative_and_zero_totals() {
    let server = MockServer::new(|request| {
        if request.path != "/papi/v1/balance" {
            return testing::quiet(request);
        }

        let mut rows = testing::supported_balances();
        let mut zero = rows.as_array().unwrap()[0].clone();
        zero["asset"] = json!("ETH");
        zero["totalWalletBalance"] = json!("0.00000000");
        zero["crossMarginAsset"] = json!("0.00000000");
        rows.as_array_mut().unwrap().push(zero);
        Reply::json(&rows)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "available");
    assert_eq!(
        snapshot["wallet"]["value"]["total_only_balances"],
        json!(["1.00000000 BTC", "-10.00000000 USDT", "0.00000000 ETH"])
    );
}

#[rstest]
#[case("/papi/v1/account", "available", "failed")]
#[case("/papi/v1/balance", "failed", "available")]
#[tokio::test]
async fn test_wallet_and_risk_source_failures_are_independent(
    #[case] failed_endpoint: &'static str,
    #[case] wallet_status: &'static str,
    #[case] risk_status: &'static str,
) {
    let server = MockServer::new(move |request| {
        if request.path == failed_endpoint {
            Reply::raw(503, "{}")
        } else if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    assert!(client.refresh_account_observations().await.is_err());
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], wallet_status);
    assert_eq!(snapshot["portfolio_margin_risk"]["status"], risk_status);
    assert_eq!(
        snapshot["wallet"]["value"].is_object(),
        wallet_status == "available"
    );
    assert_eq!(
        snapshot["portfolio_margin_risk"]["value"].is_object(),
        risk_status == "available"
    );
}

#[tokio::test]
async fn test_snapshot_marks_stale_canceled_and_overlong_collections() {
    let server = MockServer::new(|request| {
        let mut reply = if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else {
            testing::quiet(request)
        };

        if request.path == "/papi/v1/balance" {
            reply.delay = Duration::from_millis(2);
        }
        reply
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();

    let overlong: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_nanos(1))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(overlong["wallet"]["status"], "inconsistent");
    assert!(overlong["wallet"]["value"].is_null());

    std::thread::sleep(Duration::from_millis(1));
    let stale: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_nanos(1), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(stale["wallet"]["status"], "stale");
    assert_eq!(stale["portfolio_margin_risk"]["status"], "stale");

    client.cancel();
    let canceled: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(canceled["wallet"]["status"], "canceled");
    assert_eq!(canceled["portfolio_margin_risk"]["status"], "canceled");
    assert!(canceled["wallet"]["value"].is_null());
}

#[tokio::test]
async fn test_snapshot_detects_retained_sources_from_different_generations() {
    let fail = Arc::new(AtomicBool::new(false));
    let trigger = Arc::clone(&fail);
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/balance" && trigger.load(Ordering::Acquire) {
            Reply::raw(503, "{}")
        } else if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    fail.store(true, Ordering::Release);
    assert!(client.refresh_account_observations().await.is_err());
    let snapshot: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["wallet"]["status"], "failed");
    assert!(
        snapshot["wallet"]["issues"]
            .as_array()
            .unwrap()
            .iter()
            .any(|issue| issue.as_str().unwrap().contains("different generations"))
    );
    assert!(snapshot["wallet"]["value"].is_null());
}

#[tokio::test]
async fn test_risk_values_change_without_changing_wallet_totals() {
    let changed = Arc::new(AtomicBool::new(false));
    let trigger = Arc::clone(&changed);
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/balance" {
            Reply::json(&testing::supported_balances())
        } else if request.path == "/papi/v1/account" && trigger.load(Ordering::Acquire) {
            let mut summary: Value =
                serde_json::from_str(include_str!("../../test_data/observations/account.json"))
                    .unwrap();
            summary["accountEquity"] = json!("2234.12345678");
            Reply::json(&summary)
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let before: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    changed.store(true, Ordering::Release);
    client.refresh_account_observations().await.unwrap();
    let after: Value = serde_json::from_str(
        &client
            .account_snapshot_json(Duration::from_secs(30), Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        before["wallet"]["value"]["total_only_balances"],
        after["wallet"]["value"]["total_only_balances"]
    );
    assert_ne!(
        before["portfolio_margin_risk"]["value"]["account_summary"]["accountEquity"],
        after["portfolio_margin_risk"]["value"]["account_summary"]["accountEquity"]
    );
    assert_eq!(after["portfolio_margin_risk"]["value"]["generation"], 2);
}

#[rstest]
#[case(Duration::ZERO, Duration::from_secs(1), "receipt age")]
#[case(Duration::from_secs(1), Duration::ZERO, "collection span")]
fn test_account_snapshot_requires_positive_bounds(
    #[case] age: Duration,
    #[case] span: Duration,
    #[case] expected: &str,
) {
    let config = testing::config("https://papi.binance.com");
    let client =
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
    let e = client.account_snapshot_json(age, span).unwrap_err();
    assert!(e.to_string().contains(expected));
}

#[tokio::test]
async fn test_cancel_invalidates_retained_receipts_and_future_refreshes() {
    let server = MockServer::new(testing::quiet).await;
    let client = testing::client(&server, &["BTCUSDT"]);
    client.refresh_account_observations().await.unwrap();
    let before: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();
    client.clone().cancel();
    let after: Value = serde_json::from_str(
        &client
            .account_observations_json(Duration::from_secs(30))
            .unwrap(),
    )
    .unwrap();

    for (prior, canceled) in before
        .as_array()
        .unwrap()
        .iter()
        .zip(after.as_array().unwrap())
    {
        assert_eq!(canceled["receipt_status"], "canceled");
        assert_eq!(canceled["failure"]["state"], "canceled");
        assert_eq!(canceled["observation"], prior["observation"]);
        assert_eq!(canceled["metadata"], prior["metadata"]);
        assert!(canceled["timing"]["receipt_age_ns"].as_u64().is_some());
        assert!(canceled["timing"]["collection_span_ns"].as_u64().is_some());
    }

    let e = client.refresh_account_observations().await.unwrap_err();
    assert_eq!(
        e.downcast_ref::<PapiHttpError>(),
        Some(&PapiHttpError::Canceled)
    );
    assert_eq!(server.requests().len(), 9);
}

#[rstest]
fn test_zero_receipt_age_fails_without_network_access() {
    let config = testing::config("https://papi.binance.com");
    let client =
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
    let e = client
        .account_observations_json(Duration::ZERO)
        .unwrap_err();
    assert_eq!(e.to_string(), "PAPI maximum receipt age must be positive");
}

#[rstest]
#[case("http://example.com")]
#[case("https://user:secret@example.com")]
#[case("https://example.com/?signature=secret")]
#[case("https://example.com/private")]
fn test_invalid_origins_fail_before_transport(#[case] url: &str) {
    let config = testing::config(url);
    let e =
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap_err();
    assert!(!e.to_string().contains("secret"));
}

#[rstest]
fn test_construction_accepts_optional_metadata_and_redacts_credentials() {
    let config = testing::config("https://papi.binance.com");
    let rendered = format!("{config:?}");
    assert!(!rendered.contains(testing::API_KEY));
    assert!(!rendered.contains(testing::API_SECRET));
    assert!(BinancePapiReadOnlyClient::new(&config, vec![]).is_ok());
    assert!(
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT"); 2]).is_err()
    );
    let client =
        BinancePapiReadOnlyClient::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
    assert!(!format!("{client:?}").contains(testing::API_KEY));
}

#[rstest]
#[case(json!({"dualSidePosition": true}))]
#[case(json!({"dualSidePosition": null}))]
#[case(json!({}))]
#[case(json!([false]))]
#[tokio::test]
async fn test_position_mode_must_be_explicitly_one_way(#[case] mode: Value) {
    let server = MockServer::new(move |request| {
        if request.path.ends_with("/positionSide/dual") {
            Reply::json(&mode)
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    assert!(client.generate_position_status_reports(None).await.is_err());
    assert_eq!(server.requests().len(), 1);
}

#[tokio::test]
async fn test_scoped_empty_and_explicit_zero_positions_are_flat_reports() {
    let missing = Arc::new(AtomicBool::new(true));
    let state = Arc::clone(&missing);
    let server = MockServer::new(move |request| {
        if request.path.ends_with("/positionRisk") && state.load(Ordering::Acquire) {
            Reply::json(&json!([]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let reports = client
        .generate_position_status_reports(Some(InstrumentId::from("BTCUSDT-PERP.BINANCE")))
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].position_side, PositionSide::Flat);
    assert_eq!(
        reports[0].quantity.as_decimal(),
        rust_decimal_macros::dec!(0)
    );
    missing.store(false, Ordering::Release);
    let reports = client
        .generate_position_status_reports(Some(InstrumentId::from("BTCUSDT-PERP.BINANCE")))
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].position_side, PositionSide::Flat);
    assert_eq!(
        reports[0].quantity.as_decimal(),
        rust_decimal_macros::dec!(0)
    );
}

#[tokio::test]
async fn test_client_order_lookup_without_venue_id_and_mismatch_detection() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/order" {
            Reply::json(&testing::order())
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let instrument = InstrumentId::from("BTCUSDT-PERP.BINANCE");
    let report = client
        .generate_order_status_report(instrument, None, Some("abc".into()))
        .await
        .unwrap();
    assert_eq!(report.venue_order_id.as_str(), "PAPI:O:BTCUSDT:270093109");
    let requests = server.requests();
    assert_eq!(requests[1].params["origClientOrderId"], "abc");
    assert!(!requests[1].params.contains_key("orderId"));
    assert!(
        client
            .generate_order_status_report(instrument, Some("PAPI:O:BTCUSDT:99".into()), None)
            .await
            .is_err()
    );
}

#[rstest]
#[case(400, -2013)]
#[case(404, -2013)]
#[case(401, -2015)]
#[tokio::test]
async fn test_failed_or_expired_lookup_never_returns_absence(
    #[case] status: u16,
    #[case] code: i64,
) {
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/um/order" {
            Reply::raw(status, format!(r#"{{"code":{code},"msg":"missing"}}"#))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    assert!(
        client
            .generate_order_status_report(
                InstrumentId::from("BTCUSDT-PERP.BINANCE"),
                Some("PAPI:O:BTCUSDT:99".into()),
                None,
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_mass_status_scans_closed_only_symbols_and_declares_unverified_history() {
    let server = MockServer::new(|request| {
        if request.params.get("symbol").map(String::as_str) == Some("BTCUSDT") {
            match request.path.as_str() {
                "/papi/v1/um/allOrders" => return Reply::json(&json!([testing::filled_order()])),
                "/papi/v1/um/userTrades" => return Reply::json(&json!([testing::trade()])),
                _ => {}
            }
        }
        testing::quiet(request)
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT", "BNBUSDT"]);
    let start = ms(TRADE_TIME - 2_000);
    let snapshot = client
        .generate_mass_status(start, ms(TRADE_TIME + 1))
        .await
        .unwrap();
    assert!(!snapshot.mass_status.reports_complete());
    assert_eq!(snapshot.mass_status.lookback_start(), Some(start));
    assert_eq!(snapshot.mass_status.order_reports().len(), 1);
    assert_eq!(
        snapshot
            .mass_status
            .fill_reports()
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        1
    );
    assert_eq!(snapshot.mass_status.position_reports().len(), 2);
    assert_eq!(snapshot.instrument_ids.len(), 2);
    assert_eq!(snapshot.issues.len(), 1);

    for symbol in ["BTCUSDT", "BNBUSDT"] {
        for path in [
            "/papi/v1/um/allOrders",
            "/papi/v1/um/algo/allAlgoOrders",
            "/papi/v1/um/userTrades",
        ] {
            assert!(
                server
                    .requests()
                    .iter()
                    .any(|r| r.path == path && r.params["symbol"] == symbol)
            );
        }
    }
}

#[tokio::test]
async fn test_old_active_order_ignores_history_lower_bound() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/openOrders" {
            Reply::json(&json!([testing::order()]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let start = ms(TRADE_TIME);
    let snapshot = client
        .generate_mass_status(start, ms(TRADE_TIME + 1))
        .await
        .unwrap();
    let reports = snapshot.mass_status.order_reports();
    assert_eq!(reports.len(), 1);
    assert!(reports.values().next().unwrap().ts_accepted < start);
    assert!(
        server
            .requests()
            .iter()
            .filter(|r| r.path.ends_with("/openOrders"))
            .all(|r| !r.params.contains_key("startTime"))
    );
}

#[tokio::test]
async fn test_fills_backfill_orders_older_than_the_window() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/um/userTrades" => Reply::json(&json!([testing::trade()])),
        "/papi/v1/um/order" => {
            let mut row = testing::filled_order();
            row["time"] = json!(TRADE_TIME - 86_400_000);
            Reply::json(&row)
        }
        _ => testing::quiet(request),
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let snapshot = client
        .generate_mass_status(ms(TRADE_TIME - 1), ms(TRADE_TIME))
        .await
        .unwrap();
    assert_eq!(snapshot.mass_status.order_reports().len(), 1);
    assert_eq!(snapshot.mass_status.fill_reports().len(), 1);
    let request = server
        .requests()
        .into_iter()
        .find(|r| r.path == "/papi/v1/um/order")
        .unwrap();
    assert_eq!(request.params["orderId"], "270093109");
    assert!(!request.params.contains_key("startTime"));
}

#[rstest]
#[case::late_fill(false)]
#[case::same_millisecond_partial_fill(true)]
#[tokio::test]
async fn stale_order_history_is_refreshed_once_for_all_its_fills(#[case] partial: bool) {
    let server = MockServer::new(move |request| match request.path.as_str() {
        "/papi/v1/um/allOrders" => {
            let mut order = testing::order();

            if partial {
                order["status"] = json!("PARTIALLY_FILLED");
                order["executedQty"] = json!("0.005");
                order["avgPrice"] = json!("28511.00");
                order["updateTime"] = json!(TRADE_TIME);
            }
            Reply::json(&json!([order]))
        }
        "/papi/v1/um/userTrades" => {
            let mut first = testing::trade();
            first["qty"] = json!("0.005");
            let mut second = first.clone();
            second["id"] = json!(67880590);
            Reply::json(&json!([first, second]))
        }
        "/papi/v1/um/order" => Reply::json(&testing::filled_order()),
        _ => testing::quiet(request),
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap();
    let orders = snapshot.mass_status.order_reports();
    let order = orders.values().next().unwrap();
    assert_eq!(order.order_status, OrderStatus::Filled);
    assert_eq!(order.ts_last, ms(TRADE_TIME));
    assert_eq!(
        snapshot.mass_status.fill_reports()[&order.venue_order_id].len(),
        2
    );
    let lookups: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|r| r.path == "/papi/v1/um/order")
        .collect();
    assert_eq!(lookups.len(), 1);
    assert_eq!(lookups[0].params["symbol"], "BTCUSDT");
    assert_eq!(lookups[0].params["orderId"], "270093109");
}

#[tokio::test]
async fn test_missing_linked_order_fails_instead_of_inventing_a_lifecycle() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/userTrades" {
            Reply::json(&json!([testing::trade()]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    assert!(
        client
            .generate_mass_status(ms(TRADE_TIME - 1), ms(TRADE_TIME))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_history_failure_preserves_current_reports_with_explicit_incompleteness() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/um/openOrders" => Reply::json(&json!([testing::order()])),
        "/papi/v1/um/allOrders" => Reply::raw(503, "{}"),
        _ => testing::quiet(request),
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap();
    assert!(!snapshot.mass_status.reports_complete());
    assert_eq!(snapshot.mass_status.order_reports().len(), 1);
    assert_eq!(snapshot.issues.len(), 2);
    assert!(snapshot.issues[1].contains("/papi/v1/um/allOrders"));
}

#[tokio::test]
async fn test_commission_failure_is_fatal_even_with_other_incomplete_history() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/um/allOrders" => Reply::raw(503, "{}"),
        "/papi/v1/um/userTrades" => {
            let mut trade = testing::trade();
            trade.as_object_mut().unwrap().remove("commission");
            Reply::json(&json!([trade]))
        }
        _ => testing::quiet(request),
    })
    .await;
    let e = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap_err();
    assert!(e.is::<PapiCommissionError>());
}

#[tokio::test]
async fn test_current_source_failure_and_cancellation_cannot_return_empty_success() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/openOrders" {
            Reply::raw(503, "{}")
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT"]);
    assert!(
        client
            .generate_open_order_status_reports(None)
            .await
            .is_err()
    );
    let clone = client.clone();
    clone.cancel();
    let before = server.requests().len();
    let e = client
        .generate_position_status_reports(None)
        .await
        .unwrap_err();
    assert_eq!(
        e.downcast_ref::<PapiHttpError>(),
        Some(&PapiHttpError::Canceled)
    );
    assert_eq!(server.requests().len(), before);
}

#[tokio::test]
async fn test_full_pages_are_bisected_and_deduplicated_without_timestamp_gaps() {
    let start_ms = TRADE_TIME - 10_000;
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/um/allOrders" {
            let lo: u64 = request.params["startTime"].parse().unwrap();
            let hi: u64 = request.params["endTime"].parse().unwrap();
            let rows: Vec<_> = (0..1_001_u64)
                .filter(|i| (lo..=hi).contains(&(start_ms + i)))
                .take(1_000)
                .map(|i| {
                    let mut row = testing::order();
                    row["orderId"] = json!(i + 1);
                    row["clientOrderId"] = json!(format!("page-{i}"));
                    row["status"] = json!("CANCELED");
                    row["time"] = json!(start_ms + i);
                    row["updateTime"] = row["time"].clone();
                    row
                })
                .collect();
            Reply::json(&json!(rows))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(start_ms), ms(start_ms + 1_000))
        .await
        .unwrap();
    assert_eq!(snapshot.mass_status.order_reports().len(), 1_001);
    assert_eq!(snapshot.issues.len(), 1);
    let requests: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|r| r.path == "/papi/v1/um/allOrders")
        .collect();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].params["startTime"], start_ms.to_string());
    assert_eq!(
        requests[2].params["endTime"],
        (start_ms + 1_000).to_string()
    );
    assert_eq!(
        requests[1].params["endTime"].parse::<u64>().unwrap() + 1,
        requests[2].params["startTime"].parse::<u64>().unwrap()
    );
}

#[tokio::test]
async fn test_single_millisecond_saturation_is_explicitly_incomplete() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/allOrders" {
            let rows: Vec<_> = (1..=1_000)
                .map(|id| {
                    let mut row = testing::order();
                    row["orderId"] = json!(id);
                    row["clientOrderId"] = json!(format!("saturated-{id}"));
                    row["time"] = json!(TRADE_TIME);
                    row["updateTime"] = json!(TRADE_TIME);
                    row
                })
                .collect();
            Reply::json(&json!(rows))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME), ms(TRADE_TIME))
        .await
        .unwrap();
    assert!(!snapshot.mass_status.reports_complete());
    assert!(
        snapshot
            .issues
            .iter()
            .any(|s| s.contains("saturated millisecond"))
    );
}

#[tokio::test]
async fn test_large_windows_use_fixed_subwindows_shorter_than_seven_days() {
    let server = MockServer::new(testing::quiet).await;
    let end = TRADE_TIME;
    let start = end - 8 * 86_400_000;
    testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(start), ms(end))
        .await
        .unwrap();
    let requests: Vec<_> = server
        .requests()
        .into_iter()
        .filter(|r| r.path == "/papi/v1/um/userTrades")
        .collect();
    assert_eq!(requests.len(), 2);

    for request in &requests {
        assert!(!request.params.contains_key("fromId"));
        assert!(
            request.params["endTime"].parse::<u64>().unwrap()
                - request.params["startTime"].parse::<u64>().unwrap()
                < 7 * 86_400_000
        );
        assert_eq!(request.params["limit"], "1000");
    }

    assert_eq!(
        requests[0].params["endTime"].parse::<u64>().unwrap() + 1,
        requests[1].params["startTime"].parse::<u64>().unwrap()
    );
}

#[tokio::test]
async fn test_exact_nanosecond_history_filter_excludes_enclosing_millisecond() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/userTrades" {
            Reply::json(&json!([testing::trade()]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(
            UnixNanos::from(ms(TRADE_TIME).as_u64() + 1),
            ms(TRADE_TIME + 1),
        )
        .await
        .unwrap();
    assert!(snapshot.mass_status.fill_reports().is_empty());
    assert!(
        !server
            .requests()
            .iter()
            .any(|r| r.path == "/papi/v1/um/order")
    );
}

#[tokio::test]
async fn test_request_and_row_budgets_bound_the_entire_collection() {
    let server = MockServer::new(testing::quiet).await;
    let mut config = testing::config(&server.url);
    config.max_requests = 3;
    let client = BinancePapiReadOnlyClient::from_parts(
        &config,
        vec![testing::instrument("BTCUSDT")],
        testing::gate(),
        Arc::new(AtomicTime::new(false, ms(1_800_000_000_000))),
    )
    .unwrap();
    let e = client
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap_err();
    assert_eq!(
        e.downcast_ref::<PapiHttpError>(),
        Some(&PapiHttpError::Budget)
    );
    assert_eq!(server.requests().len(), 3);
}

#[tokio::test]
async fn paged_rebuild_collects_all_trades_after_request_and_row_budget_exhaustion() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/um/allOrders" => Reply::json(&json!([testing::filled_order()])),
        "/papi/v1/um/userTrades" => {
            let lo: u64 = request.params["startTime"].parse().unwrap();
            let hi: u64 = request.params["endTime"].parse().unwrap();
            let limit: usize = request.params["limit"].parse().unwrap();
            let trades: Vec<_> = (0..10_u64)
                .filter(|i| (lo..=hi).contains(&(TRADE_TIME - i)))
                .take(limit)
                .map(|i| {
                    let mut trade = testing::trade();
                    trade["id"] = json!(100 + i);
                    trade["time"] = json!(TRADE_TIME - i);
                    trade["qty"] = json!("0.001");
                    trade
                })
                .collect();
            Reply::json(&json!(trades))
        }
        _ => testing::quiet(request),
    })
    .await;
    let mut config = testing::config(&server.url);
    config.max_requests = 3;
    config.max_rows = 4;
    let client = BinancePapiReadOnlyClient::from_parts(
        &config,
        vec![testing::instrument("BTCUSDT")],
        testing::gate(),
        Arc::new(AtomicTime::new(false, ms(1_800_000_000_000))),
    )
    .unwrap();
    let start = ms(TRADE_TIME - 1_000);
    let end = ms(TRADE_TIME);
    let error = client
        .collect_mass_status(start, end, true)
        .await
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<PapiHttpError>(),
        Some(&PapiHttpError::Budget)
    );
    let result = client.rebuild_mass_status(start, end).await.unwrap();
    let fills = result.mass_status.fill_reports();
    let trades = fills.values().next().unwrap();
    assert_eq!(trades.len(), 10);
    assert_eq!(
        trades
            .iter()
            .map(|fill| fill.last_qty.as_decimal())
            .sum::<rust_decimal::Decimal>(),
        rust_decimal_macros::dec!(0.010)
    );
}

#[rstest]
#[case(true)]
#[case(false)]
#[tokio::test]
async fn test_client_order_ids_must_be_unique_across_symbols(#[case] mass_status: bool) {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/openOrders" {
            let symbols = request.params.get("symbol").map_or_else(
                || vec!["BTCUSDT", "ETHUSDT"],
                |symbol| vec![symbol.as_str()],
            );
            let rows: Vec<_> = symbols
                .into_iter()
                .map(|symbol| {
                    let mut row = testing::order();
                    row["symbol"] = json!(symbol);
                    row
                })
                .collect();
            Reply::json(&json!(rows))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let client = testing::client(&server, &["BTCUSDT", "ETHUSDT"]);
    let result = if mass_status {
        client
            .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
            .await
            .map(|_| ())
    } else {
        client
            .generate_open_order_status_reports(None)
            .await
            .map(|_| ())
    };
    assert!(
        result
            .unwrap_err()
            .is::<crate::reports::history::PapiConsistencyError>()
    );
}

#[tokio::test]
async fn test_same_numeric_order_ids_remain_distinct_across_symbols_and_families() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/um/openOrders" => {
            let mut row = testing::order();
            row["symbol"] = json!(request.params["symbol"]);
            row["orderId"] = json!(42);
            row["clientOrderId"] = json!(format!("ordinary-{}", request.params["symbol"]));
            Reply::json(&json!([row]))
        }
        "/papi/v1/um/algo/openAlgoOrders" => {
            let mut row = testing::algo();
            row["symbol"] = json!(request.params["symbol"]);
            row["algoId"] = json!(42);
            row["clientAlgoId"] = json!(format!("algo-{}", request.params["symbol"]));
            Reply::json(&json!([row]))
        }
        _ => testing::quiet(request),
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT", "ETHUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap();
    let reports = snapshot.mass_status.order_reports();
    assert_eq!(reports.len(), 4);

    for symbol in ["BTCUSDT", "ETHUSDT"] {
        for family in ["O", "A"] {
            assert!(
                reports
                    .keys()
                    .any(|id| id.as_str() == format!("PAPI:{family}:{symbol}:42"))
            );
        }
    }
}

#[rstest]
#[case("FINISHED", "FILLED", "0.010", OrderStatus::Filled)]
#[case("FINISHED", "CANCELED", "0.005", OrderStatus::Canceled)]
#[case("TRIGGERED", "PARTIALLY_FILLED", "0.005", OrderStatus::PartiallyFilled)]
#[tokio::test]
async fn test_algo_parent_child_and_fills_form_one_lifecycle(
    #[case] algo_status: &'static str,
    #[case] child_status: &'static str,
    #[case] filled: &'static str,
    #[case] expected: OrderStatus,
) {
    let server = MockServer::new(move |request| {
        let (mut parent, mut child) = testing::triggered_algo();
        parent["algoStatus"] = json!(algo_status);
        child["status"] = json!(child_status);
        child["executedQty"] = json!(filled);
        match request.path.as_str() {
            "/papi/v1/um/algo/allAlgoOrders" => Reply::json(&json!([parent])),
            "/papi/v1/um/allOrders" => Reply::json(&json!([child])),
            "/papi/v1/um/order" => Reply::json(&child),
            "/papi/v1/um/userTrades" => {
                let mut trade = testing::trade();
                trade["qty"] = json!(filled);
                Reply::json(&json!([trade]))
            }
            _ => testing::quiet(request),
        }
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap();
    let orders = snapshot.mass_status.order_reports();
    let fills = snapshot.mass_status.fill_reports();
    assert_eq!(orders.len(), 1);
    assert_eq!(fills.len(), 1);
    let order = orders.values().next().unwrap();
    let fill = &fills[&order.venue_order_id][0];
    assert_eq!(order.venue_order_id.as_str(), "PAPI:A:BTCUSDT:2146760");
    assert_eq!(order.order_status, expected);
    assert_eq!(
        order.client_order_id.unwrap().as_str(),
        "6B2I9XVcJpCjqPAJ4YoFX7"
    );
    assert_eq!(order.filled_qty.as_decimal(), filled.parse().unwrap());
    assert_eq!(order.ts_triggered, Some(ms(TRADE_TIME - 750)));
    assert_eq!(fill.venue_order_id, order.venue_order_id);
    assert_eq!(fill.client_order_id, order.client_order_id);
    assert_eq!(fill.last_qty, order.filled_qty);
    assert_eq!(fills[&order.venue_order_id].len(), 1);
    assert!(!snapshot.mass_status.reports_complete());
}

#[tokio::test]
async fn test_open_algo_fetches_parent_link_and_child_without_a_second_order() {
    let server = MockServer::new(|request| {
        let (mut parent, mut child) = testing::triggered_algo();
        parent["algoStatus"] = json!("TRIGGERED");
        child["status"] = json!("NEW");
        child["executedQty"] = json!("0");
        child["avgPrice"] = json!("0");

        match request.path.as_str() {
            "/papi/v1/um/algo/openAlgoOrders" => {
                parent.as_object_mut().unwrap().remove("actualOrderId");
                Reply::json(&json!([parent]))
            }
            "/papi/v1/um/algo/allAlgoOrders" => Reply::json(&json!([parent, parent])),
            "/papi/v1/um/openOrders" => Reply::json(&json!([child])),
            "/papi/v1/um/order" => Reply::json(&child),
            _ => testing::quiet(request),
        }
    })
    .await;
    let reports = testing::client(&server, &["BTCUSDT"])
        .generate_open_order_status_reports(None)
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id.as_str(), "PAPI:A:BTCUSDT:2146760");
    assert_eq!(reports[0].order_status, OrderStatus::Accepted);
    assert_eq!(
        reports[0].filled_qty.as_decimal(),
        rust_decimal_macros::dec!(0)
    );
    let requests = server.requests();
    let parent = requests
        .iter()
        .find(|r| r.path == "/papi/v1/um/algo/allAlgoOrders")
        .unwrap();
    assert_eq!(parent.params["algoId"], "2146760");
    assert!(!parent.params.contains_key("startTime"));
    assert!(
        requests
            .iter()
            .any(|r| r.path == "/papi/v1/um/order" && r.params["orderId"] == "270093109")
    );
}

#[rstest]
#[case("missing_child")]
#[case("mismatched_child")]
#[case("shared_child")]
#[case("fill_before_trigger")]
#[case("fill_after_child_update")]
#[case("excess_fill_quantity")]
#[tokio::test]
async fn test_contradictory_algo_lifecycles_fail(#[case] scenario: &'static str) {
    let server = MockServer::new(move |request| {
        let (parent, mut child) = testing::triggered_algo();

        match request.path.as_str() {
            "/papi/v1/um/algo/allAlgoOrders" => {
                if scenario == "shared_child" {
                    let mut second = parent.clone();
                    second["algoId"] = json!(2146761);
                    second["clientAlgoId"] = json!("another-parent");
                    Reply::json(&json!([parent, second]))
                } else {
                    Reply::json(&json!([parent]))
                }
            }
            "/papi/v1/um/order" if scenario != "missing_child" => {
                if scenario == "mismatched_child" {
                    child["orderId"] = json!(99);
                }

                if scenario == "fill_after_child_update" {
                    child["updateTime"] = json!(TRADE_TIME - 1);
                }
                Reply::json(&child)
            }
            "/papi/v1/um/userTrades" => {
                let mut trade = testing::trade();
                if scenario == "fill_before_trigger" {
                    trade["time"] = json!(TRADE_TIME - 1_000);
                }

                if scenario == "excess_fill_quantity" {
                    trade["qty"] = json!("0.020");
                }
                Reply::json(&json!([trade]))
            }
            _ => testing::quiet(request),
        }
    })
    .await;
    assert!(
        testing::client(&server, &["BTCUSDT"])
            .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn test_invalid_venue_fails_before_any_request() {
    let server = MockServer::new(testing::quiet).await;
    let client = testing::client(&server, &["BTCUSDT"]);
    let outside = Some(InstrumentId::from("ETHUSDT-PERP.BYBIT"));
    assert!(
        client
            .generate_open_order_status_reports(outside)
            .await
            .is_err()
    );
    assert!(
        client
            .generate_position_status_reports(outside)
            .await
            .is_err()
    );
    assert!(server.requests().is_empty());
}

#[rstest]
#[case::identical(None)]
#[case::different_quantity(Some(("positionAmt", json!("0.003"))))]
#[case::different_side(Some(("positionSide", json!("LONG"))))]
#[case::different_price(Some(("entryPrice", json!("28512.00"))))]
#[case::different_time(Some(("updateTime", json!(TRADE_TIME))))]
#[case::different_symbol(Some(("symbol", json!("ETHUSDT"))))]
#[tokio::test]
async fn scoped_position_duplicates_require_identical_evidence(
    #[case] change: Option<(&'static str, Value)>,
) {
    let mut position = testing::position("BTCUSDT");
    position["positionAmt"] = json!("0.002");
    position["entryPrice"] = json!("28511.00");
    let mut other = position.clone();
    let conflict = change.is_some();
    if let Some((field, value)) = change {
        other[field] = value;
    }
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/um/positionRisk" {
            Reply::json(&json!([position, other]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let result = testing::client(&server, &["BTCUSDT"])
        .generate_position_status_reports(Some(InstrumentId::from("BTCUSDT-PERP.BINANCE")))
        .await;

    if conflict {
        let e = result.unwrap_err();
        assert!(e.is::<crate::reports::history::PapiConsistencyError>());
        assert!(e.to_string().contains("positionRisk"));
    } else {
        let positions = result.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].position_side, PositionSide::Long);
        assert_eq!(
            positions[0].quantity.as_decimal(),
            rust_decimal_macros::dec!(0.002)
        );
    }
}

#[tokio::test]
async fn observation_decode_failure_does_not_mask_permission_failure() {
    let server = MockServer::new(|request| match request.path.as_str() {
        "/papi/v1/balance" => Reply::raw(403, r#"{"code":-2015,"msg":"Invalid permissions"}"#),
        "/papi/v1/account" => Reply::json(&json!([false])),
        _ => testing::quiet(request),
    })
    .await;
    let e = testing::client(&server, &["BTCUSDT"])
        .refresh_account_observations()
        .await
        .unwrap_err();
    assert!(matches!(
        e.downcast_ref::<PapiHttpError>(),
        Some(PapiHttpError::Authentication { .. })
    ));
    assert!(e.to_string().contains("/papi/v1/account"));
}

#[rstest]
#[case(json!({}))]
#[case(json!([testing::position("ETHUSDT")]))]
#[case(json!([{"symbol":"BTCUSDT", "positionSide":"LONG", "positionAmt":"1", "entryPrice":"28511", "updateTime":TRADE_TIME}]))]
#[tokio::test]
async fn test_invalid_position_coverage_never_synthesizes_flat(#[case] response: Value) {
    let server = MockServer::new(move |request| {
        if request.path == "/papi/v1/um/positionRisk" {
            Reply::json(&response)
        } else {
            testing::quiet(request)
        }
    })
    .await;
    assert!(
        testing::client(&server, &["BTCUSDT"])
            .generate_position_status_reports(Some(InstrumentId::from("BTCUSDT-PERP.BINANCE")))
            .await
            .is_err()
    );
}

#[rstest]
#[case::open_orders("/papi/v1/um/openOrders")]
#[case::order_history("/papi/v1/um/allOrders")]
#[case::open_algos("/papi/v1/um/algo/openAlgoOrders")]
#[case::algo_history("/papi/v1/um/algo/allAlgoOrders")]
#[tokio::test]
async fn test_duplicate_orders_require_identical_contents(#[case] endpoint: &'static str) {
    for conflict in [false, true] {
        let server = MockServer::new(move |request| {
            if request.path == endpoint {
                let row = if endpoint.contains("/algo/") {
                    let mut row = testing::algo();
                    row["symbol"] = json!("BTCUSDT");
                    row["createTime"] = json!(TRADE_TIME - 1_000);
                    row["updateTime"] = row["createTime"].clone();
                    row
                } else {
                    testing::order()
                };
                let mut duplicate = row.clone();

                if conflict {
                    duplicate["price"] = json!("123.45");
                }
                Reply::json(&json!([row, duplicate]))
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let result = testing::client(&server, &["BTCUSDT"])
            .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
            .await;

        if conflict {
            let e = result.unwrap_err();
            assert!(
                e.is::<crate::reports::history::PapiConsistencyError>(),
                "{e}"
            );
            assert!(e.to_string().contains("fingerprint="));
        } else {
            assert_eq!(result.unwrap().mass_status.order_reports().len(), 1);
        }
    }
}

#[tokio::test]
async fn test_nonprogressing_pages_end_with_explicit_coverage_failure() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/allOrders" {
            let rows: Vec<_> = (1..=1_000)
                .map(|id| {
                    let mut row = testing::order();
                    row["orderId"] = json!(id);
                    row["clientOrderId"] = json!(format!("stuck-{id}"));
                    row["time"] = json!(TRADE_TIME);
                    row["updateTime"] = json!(TRADE_TIME);
                    row
                })
                .collect();
            Reply::json(&json!(rows))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let snapshot = testing::client(&server, &["BTCUSDT"])
        .generate_mass_status(ms(TRADE_TIME - 1), ms(TRADE_TIME))
        .await
        .unwrap();
    assert!(!snapshot.mass_status.reports_complete());
    assert!(
        snapshot
            .issues
            .iter()
            .any(|issue| issue.contains("nonprogressing page"))
    );
    assert_eq!(
        server
            .requests()
            .iter()
            .filter(|r| r.path == "/papi/v1/um/allOrders")
            .count(),
        2
    );
}

#[tokio::test]
async fn test_row_budget_cannot_return_a_truncated_success() {
    let server = MockServer::new(|request| {
        if request.path == "/papi/v1/um/openOrders" {
            Reply::json(&json!([testing::order()]))
        } else {
            testing::quiet(request)
        }
    })
    .await;
    let mut config = testing::config(&server.url);
    config.max_rows = 1;
    let client = BinancePapiReadOnlyClient::from_parts(
        &config,
        vec![testing::instrument("BTCUSDT")],
        testing::gate(),
        Arc::new(AtomicTime::new(false, ms(1_800_000_000_000))),
    )
    .unwrap();
    let e = client
        .generate_mass_status(ms(TRADE_TIME - 2_000), ms(TRADE_TIME))
        .await
        .unwrap_err();
    assert_eq!(
        e.downcast_ref::<PapiHttpError>(),
        Some(&PapiHttpError::Budget)
    );
    assert_eq!(server.requests().len(), 3);
}
