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

//! Scoped report collection; REST observations never imply atomic or verified historical coverage.

pub(crate) mod history;
pub(crate) mod models;
pub(crate) mod parse;

mod current;

#[cfg(test)]
mod tests;

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use nautilus_binance::common::{
    enums::{BinanceAlgoStatus, BinanceOrderStatus},
    symbol::format_binance_symbol,
};
use nautilus_core::time::AtomicTime;
use nautilus_model::{
    enums::PositionSide,
    identifiers::{AccountId, ClientOrderId, InstrumentId, VenueOrderId},
    instruments::{Instrument, InstrumentAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport},
    types::Quantity,
};
use rust_decimal::Decimal;
use serde::{Serialize, de::DeserializeOwned};
use tokio_util::sync::CancellationToken;

use self::{
    history::{HistoryWindow, PapiConsistencyError, PapiCoverageError, PapiSchemaError},
    models::{AlgoRow, OrderRow, PositionMode, PositionRow, TradeRow},
    parse::{
        OrderFamily, ReportContext, algo_child_id, algo_report, commission, decode_order_id,
        fill_report, order_report, position_report,
    },
};
use crate::{
    consts::{BINANCE_PAPI_CLIENT_ID, BINANCE_PAPI_VENUE},
    http::{
        BinancePapiResponseMetadata, PapiHttpClient, RawResponse, RequestBudget,
        error::PapiHttpError,
        query::{HistoryEndpoint, PapiRequest},
    },
    observations::{fields::Field, models::JsonObject},
    read_only::BinancePapiReadOnlySnapshot,
};

pub(crate) const KNOWN_HISTORY_LIMITATION: &str =
    "Historical retention, time selection and algo linkage await authenticated validation";

#[derive(Clone, Debug, Default)]
pub(crate) struct InstrumentScope {
    instruments: BTreeMap<String, InstrumentAny>,
}

impl InstrumentScope {
    pub(crate) fn new(instruments: Vec<InstrumentAny>) -> anyhow::Result<Self> {
        let mut result = BTreeMap::new();

        for instrument in instruments {
            let symbol = format_binance_symbol(&instrument.id());
            parse::validate_symbol(&symbol)?;
            anyhow::ensure!(
                instrument.id().venue == *BINANCE_PAPI_VENUE
                    && matches!(
                        instrument,
                        InstrumentAny::CryptoPerpetual(_) | InstrumentAny::CryptoFuture(_)
                    )
                    && !instrument.is_inverse()
                    && instrument.settlement_currency() == instrument.quote_currency()
                    && instrument.raw_symbol().as_str() == symbol,
                "PAPI requires Binance linear UM futures metadata"
            );
            anyhow::ensure!(
                result.insert(symbol, instrument).is_none(),
                "Duplicate PAPI instrument scope"
            );
        }

        Ok(Self {
            instruments: result,
        })
    }

    pub(crate) fn symbols(
        &self,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<String>> {
        if let Some(id) = instrument_id {
            let symbol = format_binance_symbol(&id);
            anyhow::ensure!(
                self.instrument(&symbol)?.id() == id,
                "Instrument is outside PAPI scope"
            );
            Ok(vec![symbol])
        } else {
            Ok(self.instruments.keys().cloned().collect())
        }
    }

    pub(crate) fn instrument(&self, symbol: &str) -> anyhow::Result<&InstrumentAny> {
        self.instruments
            .get(symbol)
            .ok_or_else(|| anyhow::anyhow!("PAPI response has no in-scope instrument metadata"))
    }

    pub(crate) fn instrument_ids(&self) -> Vec<InstrumentId> {
        self.instruments.values().map(Instrument::id).collect()
    }
}

pub(crate) struct ReportCollector<'a> {
    pub(crate) http: &'a PapiHttpClient,
    pub(crate) scope: Cow<'a, InstrumentScope>,
    pub(crate) account_id: AccountId,
    pub(crate) clock: &'a AtomicTime,
    pub(crate) cancel: &'a CancellationToken,
    pub(crate) budget: RequestBudget,
    pub(crate) responses: Vec<BinancePapiResponseMetadata>,
    pub(crate) rebuild: Option<RebuildBatch>,
}

pub(crate) struct RebuildBatch {
    pub(crate) operation_timeout: Duration,
    pub(crate) max_requests: u32,
    pub(crate) max_rows: usize,
    pub(crate) envelope: RequestBudget,
}

impl ReportCollector<'_> {
    pub(crate) async fn mass_status(
        mut self,
        window: HistoryWindow,
        require_history: bool,
    ) -> anyhow::Result<BinancePapiReadOnlySnapshot> {
        anyhow::ensure!(
            !self.scope.instruments.is_empty() && self.scope.instruments.len() <= 256,
            "PAPI historical reports require 1 to 256 explicitly scoped instruments"
        );
        self.ensure_mode().await?;
        let symbols = self.scope.symbols(None)?;
        let positions = self.positions_inner(&symbols).await?;
        let mut books = BTreeMap::new();

        // Required current sources succeed before any optional historical leg is attempted
        for symbol in &symbols {
            books.insert(symbol.clone(), self.current_orders(symbol).await?);
        }

        let mut issues = vec![KNOWN_HISTORY_LIMITATION.to_owned()];

        for (symbol, book) in &mut books {
            match self
                .history::<OrderRow>(HistoryEndpoint::Orders, symbol, window)
                .await
            {
                Ok(rows) => {
                    for row in rows {
                        if require_history {
                            merge_recovery_order(
                                &mut book.orders,
                                row,
                                self.context(symbol)?,
                                "openOrders/allOrders",
                            )?;
                        } else {
                            insert_consistent(
                                &mut book.orders,
                                row.order_id,
                                row,
                                HistoryEndpoint::Orders.path(),
                            )?;
                        }
                    }
                }
                Err(e) if require_history => return Err(e),
                Err(e) => record_history_failure(&mut issues, symbol, HistoryEndpoint::Orders, e)?,
            }

            match self
                .history::<AlgoRow>(HistoryEndpoint::Algos, symbol, window)
                .await
            {
                Ok(rows) => {
                    for row in rows {
                        merge_algo(&mut book.algos, row, HistoryEndpoint::Algos.path())?;
                    }
                }
                Err(e) if require_history => return Err(e),
                Err(e) => record_history_failure(&mut issues, symbol, HistoryEndpoint::Algos, e)?,
            }

            match self
                .history::<TradeRow>(HistoryEndpoint::Trades, symbol, window)
                .await
            {
                Ok(rows) => {
                    for row in rows {
                        // Millisecond query bounds enclose the exact requested nanosecond window
                        if window.contains(row.time.nanoseconds) {
                            book.trades.insert(row.id, row);
                        }
                    }
                }
                Err(e) if require_history => return Err(e),
                Err(e) => record_history_failure(&mut issues, symbol, HistoryEndpoint::Trades, e)?,
            }
        }

        let mut orders = Vec::new();
        let mut fills = Vec::new();

        for (symbol, mut book) in books {
            self.resolve_children(&symbol, &mut book).await?;

            let mut trade_totals = BTreeMap::new();
            let mut stale_intervals = BTreeSet::new();

            for trade in book.trades.values() {
                commission(trade)?;
                let total = trade_totals.entry(trade.order_id).or_insert(Decimal::ZERO);
                *total = total
                    .checked_add(trade.qty.value())
                    .ok_or_else(|| anyhow::anyhow!("PAPI fill quantity overflow"))?;

                if book
                    .orders
                    .get(&trade.order_id)
                    .is_some_and(|order| validate_fill_interval(order, trade).is_err())
                {
                    stale_intervals.insert(trade.order_id);
                }
            }

            for (id, total) in trade_totals {
                if book.children.contains_key(&id) {
                    continue;
                }

                if let Some(order) = book.orders.get(&id)
                    && !stale_intervals.contains(&id)
                {
                    if total > order.executed_qty.value() {
                        // Later fills can share the order snapshot's last venue millisecond
                        let latest = self.lookup_ordinary(&symbol, Some(id), None).await?;
                        merge_recovery_order(
                            &mut book.orders,
                            latest,
                            self.context(&symbol)?,
                            "order lookup",
                        )?;
                    }
                } else {
                    let order = self.lookup_ordinary(&symbol, Some(id), None).await?;
                    book.orders.insert(id, order);
                }
            }

            let (symbol_orders, symbol_fills) = self.build_reports(&symbol, &book, Some(window))?;
            orders.extend(symbol_orders);
            fills.extend(symbol_fills);
        }

        validate_client_identities(&orders)?;
        let mut mass_status = ExecutionMassStatus::new(
            *BINANCE_PAPI_CLIENT_ID,
            self.account_id,
            *BINANCE_PAPI_VENUE,
            self.clock.get_time_ns(),
            None,
        );
        // Exhausted pages alone cannot prove the venue's retention/selection contract
        mass_status.set_report_window(Some(window.start), false);
        mass_status.add_order_reports(orders);
        mass_status.add_fill_reports(fills);
        mass_status.add_position_reports(positions);

        if let Some(batch) = &self.rebuild {
            batch.envelope.check()?;
        }

        let snapshot = BinancePapiReadOnlySnapshot {
            mass_status,
            window_end: window.end,
            instrument_ids: self.scope.instrument_ids(),
            issues,
            responses: self.responses,
        };
        self.budget.check()?;
        Ok(snapshot)
    }

    async fn scoped_open_orders(
        mut self,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let symbols = self.scope.symbols(instrument_id)?;
        self.ensure_mode().await?;
        let mut reports = Vec::new();

        for symbol in symbols {
            let mut book = self.current_orders(&symbol).await?;
            self.resolve_children(&symbol, &mut book).await?;
            let (orders, _) = self.build_reports(&symbol, &book, None)?;
            reports.extend(
                orders
                    .into_iter()
                    .filter(|row| row.order_status.is_open() || row.order_status.is_inflight()),
            );
        }

        validate_client_identities(&reports)?;
        self.budget.check()?;
        Ok(reports)
    }

    async fn scoped_positions(
        mut self,
        instrument_id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let symbols = self.scope.symbols(instrument_id)?;
        self.ensure_mode().await?;
        let result = self.positions_inner(&symbols).await?;
        self.budget.check()?;
        Ok(result)
    }

    pub(crate) async fn single_order(
        &mut self,
        instrument_id: InstrumentId,
        venue_id: Option<VenueOrderId>,
        client_id: Option<ClientOrderId>,
    ) -> anyhow::Result<OrderStatusReport> {
        let symbols = self.scope.symbols(Some(instrument_id))?;
        let symbol = &symbols[0];

        if let Some(client_id) = client_id {
            parse::client_order_id(client_id.as_str())?;
        }

        anyhow::ensure!(
            venue_id.is_some() || client_id.is_some(),
            "PAPI order query requires an identity"
        );
        let identity = venue_id.map(|id| decode_order_id(id, symbol)).transpose()?;
        self.ensure_mode().await?;

        let report = match identity {
            Some((OrderFamily::Algo, id)) => {
                let row = self.lookup_algo(symbol, id).await?;
                let child = if let Some(id) = algo_child_id(&row)? {
                    Some(self.lookup_ordinary(symbol, Some(id), None).await?)
                } else {
                    None
                };
                algo_report(&row, child.as_ref(), self.context(symbol)?)?
            }
            other => {
                let row = self
                    .lookup_ordinary(
                        symbol,
                        other.map(|(_, id)| id),
                        client_id.map(|id| id.to_string()),
                    )
                    .await?;
                order_report(&row, self.context(symbol)?, false)?
            }
        };

        anyhow::ensure!(
            venue_id.is_none_or(|id| report.venue_order_id == id)
                && client_id.is_none_or(|id| report.client_order_id == Some(id)),
            PapiConsistencyError::new(
                "order lookup",
                "requested identity mismatch",
                report.venue_order_id
            )
        );
        self.budget.check()?;
        Ok(report)
    }

    async fn ensure_mode(&mut self) -> anyhow::Result<()> {
        let response = self.raw(&PapiRequest::PositionMode).await?;
        let JsonObject(mode): JsonObject<PositionMode> =
            serde_json::from_str(response.body.get()).map_err(|_| PapiSchemaError)?;
        anyhow::ensure!(
            !mode.dual_side_position,
            "PAPI hedge mode is unsupported; one-way mode is required"
        );
        Ok(())
    }

    async fn positions_inner(
        &mut self,
        symbols: &[String],
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let mut reports = Vec::with_capacity(symbols.len());

        for symbol in symbols {
            let response = self
                .raw(&PapiRequest::Positions {
                    symbol: Some(symbol.clone()),
                })
                .await?;
            let rows: Vec<JsonObject<PositionRow>> =
                serde_json::from_str(response.body.get()).map_err(|_| PapiSchemaError)?;
            self.charge_rows(rows.len())?;

            if let Some(JsonObject(row)) = rows.first() {
                anyhow::ensure!(
                    row.symbol == *symbol && rows.iter().skip(1).all(|other| other.0 == *row),
                    PapiConsistencyError::new(
                        "positionRisk",
                        "ambiguous position for the requested symbol",
                        symbol,
                    )
                );
                reports.push(position_report(row, self.context(symbol)?)?);
            } else {
                let context = self.context(symbol)?;
                reports.push(PositionStatusReport::new(
                    context.account_id,
                    context.instrument.id(),
                    PositionSide::Flat,
                    Quantity::zero(context.instrument.size_precision()),
                    response.metadata.ts_received,
                    context.ts_init,
                    None,
                    None,
                    None,
                ));
            }
        }

        Ok(reports)
    }

    async fn current_orders(&mut self, symbol: &str) -> anyhow::Result<SymbolReports> {
        let mut book = SymbolReports::default();
        let orders: Vec<OrderRow> = self
            .rows(&PapiRequest::OpenOrders {
                symbol: symbol.to_owned(),
            })
            .await?;

        for row in orders {
            anyhow::ensure!(
                row.symbol == symbol
                    && matches!(
                        row.status,
                        BinanceOrderStatus::New
                            | BinanceOrderStatus::PendingNew
                            | BinanceOrderStatus::PartiallyFilled
                            | BinanceOrderStatus::PendingCancel
                    ),
                PapiConsistencyError::new(
                    "openOrders",
                    "unexpected symbol or order status",
                    row.order_id
                )
            );
            insert_consistent(&mut book.orders, row.order_id, row, "openOrders")?;
        }

        let algos: Vec<AlgoRow> = self
            .rows(&PapiRequest::OpenAlgos {
                symbol: symbol.to_owned(),
            })
            .await?;

        for row in algos {
            anyhow::ensure!(
                row.symbol == symbol
                    && matches!(
                        row.algo_status,
                        BinanceAlgoStatus::New
                            | BinanceAlgoStatus::Triggering
                            | BinanceAlgoStatus::Triggered
                    ),
                PapiConsistencyError::new(
                    "openAlgoOrders",
                    "unexpected symbol or algo status",
                    row.algo_id
                )
            );
            insert_consistent(&mut book.algos, row.algo_id, row, "openAlgoOrders")?;
        }

        Ok(book)
    }

    async fn resolve_children(
        &mut self,
        symbol: &str,
        book: &mut SymbolReports,
    ) -> anyhow::Result<()> {
        let ids: Vec<_> = book.algos.keys().copied().collect();

        for id in ids {
            let row = &book.algos[&id];

            if matches!(
                row.algo_status,
                BinanceAlgoStatus::Triggered | BinanceAlgoStatus::Finished
            ) && algo_child_id(row)?.is_none()
            {
                let full = self.lookup_algo(symbol, id).await?;
                merge_algo(&mut book.algos, full, "algo lookup")?;
            }

            if let Some(child_id) = algo_child_id(&book.algos[&id])? {
                anyhow::ensure!(
                    book.children.insert(child_id, id).is_none(),
                    PapiConsistencyError::new(
                        "algo linkage",
                        "multiple parents for child order",
                        child_id
                    )
                );

                // A targeted child lookup supplies its current state even when history already has it
                let child = self.lookup_ordinary(symbol, Some(child_id), None).await?;
                insert_consistent(
                    &mut book.orders,
                    child.order_id,
                    child,
                    "child order lookup",
                )?;
            }
        }

        Ok(())
    }

    async fn lookup_ordinary(
        &mut self,
        symbol: &str,
        order_id: Option<i64>,
        client_order_id: Option<String>,
    ) -> anyhow::Result<OrderRow> {
        let response = self
            .raw(&PapiRequest::Order {
                symbol: symbol.to_owned(),
                order_id,
                client_order_id: client_order_id.clone(),
            })
            .await?;

        let JsonObject(row): JsonObject<OrderRow> =
            serde_json::from_str(response.body.get()).map_err(|_| PapiSchemaError)?;
        self.charge_rows(1)?;
        anyhow::ensure!(
            row.symbol == symbol
                && order_id.is_none_or(|id| row.order_id == id)
                && client_order_id.is_none_or(|id| row.client_order_id == id),
            PapiConsistencyError::new("order lookup", "requested identity mismatch", row.order_id)
        );
        Ok(row)
    }

    async fn lookup_algo(&mut self, symbol: &str, algo_id: i64) -> anyhow::Result<AlgoRow> {
        let rows: Vec<AlgoRow> = self
            .rows(&PapiRequest::Algo {
                symbol: symbol.to_owned(),
                algo_id,
            })
            .await?;
        let mut rows = rows.into_iter();
        let row = rows.next().ok_or_else(|| {
            PapiConsistencyError::new("algo lookup", "requested algo is missing", algo_id)
        })?;
        anyhow::ensure!(
            row.symbol == symbol && row.algo_id == algo_id,
            PapiConsistencyError::new("algo lookup", "requested identity mismatch", algo_id)
        );

        for duplicate in rows {
            anyhow::ensure!(
                serde_json::to_string(&row)? == serde_json::to_string(&duplicate)?,
                PapiConsistencyError::new("algo lookup", "incompatible algo observations", algo_id)
            );
        }

        Ok(row)
    }

    fn build_reports(
        &self,
        symbol: &str,
        book: &SymbolReports,
        window: Option<HistoryWindow>,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<FillReport>)> {
        let ctx = self.context(symbol)?;
        let mut orders = BTreeMap::new();
        let mut child_orders = BTreeMap::new();
        let mut clients = BTreeSet::new();

        for row in book.algos.values() {
            let child = algo_child_id(row)?.and_then(|id| book.orders.get(&id));
            let report = algo_report(row, child, ctx)?;

            if let Some(child) = child {
                child_orders.insert(child.order_id, report.venue_order_id);
            }

            check_client_identity(&mut clients, &report)?;
            orders.insert(report.venue_order_id, report);
        }

        for row in book.orders.values() {
            if book.children.contains_key(&row.order_id) {
                continue;
            }

            let report = order_report(row, ctx, false)?;
            check_client_identity(&mut clients, &report)?;
            orders.insert(report.venue_order_id, report);
        }

        let mut fills = Vec::new();
        let mut quantities = BTreeMap::new();
        let mut linked_orders = BTreeSet::new();

        for row in book.trades.values() {
            let venue_id =
                child_orders
                    .get(&row.order_id)
                    .copied()
                    .unwrap_or(parse::venue_order_id(
                        symbol,
                        OrderFamily::Ordinary,
                        row.order_id,
                    )?);
            let order = orders
                .get(&venue_id)
                .ok_or_else(|| anyhow::anyhow!("PAPI fill has no linked order report"))?;
            let source_order = book
                .orders
                .get(&row.order_id)
                .ok_or_else(|| anyhow::anyhow!("PAPI fill has no source order"))?;
            validate_fill_interval(source_order, row)?;
            let fill = fill_report(row, ctx, order)?;
            let total = quantities.entry(venue_id).or_insert(Decimal::ZERO);
            *total = total
                .checked_add(fill.last_qty.as_decimal())
                .ok_or_else(|| anyhow::anyhow!("PAPI fill quantity overflow"))?;
            anyhow::ensure!(
                *total <= order.filled_qty.as_decimal(),
                PapiConsistencyError::new(
                    "order/userTrades",
                    "fills exceed the linked order's executed quantity",
                    row.order_id,
                )
            );
            linked_orders.insert(venue_id);
            fills.push(fill);
        }

        let orders = orders
            .into_values()
            .filter(|row| {
                row.order_status.is_open()
                    || row.order_status.is_inflight()
                    || linked_orders.contains(&row.venue_order_id)
                    || window.is_none_or(|window| window.contains(row.ts_last))
            })
            .collect();

        Ok((orders, fills))
    }

    fn context(&self, symbol: &str) -> anyhow::Result<ReportContext<'_>> {
        Ok(ReportContext {
            account_id: self.account_id,
            instrument: self.scope.instrument(symbol)?,
            ts_init: self.clock.get_time_ns(),
        })
    }

    pub(crate) async fn raw(&mut self, request: &PapiRequest) -> anyhow::Result<RawResponse> {
        if let Some(batch) = &self.rebuild {
            batch.envelope.charge_request().map_err(|e| {
                anyhow::Error::new(e).context("PAPI rebuild exceeded its total page or time limit")
            })?;
            let remaining = Duration::from_millis(batch.envelope.remaining_ms()?);
            self.budget = RequestBudget::new(
                batch.operation_timeout.min(remaining),
                batch.max_requests,
                batch.max_rows,
            )?;
        }
        let response = self
            .http
            .get(request, &self.budget, self.cancel)
            .await
            .map_err(|e| {
                let detail = format!("{}: {e}", request.endpoint());
                anyhow::Error::new(e).context(detail)
            })?;
        self.responses.push(response.metadata.clone());
        Ok(response)
    }

    fn charge_rows(&self, count: usize) -> anyhow::Result<()> {
        self.budget.charge_rows(count)?;

        if let Some(batch) = &self.rebuild {
            batch.envelope.charge_rows(count).map_err(|e| {
                anyhow::Error::new(e).context("PAPI rebuild exceeded its total row or time limit")
            })?;
        }
        Ok(())
    }

    async fn rows<T: DeserializeOwned>(&mut self, request: &PapiRequest) -> anyhow::Result<Vec<T>> {
        let response = self.raw(request).await?;
        let rows: Vec<JsonObject<T>> =
            serde_json::from_str(response.body.get()).map_err(|_| PapiSchemaError)?;
        self.charge_rows(rows.len())?;
        Ok(rows.into_iter().map(|row| row.0).collect())
    }
}

#[derive(Default)]
struct SymbolReports {
    orders: BTreeMap<i64, OrderRow>,
    algos: BTreeMap<i64, AlgoRow>,
    trades: BTreeMap<i64, TradeRow>,
    children: BTreeMap<i64, i64>,
}

#[derive(Debug, thiserror::Error)]
#[error(
    "PAPI fill is {delta_ms} ms {boundary}: symbol={symbol} orderId={order_id} tradeId={trade_id} \
     order.time={created_ms} order.updateTime={updated_ms} trade.time={trade_ms} (Unix ms)"
)]
pub(crate) struct FillIntervalError {
    symbol: String,
    order_id: i64,
    trade_id: i64,
    created_ms: i64,
    updated_ms: i64,
    trade_ms: i64,
    boundary: &'static str,
    delta_ms: u64,
}

fn validate_fill_interval(order: &OrderRow, trade: &TradeRow) -> Result<(), FillIntervalError> {
    let created_ms = order.time.milliseconds;
    let updated_ms = order.update_time.milliseconds;
    let trade_ms = trade.time.milliseconds;
    let (boundary, limit) = if trade_ms < created_ms {
        ("before order creation", created_ms)
    } else if trade_ms > updated_ms {
        ("after order update", updated_ms)
    } else {
        return Ok(());
    };
    Err(FillIntervalError {
        symbol: trade.symbol.clone(),
        order_id: trade.order_id,
        trade_id: trade.id,
        created_ms,
        updated_ms,
        trade_ms,
        boundary,
        delta_ms: trade_ms.abs_diff(limit),
    })
}

fn validate_client_identities(reports: &[OrderStatusReport]) -> anyhow::Result<()> {
    let mut clients = BTreeSet::new();

    for report in reports {
        check_client_identity(&mut clients, report)?;
    }

    Ok(())
}

fn check_client_identity(
    clients: &mut BTreeSet<Option<ClientOrderId>>,
    report: &OrderStatusReport,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        clients.insert(report.client_order_id),
        PapiConsistencyError::new(
            "reconciled orders",
            "client identity shared by multiple orders",
            report.venue_order_id
        )
    );
    Ok(())
}

// Successive REST reads may observe execution or cancellation of a working order
fn merge_recovery_order(
    orders: &mut BTreeMap<i64, OrderRow>,
    row: OrderRow,
    ctx: ReportContext<'_>,
    origin: &'static str,
) -> anyhow::Result<()> {
    let Some(open) = orders.get(&row.order_id) else {
        return insert_consistent(orders, row.order_id, row, origin);
    };
    let earlier = order_report(open, ctx, false)?;
    let later = order_report(&row, ctx, false)?;
    if earlier.ts_last <= later.ts_last
        && (earlier.filled_qty < later.filled_qty || earlier.order_status != later.order_status)
    {
        anyhow::ensure!(
            earlier.order_status.is_open() || earlier.order_status.is_inflight(),
            PapiConsistencyError::new(origin, "incompatible order observations", row.order_id)
        );
        anyhow::ensure!(
            earlier.filled_qty <= later.filled_qty
                && earlier.ts_accepted == later.ts_accepted
                && earlier.client_order_id == later.client_order_id
                && earlier.order_side == later.order_side
                && earlier.order_type == later.order_type
                && earlier.time_in_force == later.time_in_force
                && earlier.quantity == later.quantity
                && earlier.price == later.price
                && earlier.reduce_only == later.reduce_only
                && earlier.post_only == later.post_only,
            PapiConsistencyError::new(origin, "incompatible order observations", row.order_id)
        );
        orders.insert(row.order_id, row);
        return Ok(());
    }
    insert_consistent(orders, row.order_id, row, origin)
}

fn insert_consistent<T: Serialize>(
    map: &mut BTreeMap<i64, T>,
    id: i64,
    row: T,
    origin: &'static str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        id > 0,
        PapiConsistencyError::new(origin, "nonpositive identity", id)
    );

    if let Some(previous) = map.get(&id) {
        anyhow::ensure!(
            serde_json::to_string(previous)? == serde_json::to_string(&row)?,
            PapiConsistencyError::new(origin, "different contents for the same identity", id)
        );
    } else {
        map.insert(id, row);
    }

    Ok(())
}

fn merge_algo(
    map: &mut BTreeMap<i64, AlgoRow>,
    row: AlgoRow,
    origin: &'static str,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        row.algo_id > 0,
        PapiConsistencyError::new(origin, "nonpositive algo identity", row.algo_id)
    );

    if let Some(previous) = map.get(&row.algo_id) {
        let previous_id = algo_child_id(previous)?;
        let next_id = algo_child_id(&row)?;
        anyhow::ensure!(
            previous_id.is_none() || next_id.is_none() || previous_id == next_id,
            PapiConsistencyError::new(origin, "incompatible algo observations", row.algo_id)
        );
        let mut previous_terms = previous.clone();
        let mut next_terms = row.clone();
        previous_terms.actual_order_id = Field::Missing;
        next_terms.actual_order_id = Field::Missing;
        anyhow::ensure!(
            serde_json::to_string(&previous_terms)? == serde_json::to_string(&next_terms)?,
            PapiConsistencyError::new(origin, "incompatible algo observations", row.algo_id)
        );

        if previous_id.is_some() && next_id.is_none() {
            return Ok(());
        }
    }

    map.insert(row.algo_id, row);
    Ok(())
}

fn record_history_failure(
    issues: &mut Vec<String>,
    symbol: &str,
    endpoint: HistoryEndpoint,
    e: anyhow::Error,
) -> anyhow::Result<()> {
    let partial = e.is::<PapiCoverageError>()
        || e.downcast_ref::<PapiHttpError>().is_some_and(|e| {
            matches!(
                e,
                PapiHttpError::Server(_)
                    | PapiHttpError::Timeout
                    | PapiHttpError::Sdk
                    | PapiHttpError::Rejected { .. }
            )
        });

    if !partial {
        return Err(e);
    }

    issues.push(format!("{} for {symbol}: {e}", endpoint.path()));
    Ok(())
}
