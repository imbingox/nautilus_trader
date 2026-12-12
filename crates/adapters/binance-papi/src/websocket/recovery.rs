// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License. You may obtain a copy of the
//  License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software distributed under the
//  License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
//  either express or implied. See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Join a finite batch of private executions to the REST recovery observations.

use std::collections::{BTreeMap, BTreeSet};

use nautilus_model::{
    enums::{OrderSide, PositionSide},
    instruments::{Instrument, InstrumentAny},
    reports::{ExecutionMassStatus, FillReport, OrderStatusReport},
    types::Quantity,
};
use rust_decimal::Decimal;

use super::reports::milliseconds;
use crate::read_only::BinancePapiReadOnlySnapshot;

// A recovery batch starts with a venue position per instrument and a cumulative fill
// quantity per order. Advance both from the same identified private trades. The engine
// subsequently verifies the entire batch before acknowledging its single checkpoint.
pub(super) fn replay_recovery_updates(
    snapshot: &mut BinancePapiReadOnlySnapshot,
    updates: Vec<(OrderStatusReport, Vec<FillReport>)>,
    account_positions: Vec<(String, Decimal, i64)>,
    instruments: &BTreeMap<String, InstrumentAny>,
) -> anyhow::Result<bool> {
    let mass = &snapshot.mass_status;
    let mut orders = mass.order_reports();
    let mut fills = mass.fill_reports();
    let mut positions = mass.position_reports();
    let mut changes = Vec::new();
    let mut verify_quantities: BTreeSet<_> = orders
        .values()
        .filter(|order| order.ts_last > snapshot.window_end && !order.filled_qty.is_zero())
        .map(|order| order.venue_order_id)
        .collect();

    for (stream, trades) in updates {
        let prior = orders.get(&stream.venue_order_id);
        if prior.is_some_and(|order| !same_order_terms(order, &stream)) {
            return Ok(false);
        }
        let known = fills.entry(stream.venue_order_id).or_default();
        let Some(fill) = trades.first() else {
            if prior.is_some_and(|order| {
                order.order_status == stream.order_status
                    && order.filled_qty == stream.filled_qty
                    && order.avg_px == stream.avg_px
            }) {
                continue;
            }

            if stream.ts_last <= snapshot.window_end
                || prior.is_some_and(|order| {
                    order.order_status.is_closed() || stream.ts_last < order.ts_last
                })
                || prior.map_or(!stream.filled_qty.is_zero(), |order| {
                    order.filled_qty != stream.filled_qty
                })
            {
                return Ok(false);
            }
            orders.insert(stream.venue_order_id, stream);
            continue;
        };

        if let Some(existing) = known
            .iter()
            .find(|existing| existing.trade_id == fill.trade_id)
        {
            if !same_recovery_fill(existing, fill) {
                anyhow::bail!(crate::reports::history::PapiConsistencyError::new(
                    "userTrades/private stream",
                    "conflicting fill evidence",
                    fill.trade_id
                ));
            }

            if prior.is_some_and(|order| {
                order.filled_qty > stream.filled_qty
                    || (order.filled_qty == stream.filled_qty
                        && order.order_status == stream.order_status
                        && order.avg_px == stream.avg_px)
            }) {
                continue;
            }
            return Ok(false);
        }

        // Inside the completed REST interval a missing trade requires another collection.
        // A later trade must account exactly for the change in its order's cumulative fill.
        let previous_qty = prior.map_or(Quantity::zero(fill.last_qty.precision), |order| {
            order.filled_qty
        });

        if fill.ts_event <= snapshot.window_end {
            return Ok(false);
        }
        // Open orders and positions are current endpoints. Either may already include
        // a trade newer than the historical upper bound.
        let reflected_in_order = prior.is_some_and(|order| {
            order.ts_last >= fill.ts_event && order.filled_qty >= stream.filled_qty
        });

        if reflected_in_order {
            verify_quantities.insert(stream.venue_order_id);
        } else if prior
            .is_some_and(|order| order.order_status.is_closed() || stream.ts_last < order.ts_last)
            || previous_qty.checked_add(fill.last_qty) != Some(stream.filled_qty)
        {
            return Ok(false);
        }
        let Some([position]) = positions.get(&fill.instrument_id).map(Vec::as_slice) else {
            return Ok(false);
        };

        if fill.ts_event == position.ts_last {
            // Two executions can share a venue millisecond. A new REST cut resolves
            // which ones were reflected in this position observation.
            return Ok(false);
        }

        if fill.ts_event > position.ts_last {
            let signed = match fill.order_side {
                OrderSide::Buy => fill.last_qty.as_decimal(),
                OrderSide::Sell => -fill.last_qty.as_decimal(),
            };
            changes.push((fill.instrument_id, fill.ts_event, signed));
        }
        known.extend(trades);

        if !reflected_in_order {
            orders.insert(stream.venue_order_id, stream);
        }
    }

    for id in verify_quantities {
        let total = fills
            .get(&id)
            .into_iter()
            .flatten()
            .try_fold(Decimal::ZERO, |total, fill| {
                total.checked_add(fill.last_qty.as_decimal())
            });

        if total != Some(orders[&id].filled_qty.as_decimal()) {
            return Ok(false);
        }
    }

    for (symbol, qty, time_ms) in account_positions {
        let Some(instrument) = instruments.get(&symbol) else {
            return Ok(false);
        };
        let Some([position]) = positions.get(&instrument.id()).map(Vec::as_slice) else {
            return Ok(false);
        };
        let time = milliseconds(time_ms)?;
        if time < position.ts_last {
            continue;
        }
        let mut expected = position.signed_decimal_qty;

        for (_, _, change) in changes
            .iter()
            .filter(|(id, ts, _)| *id == instrument.id() && *ts <= time)
        {
            expected = expected
                .checked_add(*change)
                .ok_or_else(|| anyhow::anyhow!("PAPI position quantity overflow"))?;
        }

        if qty != expected {
            return Ok(false);
        }
    }

    for (instrument, ts, change) in changes {
        let position = &mut positions.get_mut(&instrument).expect("validated position")[0];
        let signed = position
            .signed_decimal_qty
            .checked_add(change)
            .ok_or_else(|| anyhow::anyhow!("PAPI position quantity overflow"))?;
        position.position_side = if signed.is_zero() {
            PositionSide::Flat
        } else if signed.is_sign_positive() {
            PositionSide::Long
        } else {
            PositionSide::Short
        };
        position.quantity = Quantity::from_decimal_dp(signed.abs(), position.quantity.precision)?;
        position.signed_decimal_qty = signed;
        position.ts_last = position.ts_last.max(ts);
        // The engine computes the updated cost basis from the individual fills.
        position.avg_px_open = None;
    }
    let mut combined = ExecutionMassStatus::new(
        mass.client_id,
        mass.account_id,
        mass.venue,
        mass.ts_init,
        Some(mass.report_id),
    );
    combined.set_report_window(mass.lookback_start(), mass.reports_complete());
    combined.add_order_reports(orders.into_values().collect());
    combined.add_fill_reports(fills.into_values().flatten().collect());
    combined.add_position_reports(positions.into_values().flatten().collect());
    snapshot.mass_status = combined;
    Ok(true)
}

fn same_order_terms(order: &OrderStatusReport, stream: &OrderStatusReport) -> bool {
    order.client_order_id == stream.client_order_id
        && order.account_id == stream.account_id
        && order.instrument_id == stream.instrument_id
        && order.order_side == stream.order_side
        && order.order_type == stream.order_type
        && order.time_in_force == stream.time_in_force
        && order.quantity == stream.quantity
        && order.price == stream.price
        && order.reduce_only == stream.reduce_only
        && order.post_only == stream.post_only
}

fn same_recovery_fill(first: &FillReport, second: &FillReport) -> bool {
    first.client_order_id == second.client_order_id
        && first.account_id == second.account_id
        && first.instrument_id == second.instrument_id
        && first.venue_order_id == second.venue_order_id
        && first.order_side == second.order_side
        && first.last_qty == second.last_qty
        && first.last_px == second.last_px
        && first.ts_event == second.ts_event
        && first.commission == second.commission
        && first.liquidity_side == second.liquidity_side
}
