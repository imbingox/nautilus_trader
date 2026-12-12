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

use std::{collections::BTreeMap, fmt::Display};

use nautilus_core::UnixNanos;
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use super::{
    ReportCollector, insert_consistent,
    models::{AlgoRow, OrderRow, TradeRow},
    parse::commission,
};
use crate::http::query::{HistoryEndpoint, PAGE_LIMIT, PapiRequest};

const MILLISECOND_NS: u64 = 1_000_000;

// Six days is strictly shorter than every endpoint's seven-day maximum
const WINDOW_MS: i64 = 6 * 24 * 60 * 60 * 1_000;

#[derive(Clone, Copy, Debug)]
pub(crate) struct HistoryWindow {
    pub(crate) start: UnixNanos,
    pub(crate) end: UnixNanos,
    first_ms: i64,
    last_ms: i64,
}

impl HistoryWindow {
    pub(crate) fn new(start: UnixNanos, end: UnixNanos) -> anyhow::Result<Self> {
        anyhow::ensure!(start <= end, "PAPI history start exceeds end");
        let first_ms = i64::try_from(start.as_u64() / MILLISECOND_NS)?;
        let last_ms = i64::try_from(
            end.as_u64() / MILLISECOND_NS + u64::from(!end.as_u64().is_multiple_of(MILLISECOND_NS)),
        )?;

        Ok(Self {
            start,
            end,
            first_ms,
            last_ms,
        })
    }

    pub(crate) fn contains(self, time: UnixNanos) -> bool {
        time >= self.start && time <= self.end
    }
}

impl ReportCollector<'_> {
    pub(super) async fn history<T: HistoryRow>(
        &mut self,
        endpoint: HistoryEndpoint,
        symbol: &str,
        window: HistoryWindow,
    ) -> anyhow::Result<Vec<T>> {
        let limit = self
            .rebuild
            .as_ref()
            .map_or(PAGE_LIMIT, |batch| PAGE_LIMIT.min(batch.max_rows));
        let mut result = BTreeMap::<i64, T>::new();
        let mut first = window.first_ms;

        while first <= window.last_ms {
            let last = window.last_ms.min(first + WINDOW_MS - 1);
            let mut pending = vec![(first, last)];

            while let Some((lo, hi)) = pending.pop() {
                let request = PapiRequest::History {
                    endpoint,
                    symbol: symbol.to_owned(),
                    start: lo,
                    end: hi,
                    limit,
                };
                let page: Vec<T> = self.rows(&request).await?;
                anyhow::ensure!(page.len() <= limit, PapiCoverageError);
                let saturated = page.len() == limit;

                for row in page {
                    // Validate even saturated pages before splitting the interval
                    row.validate()?;
                    anyhow::ensure!(
                        row.symbol() == symbol,
                        PapiConsistencyError::new(endpoint.path(), "unexpected symbol", row.id())
                    );
                    anyhow::ensure!(
                        (lo..=hi).contains(&row.selection_time_ms()),
                        PapiCoverageError
                    );
                    insert_consistent(&mut result, row.id(), row, endpoint.path())?;
                }

                if saturated {
                    anyhow::ensure!(lo < hi, PapiCoverageError);
                    let mid = lo + (hi - lo) / 2;
                    pending.push((mid + 1, hi));
                    pending.push((lo, mid));
                }
            }

            first = last + 1;
        }

        Ok(result.into_values().collect())
    }
}

pub(super) trait HistoryRow: DeserializeOwned + Serialize {
    fn id(&self) -> i64;
    fn symbol(&self) -> &str;
    fn selection_time_ms(&self) -> i64;
    fn validate(&self) -> anyhow::Result<()>;
}

impl HistoryRow for OrderRow {
    fn id(&self) -> i64 {
        self.order_id
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn selection_time_ms(&self) -> i64 {
        self.time.milliseconds
    }

    fn validate(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

impl HistoryRow for AlgoRow {
    fn id(&self) -> i64 {
        self.algo_id
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn selection_time_ms(&self) -> i64 {
        self.create_time.milliseconds
    }

    fn validate(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

impl HistoryRow for TradeRow {
    fn id(&self) -> i64 {
        self.id
    }

    fn symbol(&self) -> &str {
        &self.symbol
    }

    fn selection_time_ms(&self) -> i64 {
        self.time.milliseconds
    }

    fn validate(&self) -> anyhow::Result<()> {
        commission(self).map(|_| ())
    }
}

#[derive(Debug, Error)]
#[error(
    "PAPI history coverage is ambiguous: saturated millisecond, out-of-window or nonprogressing page"
)]
pub(crate) struct PapiCoverageError;

#[derive(Debug, Error)]
#[error("PAPI response identity conflict in {origin}: {reason} (fingerprint={fingerprint})")]
pub(crate) struct PapiConsistencyError {
    origin: &'static str,
    reason: &'static str,
    fingerprint: String,
}

impl PapiConsistencyError {
    pub(crate) fn new(origin: &'static str, reason: &'static str, id: impl Display) -> Self {
        let digest = blake3::hash(id.to_string().as_bytes()).to_hex();
        Self {
            origin,
            reason,
            fingerprint: digest[..12].to_owned(),
        }
    }
}

#[derive(Debug, Error)]
#[error("Invalid PAPI report response schema")]
pub(crate) struct PapiSchemaError;
