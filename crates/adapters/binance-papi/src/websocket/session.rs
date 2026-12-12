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

//! One-owner listen-key, transport, event-buffer, and bounded recovery lifecycle.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use nautilus_common::live::dst::time::{self, Instant};
use nautilus_core::UnixNanos;
use nautilus_live::task::TaskGroup;
use nautilus_model::{
    enums::LiquiditySide,
    events::AccountState,
    identifiers::{AccountId, InstrumentId},
    instruments::{Instrument, InstrumentAny},
    reports::{FillReport, OrderStatusReport},
};
use nautilus_network::{
    RECONNECTED, SocketState, SocketStateSink,
    transport::Message,
    websocket::{TransportBackend, WebSocketClient, WebSocketConfig, types::EpochMessageHandler},
};
use parking_lot::Mutex;
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::{
    messages::{PapiWsEvent, parse_event},
    recovery::replay_recovery_updates,
    reports::incremental_reports,
    state::{FactState, OrderDelta},
};
use crate::{
    http::{BinancePapiResponseMetadata, ListenKey, error::PapiHttpError},
    read_only::{
        BinancePapiAccountProjection, BinancePapiProjectionStatus, BinancePapiReadOnlyClient,
        BinancePapiReadOnlyConfig, BinancePapiReadOnlySnapshot,
    },
    reports::{
        FillIntervalError, KNOWN_HISTORY_LIMITATION,
        history::{PapiConsistencyError, PapiCoverageError, PapiSchemaError},
        parse::PapiCommissionError,
    },
};

const MAX_RECOVERY_ROUNDS: u32 = 3;
const SHUTDOWN_GRACE_SECS: u64 = 3;
const SHUTDOWN_ABORT_SECS: u64 = 2;

/// Private account-session lifecycle. Transport availability and synchronization stay distinct.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BinancePapiSessionState {
    /// No listen key, transport, or recovery task is active.
    #[default]
    Stopped,
    /// A listen key or initial WebSocket transport is being established.
    Connecting,
    /// The transport may be live, but declared state has not converged.
    Recovering,
    /// Declared interval and source scope converged and were applied successfully.
    Synchronized,
    /// A gap, conflict, unsupported fact, or resource bound prevents synchronization.
    Restricted,
    /// Cancellation has begun and async ownership has not fully drained.
    Stopping,
}

/// Fallback recovery diagnostics for the current account session.
#[derive(Clone, Debug, Default, Serialize)]
pub struct BinancePapiFallbackRecovery {
    /// A permanent protocol, application or data-integrity failure requires intervention.
    pub manual_intervention_required: bool,
    /// Number of fallback attempts in the current outage.
    pub attempts: u32,
    /// Wall-clock time when the first attempt of the most recent fallback began.
    pub first_attempt_ns: Option<UnixNanos>,
    /// Total unavailability through confirmation of the last successful fallback.
    pub last_recovered_outage_ms: Option<u128>,
    /// Wall-clock time of the most recent fallback attempt.
    pub last_attempt_ns: Option<UnixNanos>,
    /// Wall-clock time of the scheduled fallback attempt.
    pub next_attempt_ns: Option<UnixNanos>,
    /// Most recent failure, including its recovery stage.
    pub last_failure: Option<String>,
    #[serde(
        rename = "unavailable_elapsed_ms",
        serialize_with = "serialize_elapsed_ms"
    )]
    unavailable_since: Option<Instant>,
    #[serde(skip)]
    retry_at: Option<Instant>,
    #[serde(skip)]
    replace_transport: bool,
    #[serde(skip)]
    rebuild_in_pages: bool,
}

impl BinancePapiFallbackRecovery {
    fn mark_current(&mut self) {
        if self.attempts > 0 {
            self.last_recovered_outage_ms =
                self.unavailable_since.map(|at| at.elapsed().as_millis());
        }
        self.rebuild_in_pages = false;
        self.unavailable_since = None;
        self.retry_at = None;
        self.next_attempt_ns = None;
        self.attempts = 0;
    }
}

fn serialize_elapsed_ms<S: serde::Serializer>(
    since: &Option<Instant>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    since
        .map(|at| at.elapsed().as_millis())
        .serialize(serializer)
}

/// Typed recovery evidence passed to issue #5 without collapsing it into mass status.
#[derive(Clone, Debug, Serialize)]
pub struct BinancePapiRecoveryEvidence {
    /// Account covered by this result.
    pub account_id: AccountId,
    /// Product scope, currently always `UM`.
    pub product: &'static str,
    /// Complete declared instrument metadata scope.
    pub instrument_ids: Vec<InstrumentId>,
    /// Current session lifecycle state.
    pub state: BinancePapiSessionState,
    /// Whether the current account-stream transport is active.
    pub transport_connected: bool,
    /// Whether declared state has converged and the recovery callback accepted delivery.
    pub synchronized: bool,
    /// Always false in issue #4; issue #5 owns trade admission.
    pub trading_authorized: bool,
    /// Latched trading restriction after the risk worker failed to confirm engine application.
    pub risk_application_failure: Option<String>,
    /// First error that stopped delivery on this account session.
    pub restriction_cause: Option<String>,
    /// Automatic fallback schedule and most recent failure.
    pub fallback_recovery: BinancePapiFallbackRecovery,
    /// Lifecycle generation, incremented on every explicit start.
    pub session_generation: u64,
    /// Listen-key owner generation, incremented on replacement.
    pub listen_key_generation: u64,
    /// Recovery generation, incremented on every bounded convergence attempt.
    pub recovery_generation: u64,
    /// Epoch within the current `nautilus-network` WebSocket client.
    pub transport_epoch: u64,
    // Once a recovery has joined live reports, do not let another delivery replace a
    // checkpoint before the engine has verified all its orders, trades and positions.
    #[serde(skip)]
    serialize_application: bool,
    /// Highest fact version retained by the serial account-stream state.
    pub received_fact_version: u64,
    /// Highest fact version successfully delivered to the application callback.
    pub delivered_fact_version: u64,
    /// Highest fact version explicitly confirmed as applied by the execution engine.
    pub applied_fact_version: u64,
    /// Delivered fact version still awaiting explicit execution-engine application confirmation.
    pub pending_application_fact_version: Option<u64>,
    /// Inclusive lower bound for the most recent recovery query.
    pub window_start: Option<nautilus_core::UnixNanos>,
    /// Inclusive fixed upper bound for the most recent recovery query.
    pub window_end: Option<nautilus_core::UnixNanos>,
    /// REST source receipts contributing to the most recent recovery.
    pub responses: Vec<BinancePapiResponseMetadata>,
    /// Availability of the totals-only wallet projection.
    pub wallet_status: Option<BinancePapiProjectionStatus>,
    /// Wallet-source validation and semantic limitations.
    pub wallet_issues: Vec<String>,
    /// Availability of the independent Portfolio Margin risk projection.
    pub risk_status: Option<BinancePapiProjectionStatus>,
    /// Risk-source validation and semantic limitations.
    pub risk_issues: Vec<String>,
    /// Endpoint and generation for every contributing account source.
    pub source_generations: Vec<(&'static str, u64)>,
    /// Wallet-source collection span in monotonic nanoseconds.
    pub wallet_collection_span_ns: Option<u128>,
    /// Risk-source collection span in monotonic nanoseconds.
    pub risk_collection_span_ns: Option<u128>,
    /// Elapsed time for the latest completed recovery in milliseconds.
    pub recovery_elapsed_ms: Option<u128>,
    /// Unresolved coverage, semantic, parsing, or application limitations.
    pub issues: Vec<String>,
    /// Events currently waiting in the bounded serial queue.
    pub buffered_messages: usize,
    /// Bytes currently waiting in the bounded serial queue.
    pub buffered_bytes: usize,
    /// Retained order, algo, and trade identities.
    pub retained_facts: usize,
    /// Idempotent duplicate facts observed.
    pub duplicate_count: u64,
    /// Same-identity facts with conflicting economics or linkage.
    pub conflict_count: u64,
}

impl BinancePapiRecoveryEvidence {
    fn stopped(account_id: AccountId, instrument_ids: Vec<InstrumentId>) -> Self {
        Self {
            account_id,
            product: "UM",
            instrument_ids,
            state: BinancePapiSessionState::Stopped,
            transport_connected: false,
            synchronized: false,
            trading_authorized: false,
            risk_application_failure: None,
            restriction_cause: None,
            fallback_recovery: BinancePapiFallbackRecovery::default(),
            session_generation: 0,
            listen_key_generation: 0,
            recovery_generation: 0,
            transport_epoch: 0,
            serialize_application: false,
            received_fact_version: 0,
            delivered_fact_version: 0,
            applied_fact_version: 0,
            pending_application_fact_version: None,
            window_start: None,
            window_end: None,
            responses: Vec::new(),
            wallet_status: None,
            wallet_issues: Vec::new(),
            risk_status: None,
            risk_issues: Vec::new(),
            source_generations: Vec::new(),
            wallet_collection_span_ns: None,
            risk_collection_span_ns: None,
            recovery_elapsed_ms: None,
            issues: Vec::new(),
            buffered_messages: 0,
            buffered_bytes: 0,
            retained_facts: 0,
            duplicate_count: 0,
            conflict_count: 0,
        }
    }
}

pub(crate) struct PapiRecoveryBundle {
    pub(crate) account_state: AccountState,
    pub(crate) snapshot: BinancePapiReadOnlySnapshot,
    pub(crate) initial: bool,
    pub(crate) checkpoint: PapiApplicationCheckpoint,
}

pub(crate) struct PapiIncrementalBundle {
    pub(crate) order: OrderStatusReport,
    pub(crate) fills: Vec<FillReport>,
    pub(crate) checkpoint: PapiApplicationCheckpoint,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PapiApplicationCheckpoint {
    session_generation: u64,
    recovery_generation: u64,
    fact_version: u64,
    transport_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PapiRefreshAcknowledgement {
    Applied { fact_version: u64 },
    Superseded { fact_version: u64 },
}

impl PapiApplicationCheckpoint {
    pub(crate) const fn fact_version(self) -> u64 {
        self.fact_version
    }
}

#[derive(Clone)]
pub(crate) struct PapiApplicationAcknowledger {
    shared: Arc<SessionShared>,
}

impl Debug for PapiApplicationAcknowledger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PapiApplicationAcknowledger))
            .finish_non_exhaustive()
    }
}

impl PapiApplicationAcknowledger {
    pub(crate) fn restrict_risk_application(&self, reason: &str) {
        let mut evidence = self.shared.evidence.lock();
        evidence.trading_authorized = false;
        evidence.risk_application_failure = Some(reason.to_owned());
        drop(evidence);
        self.shared.set_recovering();
        self.shared.request_baseline.notify_one();
        log::error!("PAPI risk application failed; new risk is restricted: {reason}");
    }

    pub(crate) fn restrict_recovery(&self, reason: &str) {
        self.shared.restrict(reason.to_string());
    }

    pub(crate) fn recovery_evidence(&self) -> (BinancePapiRecoveryEvidence, u64) {
        let facts = self.shared.facts.lock();
        let evidence = self.shared.evidence.lock();
        let mut snapshot = evidence.clone();
        snapshot.received_fact_version = facts.fact_version;
        snapshot.buffered_bytes = self.shared.queued_bytes.load(Ordering::Acquire);
        (
            snapshot,
            self.shared.transport_revision.load(Ordering::Acquire),
        )
    }

    pub(crate) fn acknowledge(&self, checkpoint: PapiApplicationCheckpoint) -> anyhow::Result<()> {
        acknowledge_application(&self.shared, checkpoint)
    }

    pub(crate) fn applied_fact_version(&self) -> u64 {
        self.shared.evidence.lock().applied_fact_version
    }

    pub(crate) fn revoke_trading_authorization(&self) {
        self.shared.evidence.lock().trading_authorized = false;
    }

    pub(crate) fn increase_risk_allowed(&self) -> bool {
        let evidence = self.shared.evidence.lock();
        evidence.transport_connected
            && evidence.synchronized
            && evidence.trading_authorized
            && evidence.pending_application_fact_version.is_none()
            && !self.shared.restricted.load(Ordering::Acquire)
    }

    pub(crate) fn authorize_trading(
        &self,
        checkpoint: PapiApplicationCheckpoint,
    ) -> anyhow::Result<()> {
        let mut evidence = self.shared.evidence.lock();
        anyhow::ensure!(
            evidence.synchronized
                && evidence.transport_connected
                && evidence.risk_application_failure.is_none()
                && evidence.session_generation == checkpoint.session_generation
                && evidence.recovery_generation == checkpoint.recovery_generation
                && self.shared.transport_revision.load(Ordering::Acquire)
                    == checkpoint.transport_revision
                && !self.shared.restricted.load(Ordering::Acquire),
            "Stale PAPI trading authorization"
        );
        evidence.trading_authorized = true;
        Ok(())
    }

    pub(crate) fn applied_refresh_checkpoint(&self) -> anyhow::Result<PapiApplicationCheckpoint> {
        let checkpoint = self.refresh_checkpoint()?;
        let evidence = self.shared.evidence.lock();

        // Account events need the new collection to be applied; only prior deliveries must be applied
        anyhow::ensure!(
            evidence.pending_application_fact_version.is_none()
                && evidence.applied_fact_version != 0
                && evidence.applied_fact_version == evidence.delivered_fact_version,
            "PAPI recovery facts are still awaiting engine application"
        );
        Ok(checkpoint)
    }

    pub(crate) fn refresh_checkpoint(&self) -> anyhow::Result<PapiApplicationCheckpoint> {
        let facts = self.shared.facts.lock();
        let fact_version = facts.fact_version;
        let evidence = self.shared.evidence.lock();
        anyhow::ensure!(
            evidence.synchronized && evidence.session_generation != 0 && fact_version != 0,
            "PAPI session has no synchronized refresh checkpoint"
        );
        Ok(PapiApplicationCheckpoint {
            session_generation: evidence.session_generation,
            recovery_generation: evidence.recovery_generation,
            fact_version,
            transport_revision: self.shared.transport_revision.load(Ordering::Acquire),
        })
    }

    pub(crate) fn acknowledge_refresh(
        &self,
        checkpoint: PapiApplicationCheckpoint,
    ) -> anyhow::Result<PapiRefreshAcknowledgement> {
        let facts = self.shared.facts.lock();
        let fact_version = facts.fact_version;
        let mut evidence = self.shared.evidence.lock();
        anyhow::ensure!(
            evidence.synchronized
                && evidence.session_generation == checkpoint.session_generation
                && evidence.recovery_generation == checkpoint.recovery_generation
                && self.shared.transport_revision.load(Ordering::Acquire)
                    == checkpoint.transport_revision,
            "Stale PAPI risk-refresh acknowledgement"
        );

        if fact_version != checkpoint.fact_version {
            return Ok(PapiRefreshAcknowledgement::Superseded { fact_version });
        }
        evidence.delivered_fact_version =
            evidence.delivered_fact_version.max(checkpoint.fact_version);
        evidence.applied_fact_version = evidence.applied_fact_version.max(checkpoint.fact_version);
        if evidence
            .pending_application_fact_version
            .is_some_and(|version| version <= checkpoint.fact_version)
        {
            evidence.pending_application_fact_version = None;
        }
        evidence.fallback_recovery.mark_current();
        self.shared.availability_changed.notify_one();
        Ok(PapiRefreshAcknowledgement::Applied {
            fact_version: evidence.applied_fact_version,
        })
    }
}

pub(crate) type PapiRecoveryHandler =
    Arc<dyn Fn(PapiRecoveryBundle) -> anyhow::Result<()> + Send + Sync>;
pub(crate) type PapiIncrementalHandler =
    Arc<dyn Fn(PapiIncrementalBundle) -> anyhow::Result<()> + Send + Sync>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PapiRiskRefreshSignal {
    pub(crate) fact_version: u64,
    pub(crate) reason: String,
    pub(crate) symbols: BTreeSet<String>,
}

pub(crate) type PapiRiskRefreshHandler =
    Arc<dyn Fn(PapiRiskRefreshSignal) -> anyhow::Result<()> + Send + Sync>;

fn acknowledge_application(
    shared: &SessionShared,
    checkpoint: PapiApplicationCheckpoint,
) -> anyhow::Result<()> {
    let facts = shared.facts.lock();
    let mut evidence = shared.evidence.lock();
    anyhow::ensure!(
        evidence.session_generation == checkpoint.session_generation
            && evidence.recovery_generation == checkpoint.recovery_generation
            && shared.transport_revision.load(Ordering::Acquire) == checkpoint.transport_revision
            && evidence.delivered_fact_version == checkpoint.fact_version
            && evidence.pending_application_fact_version == Some(checkpoint.fact_version),
        "Stale PAPI application acknowledgement"
    );
    evidence.applied_fact_version = checkpoint.fact_version;
    evidence.pending_application_fact_version = None;
    if evidence.synchronized
        && evidence.transport_connected
        && checkpoint.fact_version == facts.fact_version
    {
        evidence.fallback_recovery.mark_current();
    }
    shared.availability_changed.notify_one();
    Ok(())
}

/// A no-trading Portfolio Margin private account observation session.
pub struct BinancePapiAccountSession {
    config: BinancePapiReadOnlyConfig,
    reader: BinancePapiReadOnlyClient,
    symbols: Arc<BTreeSet<String>>,
    instruments: Arc<BTreeMap<String, InstrumentAny>>,
    shared: Arc<SessionShared>,
    websocket: Arc<tokio::sync::Mutex<Option<WebSocketClient>>>,
    listen_key: Arc<Mutex<Option<OwnedListenKey>>>,
    tasks: TaskGroup,
    handler: PapiRecoveryHandler,
    incremental_handler: PapiIncrementalHandler,
    risk_refresh_handler: Option<PapiRiskRefreshHandler>,
    monitor_application: bool,
}

impl BinancePapiAccountSession {
    /// Constructs a private observation session without accessing the network.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid configuration or instrument scope.
    pub fn new(
        config: &BinancePapiReadOnlyConfig,
        instruments: Vec<InstrumentAny>,
    ) -> anyhow::Result<Self> {
        let mut session = Self::with_handlers(
            config,
            instruments,
            Arc::new(|_| Ok(())),
            Arc::new(|_| Ok(())),
            None,
        )?;
        session.monitor_application = false;
        Ok(session)
    }

    pub(crate) fn with_handlers(
        config: &BinancePapiReadOnlyConfig,
        instruments: Vec<InstrumentAny>,
        handler: PapiRecoveryHandler,
        incremental_handler: PapiIncrementalHandler,
        risk_refresh_handler: Option<PapiRiskRefreshHandler>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            (1..=256).contains(&instruments.len()),
            "PAPI recovery requires 1 to 256 explicitly scoped instruments"
        );
        let reader = BinancePapiReadOnlyClient::new(config, instruments.clone())?;
        Self::with_reader(
            config,
            instruments,
            reader,
            handler,
            incremental_handler,
            risk_refresh_handler,
        )
    }

    fn with_reader(
        config: &BinancePapiReadOnlyConfig,
        instruments: Vec<InstrumentAny>,
        reader: BinancePapiReadOnlyClient,
        handler: PapiRecoveryHandler,
        incremental_handler: PapiIncrementalHandler,
        risk_refresh_handler: Option<PapiRiskRefreshHandler>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let instrument_count = instruments.len();
        let instrument_map: BTreeMap<_, _> = instruments
            .into_iter()
            .map(|instrument| (instrument.raw_symbol().to_string(), instrument))
            .collect();
        anyhow::ensure!(
            instrument_map.len() == instrument_count,
            "PAPI private-session instrument symbols must be unique"
        );
        let symbols = instrument_map.keys().cloned().collect();
        let evidence =
            BinancePapiRecoveryEvidence::stopped(config.account_id, reader.instrument_ids());

        Ok(Self {
            config: config.clone(),
            reader,
            symbols: Arc::new(symbols),
            instruments: Arc::new(instrument_map),
            shared: Arc::new(SessionShared {
                evidence: Mutex::new(evidence),
                facts: Mutex::new(FactState::new(config.max_rows)),
                queued_bytes: AtomicUsize::new(0),
                overflowed: AtomicBool::new(false),
                restricted: AtomicBool::new(false),
                availability_changed: tokio::sync::Notify::new(),
                request_baseline: tokio::sync::Notify::new(),
                next_owner: AtomicU64::new(0),
                current_owner: AtomicU64::new(0),
                pending_owner: AtomicU64::new(0),
                transport_revision: AtomicU64::new(0),
                invalidation_handler: Mutex::new(None),
            }),
            websocket: Arc::new(tokio::sync::Mutex::new(None)),
            listen_key: Arc::new(Mutex::new(None)),
            tasks: TaskGroup::new(),
            handler,
            incremental_handler,
            risk_refresh_handler,
            monitor_application: true,
        })
    }

    /// Returns the shared read-only REST/report client used by this session.
    #[must_use]
    pub fn read_only_client(&self) -> BinancePapiReadOnlyClient {
        self.reader.clone()
    }

    pub(crate) fn application_acknowledger(&self) -> PapiApplicationAcknowledger {
        PapiApplicationAcknowledger {
            shared: Arc::clone(&self.shared),
        }
    }

    /// Returns current typed recovery evidence with live queue counters.
    #[must_use]
    pub fn evidence(&self) -> BinancePapiRecoveryEvidence {
        self.shared.snapshot_evidence()
    }

    /// Returns whether the account-stream transport is currently active.
    #[must_use]
    pub fn is_connected(&self) -> bool {
        self.shared.evidence.lock().transport_connected
    }

    /// Returns whether the declared recovery scope has converged and been applied.
    #[must_use]
    pub fn is_synchronized(&self) -> bool {
        self.shared.evidence.lock().synchronized
    }

    pub(crate) fn revoke_trading_authorization(&self) {
        self.shared.evidence.lock().trading_authorized = false;
    }

    pub(crate) fn set_invalidation_handler(&self, handler: Arc<dyn Fn() + Send + Sync>) {
        *self.shared.invalidation_handler.lock() = Some(handler);
    }

    /// Confirms that the execution engine applied the exact delivered recovery generation.
    ///
    /// Queue admission or callback success is not application confirmation. A stale, skipped, or
    /// already superseded checkpoint is rejected and cannot advance the trading checkpoint.
    #[cfg(test)]
    pub(crate) fn acknowledge_application(
        &self,
        checkpoint: PapiApplicationCheckpoint,
    ) -> anyhow::Result<()> {
        acknowledge_application(&self.shared, checkpoint)
    }

    /// Starts a new listen-key owner, begins receiving, and performs bounded baseline recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if transport setup, required REST sources, projection, or application fails.
    pub async fn start(&mut self) -> anyhow::Result<()> {
        if self.is_connected() && self.is_synchronized() && self.tasks.is_open() {
            return Ok(());
        }

        if self.tasks.is_open() && self.shared.current_owner.load(Ordering::Acquire) != 0 {
            self.begin_shutdown();
            self.finish_shutdown().await?;
        }

        if !self.tasks.is_open() {
            self.finish_shutdown().await?;
            self.tasks
                .start_generation()
                .map_err(|e| anyhow::anyhow!("Failed to start PAPI task generation: {e}"))?;
        }

        let cancel = self.tasks.cancellation_token();
        self.shared.restricted.store(false, Ordering::Release);
        self.shared.overflowed.store(false, Ordering::Release);
        self.shared.queued_bytes.store(0, Ordering::Release);
        {
            let mut evidence = self.shared.evidence.lock();
            evidence.session_generation = evidence
                .session_generation
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("PAPI session generation overflow"))?;
            evidence.state = BinancePapiSessionState::Connecting;
            evidence.transport_connected = false;
            evidence.synchronized = false;
            evidence.window_start = None;
            evidence.window_end = None;
            evidence.responses.clear();
            evidence.wallet_status = None;
            evidence.wallet_issues.clear();
            evidence.risk_status = None;
            evidence.risk_issues.clear();
            evidence.source_generations.clear();
            evidence.wallet_collection_span_ns = None;
            evidence.risk_collection_span_ns = None;
            evidence.recovery_elapsed_ms = None;
            evidence.issues.clear();
            evidence.risk_application_failure = None;
            evidence.restriction_cause = None;
            evidence.fallback_recovery = BinancePapiFallbackRecovery::default();
            evidence.serialize_application = false;
            evidence.received_fact_version = 0;
            evidence.delivered_fact_version = 0;
            evidence.applied_fact_version = 0;
            evidence.pending_application_fact_version = None;
        }
        let owner = self.next_owner()?;
        let listen_key = match self.reader.create_listen_key().await {
            Ok(listen_key) => listen_key,
            Err(e) => return Err(self.cleanup_failed_start(e).await),
        };
        *self.listen_key.lock() = Some(OwnedListenKey {
            generation: owner,
            _key: listen_key.clone(),
        });
        let (tx, mut rx) = tokio::sync::mpsc::channel(self.config.max_websocket_buffer_messages);
        let websocket = match build_websocket(
            &self.config,
            &listen_key,
            owner,
            tx.clone(),
            Arc::clone(&self.shared),
            cancel.clone(),
        )
        .await
        {
            Ok(websocket) => websocket,
            Err(e) => return Err(self.cleanup_failed_start(e).await),
        };

        *self.websocket.lock().await = Some(websocket);
        self.shared.set_recovering();
        let driver = DriverContext {
            config: self.config.clone(),
            reader: self.reader.clone(),
            symbols: Arc::clone(&self.symbols),
            instruments: Arc::clone(&self.instruments),
            shared: Arc::clone(&self.shared),
            websocket: Arc::clone(&self.websocket),
            listen_key: Arc::clone(&self.listen_key),
            handler: Arc::clone(&self.handler),
            incremental_handler: Arc::clone(&self.incremental_handler),
            monitor_application: self.monitor_application,
            risk_refresh_handler: self.risk_refresh_handler.clone(),
            tx,
        };
        let initial = async {
            let mut owner = owner;

            for _ in 0..MAX_RECOVERY_ROUNDS {
                match recover(&driver, &mut rx, &cancel, true, owner).await? {
                    RecoveryOutcome::Synchronized => return Ok(()),
                    RecoveryOutcome::Superseded => {}
                    RecoveryOutcome::ReplaceListenKey => {
                        replace_listen_key(&driver, &cancel).await?;
                        owner = self.shared.current_owner.load(Ordering::Acquire);
                    }
                }
            }
            anyhow::bail!("PAPI listen key repeatedly expired during initial recovery")
        }
        .await;

        if let Err(e) = initial {
            return Err(self.cleanup_failed_start(e).await);
        }

        self.tasks
            .spawn_named(
                "papi-account-stream",
                run_driver(driver.clone(), rx, cancel.clone()),
            )
            .map_err(|e| anyhow::anyhow!("Failed to start PAPI account-stream driver: {e}"))?;
        self.tasks
            .spawn_named(
                "papi-listen-key-keepalive",
                run_keepalive(driver.clone(), cancel.clone()),
            )
            .map_err(|e| anyhow::anyhow!("Failed to start PAPI listen-key keepalive: {e}"))?;
        self.tasks
            .spawn_named("papi-transport-rotation", run_rotation(driver, cancel))
            .map_err(|e| anyhow::anyhow!("Failed to start PAPI transport rotation: {e}"))?;
        Ok(())
    }

    async fn cleanup_failed_start(&self, error: anyhow::Error) -> anyhow::Error {
        self.begin_shutdown();
        let cleanup = self.finish_shutdown().await;
        self.shared.restrict(error.to_string());

        match cleanup {
            Ok(()) => error,
            Err(cleanup) => anyhow::anyhow!("{error}; PAPI failed-start cleanup failed: {cleanup}"),
        }
    }

    /// Synchronously revokes synchronization and requests cancellation.
    pub fn begin_shutdown(&self) {
        {
            let mut evidence = self.shared.evidence.lock();
            evidence.state = BinancePapiSessionState::Stopping;
            evidence.transport_connected = false;
            evidence.synchronized = false;
        }
        self.tasks.begin_shutdown();
    }

    /// Completes bounded task, socket, and listen-key shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error when owned work cannot be drained inside the configured bounds.
    pub async fn stop(&mut self) -> anyhow::Result<()> {
        self.begin_shutdown();
        self.finish_shutdown().await
    }

    async fn finish_shutdown(&self) -> anyhow::Result<()> {
        if let Some(websocket) = self.websocket.lock().await.take() {
            websocket.disconnect().await;
        }

        if !self.tasks.is_open() {
            self.tasks
                .finish_shutdown(
                    Duration::from_secs(SHUTDOWN_GRACE_SECS),
                    Duration::from_secs(SHUTDOWN_ABORT_SECS),
                )
                .await
                .map_err(|e| anyhow::anyhow!("PAPI session shutdown failed: {e}"))?;
        }

        let owned = self.listen_key.lock().take();
        if let Some(owned) = owned
            && self.shared.current_owner.load(Ordering::Acquire) == owned.generation
        {
            // DELETE is account-global. It is only legal after the current owner has fully drained.
            if let Err(e) = self.reader.close_listen_key().await
                && !matches!(
                    e.downcast_ref::<PapiHttpError>(),
                    Some(PapiHttpError::ListenKeyExpired)
                )
            {
                self.shared
                    .restrict("PAPI listen-key close failed".to_string());
                return Err(e);
            }
        }

        self.shared.current_owner.store(0, Ordering::Release);
        self.shared.pending_owner.store(0, Ordering::Release);
        let mut evidence = self.shared.evidence.lock();
        evidence.state = BinancePapiSessionState::Stopped;
        evidence.transport_connected = false;
        evidence.synchronized = false;
        Ok(())
    }

    fn next_owner(&self) -> anyhow::Result<u64> {
        let owner = allocate_owner(&self.shared)?;
        self.shared.current_owner.store(owner, Ordering::Release);
        self.shared.evidence.lock().listen_key_generation = owner;
        Ok(owner)
    }
}

impl Debug for BinancePapiAccountSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(BinancePapiAccountSession))
            .field("evidence", &self.evidence())
            .finish_non_exhaustive()
    }
}

impl Drop for BinancePapiAccountSession {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

#[derive(Clone)]
struct DriverContext {
    monitor_application: bool,
    config: BinancePapiReadOnlyConfig,
    reader: BinancePapiReadOnlyClient,
    symbols: Arc<BTreeSet<String>>,
    instruments: Arc<BTreeMap<String, InstrumentAny>>,
    shared: Arc<SessionShared>,
    websocket: Arc<tokio::sync::Mutex<Option<WebSocketClient>>>,
    listen_key: Arc<Mutex<Option<OwnedListenKey>>>,
    handler: PapiRecoveryHandler,
    incremental_handler: PapiIncrementalHandler,
    risk_refresh_handler: Option<PapiRiskRefreshHandler>,
    tx: tokio::sync::mpsc::Sender<Inbound>,
}

struct SessionShared {
    evidence: Mutex<BinancePapiRecoveryEvidence>,
    facts: Mutex<FactState>,
    queued_bytes: AtomicUsize,
    overflowed: AtomicBool,
    restricted: AtomicBool,
    availability_changed: tokio::sync::Notify,
    request_baseline: tokio::sync::Notify,
    next_owner: AtomicU64,
    current_owner: AtomicU64,
    pending_owner: AtomicU64,
    transport_revision: AtomicU64,
    invalidation_handler: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl SessionShared {
    fn accepts_owner(&self, owner: u64) -> bool {
        self.current_owner.load(Ordering::Acquire) == owner
            || self.pending_owner.load(Ordering::Acquire) == owner
    }

    fn snapshot_evidence(&self) -> BinancePapiRecoveryEvidence {
        let facts = self.facts.lock();
        let mut evidence = self.evidence.lock().clone();
        evidence.buffered_bytes = self.queued_bytes.load(Ordering::Acquire);
        evidence.retained_facts = facts.fact_count();
        evidence.duplicate_count = facts.duplicate_count;
        evidence.conflict_count = facts.conflict_count;
        evidence.received_fact_version = facts.fact_version;
        evidence
    }

    fn set_recovering(&self) {
        let mut evidence = self.evidence.lock();

        if self.restricted.load(Ordering::Acquire) {
            return;
        }

        evidence
            .fallback_recovery
            .unavailable_since
            .get_or_insert_with(Instant::now);
        evidence.state = BinancePapiSessionState::Recovering;
        evidence.synchronized = false;
        evidence.trading_authorized = false;
        self.transport_revision.fetch_add(1, Ordering::AcqRel);
        drop(evidence);

        if let Some(handler) = self.invalidation_handler.lock().as_ref() {
            handler();
        }
    }

    fn mark_buffer_gap(&self) {
        self.overflowed.store(true, Ordering::Release);
        self.record_restriction("PAPI account-stream buffer overflow".to_owned(), true, true);
    }

    fn restrict(&self, issue: String) {
        self.record_restriction(issue, false, false);
    }

    fn recovery_failed(&self, stage: &str, e: &anyhow::Error, replace_transport: bool) {
        let retryable = e.is::<TransientRecoveryFailure>()
            || e.is::<FillIntervalError>()
            || e.is::<PapiConsistencyError>()
            || e.is::<PapiCoverageError>()
            || e.is::<PapiSchemaError>()
            || e.is::<PapiCommissionError>()
            || e.downcast_ref::<PapiHttpError>()
                .is_some_and(PapiHttpError::recoverable_account_read);
        self.record_restriction(format!("{stage}: {e}"), retryable, replace_transport);
    }

    fn record_restriction(&self, issue: String, retryable: bool, replace_transport: bool) {
        let mut evidence = self.evidence.lock();
        self.restricted.store(true, Ordering::Release);

        let first_failure = evidence.restriction_cause.is_none();

        if first_failure {
            log::error!("PAPI account updates stopped; cached positions may be stale: {issue}");
            evidence.restriction_cause = Some(issue.clone());
        }
        let fallback = &mut evidence.fallback_recovery;
        fallback.unavailable_since.get_or_insert_with(Instant::now);
        fallback.manual_intervention_required |= !retryable;

        if fallback.manual_intervention_required {
            fallback.next_attempt_ns = None;
        }
        fallback.replace_transport |= replace_transport;
        fallback.last_failure = Some(issue.clone());
        self.availability_changed.notify_one();
        evidence.state = BinancePapiSessionState::Restricted;
        evidence.synchronized = false;
        evidence.trading_authorized = false;
        self.transport_revision.fetch_add(1, Ordering::AcqRel);

        if (first_failure || !retryable) && !evidence.issues.contains(&issue) {
            evidence.issues.push(issue);
        }
    }
}

struct OwnedListenKey {
    generation: u64,
    _key: ListenKey,
}

enum Inbound {
    Frame {
        owner: u64,
        epoch: u64,
        bytes: Vec<u8>,
    },
    Transport {
        owner: u64,
        state: SocketState,
    },
    ReplaceListenKey {
        owner: u64,
    },
}

async fn build_websocket(
    config: &BinancePapiReadOnlyConfig,
    listen_key: &ListenKey,
    owner: u64,
    tx: tokio::sync::mpsc::Sender<Inbound>,
    shared: Arc<SessionShared>,
    cancel: CancellationToken,
) -> anyhow::Result<WebSocketClient> {
    let url = format!(
        "{}/{}",
        config.websocket_url.expose_secret().trim_end_matches('/'),
        listen_key.expose_secret(),
    );
    let websocket_config = WebSocketConfig {
        url,
        headers: Vec::new(),
        heartbeat_interval_secs: Some(180),
        heartbeat_payload: None,
        connect_timeout_ms: Some(u64::try_from(config.request_timeout.as_millis())?),
        reconnect_delay_initial_ms: Some(500),
        reconnect_delay_max_ms: Some(10_000),
        reconnect_backoff_factor: Some(2.0),
        reconnect_jitter_ms: Some(100),
        reconnect_max_attempts: Some(8),
        heartbeat_timeout_secs: Some(600),
        idle_timeout_ms: None,
        backend: if config.websocket_url.expose_secret().starts_with("ws://") {
            TransportBackend::Tungstenite
        } else {
            TransportBackend::default()
        },
        proxy_url: config
            .proxy_url
            .as_ref()
            .map(|url| url.expose_secret().to_owned()),
    };
    let frame_tx = tx.clone();
    let frame_shared = Arc::clone(&shared);
    let max_message_bytes = config.max_websocket_message_bytes;
    let max_buffer_bytes = config.max_websocket_buffer_bytes;
    let epoch_handler: EpochMessageHandler = Arc::new(move |epoch, message| {
        if !frame_shared.accepts_owner(owner) {
            return;
        }
        let bytes = match message {
            Message::Text(bytes) | Message::Binary(bytes) => bytes.to_vec(),
            Message::Ping(_) | Message::Pong(_) | Message::Close(_) => return,
        };

        if bytes.as_slice() == RECONNECTED.as_bytes() {
            let _ = frame_tx.try_send(Inbound::Transport {
                owner,
                state: SocketState::Connected,
            });
            return;
        }

        if bytes.len() > max_message_bytes
            || frame_shared
                .queued_bytes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                    queued
                        .checked_add(bytes.len())
                        .filter(|total| *total <= max_buffer_bytes)
                })
                .is_err()
        {
            frame_shared.mark_buffer_gap();
            return;
        }

        if frame_tx
            .try_send(Inbound::Frame {
                owner,
                epoch,
                bytes: bytes.clone(),
            })
            .is_err()
        {
            frame_shared
                .queued_bytes
                .fetch_sub(bytes.len(), Ordering::AcqRel);
            frame_shared.mark_buffer_gap();
        }
    });
    let state_shared = Arc::clone(&shared);
    let state_tx = tx;
    let state_sink = SocketStateSink::new(move |state| {
        if !state_shared.accepts_owner(owner) {
            return;
        }
        {
            let mut evidence = state_shared.evidence.lock();
            evidence.transport_connected = state == SocketState::Connected;
            evidence.synchronized = false;

            if !state_shared.restricted.load(Ordering::Acquire) {
                evidence.state = BinancePapiSessionState::Recovering;
            }
        }

        state_shared.set_recovering();

        if state_tx
            .try_send(Inbound::Transport { owner, state })
            .is_err()
        {
            state_shared.mark_buffer_gap();
        }
    });

    WebSocketClient::epoch_builder()
        .config(websocket_config)
        .epoch_handler(epoch_handler)
        .state_sink(state_sink)
        .cancellation_token(cancel)
        .connect()
        .await
        .map_err(|_| TransientRecoveryFailure("Failed to connect PAPI private WebSocket").into())
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct TransientRecoveryFailure(&'static str);

impl DriverContext {
    // Only the serial driver claims a deadline and runs the resulting recovery
    fn fallback_deadline(&self, claim: bool) -> Option<Instant> {
        let facts = self.shared.facts.lock();
        let mut evidence = self.shared.evidence.lock();
        let current = evidence.synchronized
            && evidence.transport_connected
            && (!self.monitor_application
                || (evidence.pending_application_fact_version.is_none()
                    && evidence.applied_fact_version == facts.fact_version));
        let fallback = &mut evidence.fallback_recovery;
        if current {
            fallback.mark_current();
            return None;
        }

        if fallback.manual_intervention_required {
            fallback.next_attempt_ns = None;
            return None;
        }
        let now = Instant::now();
        let since = *fallback.unavailable_since.get_or_insert(now);
        let deadline = fallback
            .retry_at
            .unwrap_or(since + self.config.account_recovery_timeout);
        let wall_time = self.reader.now();
        let delay = deadline.saturating_duration_since(now);
        fallback.next_attempt_ns = Some(
            wall_time
                .as_u64()
                .saturating_add(delay.as_nanos() as u64)
                .into(),
        );

        if claim {
            if !delay.is_zero() {
                return None;
            }

            if fallback.attempts == 0 {
                fallback.first_attempt_ns = Some(wall_time);
            }
            fallback.attempts = fallback.attempts.saturating_add(1);
            fallback.last_attempt_ns = Some(wall_time);
            fallback.next_attempt_ns = None;
            // The full REST window covers the prior dropped frames. A new overflow
            // during this attempt invalidates the replacement collection independently.
            self.shared.overflowed.store(false, Ordering::Release);
            self.shared.restricted.store(false, Ordering::Release);
            evidence.synchronized = false;
            evidence.trading_authorized = false;
        }
        Some(deadline)
    }

    fn schedule_retry(&self) {
        let mut evidence = self.shared.evidence.lock();
        let fallback = &mut evidence.fallback_recovery;
        let backoff =
            Duration::from_secs((1u64 << fallback.attempts.saturating_sub(1).min(6)).min(60));
        let delay = if evidence.synchronized {
            backoff.max(self.config.account_recovery_timeout)
        } else {
            backoff
        };
        evidence.fallback_recovery.retry_at = Some(Instant::now() + delay);
    }
}

async fn run_driver(
    context: DriverContext,
    mut rx: tokio::sync::mpsc::Receiver<Inbound>,
    cancel: CancellationToken,
) {
    loop {
        let (capacity_paused, awaiting_rollover_ack) = {
            let mut facts = context.shared.facts.lock();
            let evidence = context.shared.evidence.lock();

            if evidence.synchronized {
                let applied = if context.monitor_application {
                    evidence.applied_fact_version
                } else {
                    facts.fact_version
                };
                facts.finish_rollover(applied);
            }
            (
                facts.needs_rollover(),
                facts.pending_rollover.is_some() && evidence.synchronized,
            )
        };

        if capacity_paused
            && !awaiting_rollover_ack
            && !context.shared.restricted.load(Ordering::Acquire)
        {
            context.shared.record_restriction(
                "PAPI account-stream fact retention requires a new baseline".to_owned(),
                true,
                false,
            );
        }
        let deadline = context.fallback_deadline(false);
        // Keep later deltas from replacing a fallback mass-status checkpoint before engine application
        let awaiting_baseline = {
            let evidence = context.shared.evidence.lock();
            context.monitor_application
                && evidence.synchronized
                && (evidence.serialize_application || evidence.fallback_recovery.attempts > 0)
                && evidence.pending_application_fact_version.is_some()
        };
        let action = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = context.shared.availability_changed.notified() => continue,
            () = async {
                if let Some(at) = deadline {
                    time::sleep_until(at).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                if context.fallback_deadline(true).is_some() {
                    let replace = {
                        let evidence = context.shared.evidence.lock();
                        !evidence.transport_connected || evidence.fallback_recovery.replace_transport
                    };

                    if replace && let Err(e) = replace_listen_key(&context, &cancel).await {
                        context.shared.recovery_failed("listen-key replacement", &e, true);
                    } else {
                        recover_account(&context, &mut rx, &cancel).await;
                    }
                    context.schedule_retry();
                }
                continue;
            }
            () = context.shared.request_baseline.notified(), if !awaiting_baseline && !capacity_paused => Ok(InboundAction::Recover),
            inbound = rx.recv(), if !awaiting_baseline && !capacity_paused => {
                let Some(inbound) = inbound else { break };
                process_inbound(&context.shared, &context.symbols, inbound)
            }
        };

        match action {
            Ok(InboundAction::Ignore) => continue,
            Ok(InboundAction::RefreshRisk { signal, .. })
                if context.risk_refresh_handler.is_some() && {
                    let evidence = context.shared.evidence.lock();
                    evidence.synchronized && evidence.risk_application_failure.is_none()
                } =>
            {
                if let Err(e) =
                    context
                        .risk_refresh_handler
                        .as_ref()
                        .expect("risk refresh handler was checked")(signal)
                {
                    context.shared.restrict(e.to_string());
                }
                continue;
            }
            Ok(InboundAction::ReplaceListenKey)
                if context.shared.restricted.load(Ordering::Acquire) =>
            {
                context
                    .shared
                    .evidence
                    .lock()
                    .fallback_recovery
                    .replace_transport = true;
                continue;
            }
            Ok(InboundAction::ReplaceListenKey) => {
                if let Err(e) = replace_listen_key(&context, &cancel).await {
                    context
                        .shared
                        .recovery_failed("listen-key replacement", &e, true);
                    continue;
                }
            }
            Ok(InboundAction::DeliverOrder {
                delta,
                fact_version,
            }) if context.shared.evidence.lock().synchronized => {
                let owner = context.shared.current_owner.load(Ordering::Acquire);

                if let Err(e) = deliver_incremental(&context, &delta, fact_version, owner) {
                    context.shared.restrict(e.to_string());
                }
                continue;
            }
            Ok(
                InboundAction::DeliverOrder { .. }
                | InboundAction::RefreshRisk { .. }
                | InboundAction::Recover,
            ) => {}
            Err(e) => {
                context.shared.restrict(e);
                continue;
            }
        }

        let debounce = nautilus_common::live::dst::time::sleep(context.config.refresh_debounce);
        tokio::pin!(debounce);
        let mut replace_owner = false;

        loop {
            if context.shared.facts.lock().needs_rollover() {
                break;
            }
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                () = &mut debounce => break,
                inbound = rx.recv() => {
                    let Some(inbound) = inbound else {
                        return;
                    };

                    match process_inbound(&context.shared, &context.symbols, inbound) {
                        Ok(InboundAction::DeliverOrder {
                            delta,
                            fact_version,
                        }) if context.shared.evidence.lock().synchronized => {
                            let owner = context.shared.current_owner.load(Ordering::Acquire);

                            if let Err(e) =
                                deliver_incremental(&context, &delta, fact_version, owner)
                            {
                                context.shared.restrict(e.to_string());
                                break;
                            }
                        }
                        Ok(InboundAction::ReplaceListenKey) => {
                            replace_owner = true;
                            break;
                        }
                        Ok(
                            InboundAction::Ignore
                            | InboundAction::DeliverOrder { .. }
                            | InboundAction::RefreshRisk { .. }
                            | InboundAction::Recover,
                        ) => {}
                        Err(e) => {
                            context.shared.restrict(e);
                            break;
                        }
                    }
                }
            }
        }

        if context.shared.restricted.load(Ordering::Acquire)
            || context.shared.facts.lock().needs_rollover()
        {
            continue;
        }

        if replace_owner {
            if let Err(e) = replace_listen_key(&context, &cancel).await {
                context
                    .shared
                    .recovery_failed("listen-key replacement", &e, true);
            }
            continue;
        }

        recover_account(&context, &mut rx, &cancel).await;
    }
}

async fn recover_account(
    context: &DriverContext,
    rx: &mut tokio::sync::mpsc::Receiver<Inbound>,
    cancel: &CancellationToken,
) {
    let owner = context.shared.current_owner.load(Ordering::Acquire);
    let result = recover(context, rx, cancel, false, owner).await;

    match result {
        Ok(RecoveryOutcome::Synchronized) => {}
        Ok(RecoveryOutcome::Superseded) => {
            if context.shared.evidence.lock().transport_connected {
                context.shared.request_baseline.notify_one();
            }
        }
        Ok(RecoveryOutcome::ReplaceListenKey) => {
            if let Err(e) = replace_listen_key(context, cancel).await {
                context
                    .shared
                    .recovery_failed("listen-key replacement", &e, true);
            }
        }
        Err(_) if context.shared.overflowed.load(Ordering::Acquire) => {
            context.shared.mark_buffer_gap();
        }
        Err(e) => context
            .shared
            .recovery_failed("account reconciliation", &e, false),
    }
}

async fn run_keepalive(context: DriverContext, cancel: CancellationToken) {
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = nautilus_common::live::dst::time::sleep(
                context.config.listen_key_keepalive_interval,
            ) => {}
        }

        if context.shared.current_owner.load(Ordering::Acquire) == 0 {
            continue;
        }

        if let Err(e) = context.reader.keepalive_listen_key().await {
            let owner = context.shared.current_owner.load(Ordering::Acquire);

            if matches!(
                e.downcast_ref::<PapiHttpError>(),
                Some(PapiHttpError::ListenKeyExpired)
            ) {
                let _ = context.tx.send(Inbound::ReplaceListenKey { owner }).await;
            } else {
                context
                    .shared
                    .recovery_failed("listen-key keepalive", &e, true);
            }
        }
    }
}

async fn run_rotation(context: DriverContext, cancel: CancellationToken) {
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = nautilus_common::live::dst::time::sleep(
                context.config.transport_rotation_interval,
            ) => {}
        }

        let accepted = context
            .websocket
            .lock()
            .await
            .as_ref()
            .is_some_and(WebSocketClient::request_reconnect);

        if !accepted {
            context.shared.record_restriction(
                "PAPI planned transport rotation was not accepted".to_string(),
                true,
                true,
            );
        }
    }
}

async fn replace_listen_key(
    context: &DriverContext,
    cancel: &CancellationToken,
) -> anyhow::Result<()> {
    let old_owner = context.shared.current_owner.load(Ordering::Acquire);
    let new_owner = allocate_owner(&context.shared)?;
    context
        .shared
        .pending_owner
        .store(new_owner, Ordering::Release);
    let replacement = async {
        anyhow::ensure!(!cancel.is_cancelled(), "PAPI session is stopping");
        let listen_key = context.reader.create_listen_key().await?;
        anyhow::ensure!(
            !cancel.is_cancelled()
                && context.shared.current_owner.load(Ordering::Acquire) == old_owner,
            "PAPI listen-key replacement became stale"
        );
        let websocket = build_websocket(
            &context.config,
            &listen_key,
            new_owner,
            context.tx.clone(),
            Arc::clone(&context.shared),
            cancel.child_token(),
        )
        .await?;
        Ok::<_, anyhow::Error>((listen_key, websocket))
    }
    .await;
    let (listen_key, replacement) = match replacement {
        Ok(replacement) => replacement,
        Err(e) => {
            context.shared.pending_owner.store(0, Ordering::Release);
            return Err(e);
        }
    };

    if cancel.is_cancelled() || context.shared.current_owner.load(Ordering::Acquire) != old_owner {
        context.shared.pending_owner.store(0, Ordering::Release);
        replacement.disconnect().await;
        anyhow::bail!("PAPI listen-key replacement became stale");
    }

    context
        .shared
        .current_owner
        .store(new_owner, Ordering::Release);
    context.shared.pending_owner.store(0, Ordering::Release);
    let old_websocket = context.websocket.lock().await.replace(replacement);
    *context.listen_key.lock() = Some(OwnedListenKey {
        generation: new_owner,
        _key: listen_key,
    });
    {
        let mut evidence = context.shared.evidence.lock();
        evidence.listen_key_generation = new_owner;
        evidence.fallback_recovery.replace_transport = false;
    }

    if let Some(old_websocket) = old_websocket {
        old_websocket.disconnect().await;
    }
    Ok(())
}

fn allocate_owner(shared: &SessionShared) -> anyhow::Result<u64> {
    let previous = shared
        .next_owner
        .try_update(Ordering::AcqRel, Ordering::Acquire, |owner| {
            owner.checked_add(1)
        })
        .map_err(|_| anyhow::anyhow!("PAPI listen-key generation overflow"))?;
    let owner = previous + 1;
    Ok(owner)
}

fn deliver_incremental(
    context: &DriverContext,
    delta: &OrderDelta,
    fact_version: u64,
    owner: u64,
) -> anyhow::Result<()> {
    let instrument = context
        .instruments
        .get(&delta.order.symbol)
        .ok_or_else(|| anyhow::anyhow!("PAPI stream order instrument is outside session scope"))?;
    let (order, fills) = incremental_reports(
        delta,
        context.config.account_id,
        instrument,
        context.reader.now(),
    )?;
    let (session_generation, recovery_generation) = {
        let evidence = context.shared.evidence.lock();
        anyhow::ensure!(
            evidence.synchronized
                && evidence.session_generation != 0
                && context.shared.current_owner.load(Ordering::Acquire) == owner,
            "Stale PAPI incremental delivery"
        );
        (evidence.session_generation, evidence.recovery_generation)
    };
    let checkpoint = PapiApplicationCheckpoint {
        session_generation,
        recovery_generation,
        fact_version,
        transport_revision: context.shared.transport_revision.load(Ordering::Acquire),
    };
    let previous_application = {
        let mut evidence = context.shared.evidence.lock();
        let previous = (
            evidence.delivered_fact_version,
            evidence.pending_application_fact_version,
        );
        evidence.delivered_fact_version = fact_version;
        evidence.pending_application_fact_version = Some(fact_version);
        previous
    };

    if let Err(e) = (context.incremental_handler)(PapiIncrementalBundle {
        order,
        fills,
        checkpoint,
    }) {
        let mut evidence = context.shared.evidence.lock();
        if evidence.pending_application_fact_version == Some(fact_version) {
            evidence.delivered_fact_version = previous_application.0;
            evidence.pending_application_fact_version = previous_application.1;
        }
        return Err(e);
    }

    let mut facts = context.shared.facts.lock();
    let mut evidence = context.shared.evidence.lock();
    anyhow::ensure!(
        evidence.synchronized
            && evidence.session_generation == session_generation
            && evidence.recovery_generation == recovery_generation
            && context.shared.current_owner.load(Ordering::Acquire) == owner
            && facts.fact_version >= fact_version,
        "Stale PAPI incremental delivery"
    );
    facts.clear_order_sources(&delta.order.symbol);
    evidence.received_fact_version = facts.fact_version;
    evidence.retained_facts = facts.fact_count();
    evidence.duplicate_count = facts.duplicate_count;
    evidence.conflict_count = facts.conflict_count;
    Ok(())
}

async fn recover(
    context: &DriverContext,
    rx: &mut tokio::sync::mpsc::Receiver<Inbound>,
    cancel: &CancellationToken,
    initial: bool,
    owner: u64,
) -> anyhow::Result<RecoveryOutcome> {
    let config = &context.config;
    let reader = &context.reader;
    let symbols = &context.symbols;
    let shared = &context.shared;
    anyhow::ensure!(!cancel.is_cancelled(), "PAPI session is stopping");
    anyhow::ensure!(
        !shared.restricted.load(Ordering::Acquire),
        "PAPI session has an unresolved restriction"
    );
    shared.set_recovering();
    let transport_revision = shared.transport_revision.load(Ordering::Acquire);
    let recovery_started = Instant::now();
    let window_end = reader.now();
    let outage = shared
        .evidence
        .lock()
        .fallback_recovery
        .unavailable_since
        .map_or(Duration::ZERO, |since| since.elapsed());
    let lookback_ns = u64::try_from(config.recovery_lookback.max(outage).as_nanos())?;
    let mut window_start: UnixNanos = window_end
        .as_u64()
        .checked_sub(lookback_ns)
        .ok_or_else(|| anyhow::anyhow!("PAPI recovery lookback exceeds timestamp bounds"))?
        .into();
    {
        let facts = shared.facts.lock();
        let applied = shared.evidence.lock().applied_fact_version;
        for (_, fill) in facts.fills_after(applied) {
            window_start = window_start.min(super::reports::milliseconds(fill.trade_time_ms)?);
        }
    }
    let recovery_generation = {
        let mut evidence = shared.evidence.lock();
        evidence.recovery_generation = evidence
            .recovery_generation
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("PAPI recovery generation overflow"))?;
        evidence.window_start = Some(window_start);

        evidence.recovery_generation
    };
    let fallback = shared.evidence.lock().fallback_recovery.attempts > 0;
    let mut stable_result = None;

    for round in 0..MAX_RECOVERY_ROUNDS {
        shared.facts.lock().clear_dirty_sources();
        let window_end = reader.now();
        shared.evidence.lock().window_end = Some(window_end);
        // In a moving market take the wallet and risk observations after the history
        // batch, so they include account notifications received during the history read.
        let replay_round =
            fallback || round + 1 == MAX_RECOVERY_ROUNDS || shared.facts.lock().needs_rollover();
        let projection = if replay_round {
            None
        } else {
            reader.refresh_account_observations().await?;
            Some(reader.account_projection(config.operation_timeout, config.operation_timeout)?)
        };
        let paged = fallback && shared.evidence.lock().fallback_recovery.rebuild_in_pages;
        let snapshot = if paged {
            reader.rebuild_mass_status(window_start, window_end).await?
        } else {
            reader
                .collect_mass_status(window_start, window_end, true)
                .await
                .inspect_err(|e| {
                    if matches!(
                        e.downcast_ref::<PapiHttpError>(),
                        Some(PapiHttpError::Budget)
                    ) {
                        shared.evidence.lock().fallback_recovery.rebuild_in_pages = true;
                    }
                })?
        };

        let mut updates = Vec::new();
        let mut account_updates = Vec::new();
        let mut can_replay = replay_round;
        // Take a finite prefix. Later messages remain in the bounded session queue.
        for _ in 0..rx.len() {
            if shared.facts.lock().needs_rollover() {
                break;
            }
            let Ok(inbound) = rx.try_recv() else { break };
            match process_inbound(shared, symbols, inbound).map_err(anyhow::Error::msg)? {
                InboundAction::ReplaceListenKey => {
                    return Ok(RecoveryOutcome::ReplaceListenKey);
                }
                InboundAction::DeliverOrder { delta, .. } if can_replay => {
                    let instrument =
                        context
                            .instruments
                            .get(&delta.order.symbol)
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "PAPI recovery order is outside the instrument scope"
                                )
                            })?;
                    updates.push(incremental_reports(
                        &delta,
                        config.account_id,
                        instrument,
                        window_end,
                    )?);
                }
                InboundAction::RefreshRisk { positions, .. } if can_replay => {
                    account_updates.extend(positions);
                }
                InboundAction::DeliverOrder { .. }
                | InboundAction::RefreshRisk { .. }
                | InboundAction::Recover => can_replay = false,
                InboundAction::Ignore => {}
            }
        }

        if shared.overflowed.load(Ordering::Acquire) {
            return Err(TransientRecoveryFailure("PAPI account-stream buffer overflow").into());
        }

        let dirty = shared.facts.lock().has_dirty_sources();
        if !replay_round && !dirty {
            stable_result = Some((projection, snapshot, replay_round));
            break;
        }

        if replay_round && (!dirty || can_replay) {
            let mut snapshot = snapshot;
            if replay_recovery_updates(
                &mut snapshot,
                updates,
                account_updates,
                &context.instruments,
            )? {
                stable_result = Some((projection, snapshot, replay_round));
                break;
            }
        }

        if round + 1 == MAX_RECOVERY_ROUNDS {
            return Err(TransientRecoveryFailure(
                "PAPI recovery did not converge within the recheck bound",
            )
            .into());
        }
    }

    let (projection, mut snapshot, replay_round) =
        stable_result.ok_or_else(|| anyhow::anyhow!("PAPI recovery produced no stable result"))?;

    validate_gap_fills(context, &snapshot)?;
    let projection = match projection {
        Some(projection) => projection,
        None => {
            reader.refresh_account_observations().await?;
            reader.account_projection(config.operation_timeout, config.operation_timeout)?
        }
    };
    validate_projection(&projection)?;
    anyhow::ensure!(
        snapshot.issues.as_slice() == [KNOWN_HISTORY_LIMITATION],
        "PAPI historical recovery has unresolved source failures: {:?}",
        snapshot.issues
    );
    let account_state = projection
        .account_state
        .ok_or_else(|| anyhow::anyhow!("PAPI wallet projection produced no account state"))?;
    snapshot.mass_status.client_id = *crate::consts::BINANCE_PAPI_CLIENT_ID;
    let fact_version = {
        let mut facts = shared.facts.lock();

        // A complete REST baseline advances application evidence even for an empty account
        facts.fact_version = facts
            .fact_version
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("PAPI fact version overflow"))?;
        facts.fact_version
    };

    {
        let evidence = shared.evidence.lock();
        anyhow::ensure!(!cancel.is_cancelled(), "PAPI session is stopping");
        anyhow::ensure!(
            !shared.restricted.load(Ordering::Acquire)
                && !shared.overflowed.load(Ordering::Acquire),
            "PAPI session has an unresolved restriction"
        );

        if shared.transport_revision.load(Ordering::Acquire) != transport_revision
            || !evidence.transport_connected
        {
            return Ok(RecoveryOutcome::Superseded);
        }
        anyhow::ensure!(
            evidence.recovery_generation == recovery_generation
                && evidence.session_generation != 0
                && shared.current_owner.load(Ordering::Acquire) == owner,
            "Stale PAPI recovery result"
        );
    }

    let checkpoint = PapiApplicationCheckpoint {
        session_generation: shared.evidence.lock().session_generation,
        recovery_generation,
        fact_version,
        transport_revision,
    };
    let previous_application = {
        let mut evidence = shared.evidence.lock();
        let previous = (
            evidence.delivered_fact_version,
            evidence.pending_application_fact_version,
        );
        evidence.delivered_fact_version = fact_version;
        evidence.pending_application_fact_version = Some(fact_version);
        previous
    };

    if let Err(e) = (context.handler)(PapiRecoveryBundle {
        account_state,
        snapshot: snapshot.clone(),
        initial,
        checkpoint,
    }) {
        let mut evidence = shared.evidence.lock();
        if evidence.recovery_generation == recovery_generation
            && evidence.pending_application_fact_version == Some(fact_version)
        {
            evidence.delivered_fact_version = previous_application.0;
            evidence.pending_application_fact_version = previous_application.1;
        }
        return Err(e);
    }

    let transport_epoch = if shared.current_owner.load(Ordering::Acquire) == owner {
        shared.evidence.lock().transport_epoch
    } else {
        0
    };
    let mut facts = shared.facts.lock();
    let mut evidence = shared.evidence.lock();

    if shared.transport_revision.load(Ordering::Acquire) != transport_revision
        || !evidence.transport_connected
    {
        return Ok(RecoveryOutcome::Superseded);
    }

    if cancel.is_cancelled()
        || evidence.recovery_generation != recovery_generation
        || evidence.session_generation == 0
        || shared.current_owner.load(Ordering::Acquire) != owner
    {
        anyhow::bail!("Stale PAPI recovery result")
    }

    if facts.needs_rollover() {
        let cutoff = i64::try_from(snapshot.window_end.as_u64() / 1_000_000)?;
        facts.pending_rollover = Some((fact_version, cutoff));
    }
    evidence.serialize_application |= replay_round;
    evidence.restriction_cause = None;
    evidence.state = BinancePapiSessionState::Synchronized;
    evidence.synchronized = true;
    evidence.trading_authorized = false;
    evidence.received_fact_version = fact_version;
    evidence.transport_epoch = transport_epoch;
    evidence.responses = snapshot.responses;
    evidence.wallet_status = Some(projection.wallet_status);
    evidence.wallet_issues = projection.wallet_issues;
    evidence.risk_status = Some(projection.risk_status);
    evidence.risk_issues = projection.risk_issues;
    evidence.source_generations = projection.source_generations;
    evidence.wallet_collection_span_ns = projection.wallet_collection_span_ns;
    evidence.risk_collection_span_ns = projection.risk_collection_span_ns;
    evidence.recovery_elapsed_ms = Some(recovery_started.elapsed().as_millis());
    evidence.issues = snapshot.issues;
    evidence.buffered_messages = rx.len();
    evidence.buffered_bytes = shared.queued_bytes.load(Ordering::Acquire);
    evidence.retained_facts = facts.fact_count();
    evidence.duplicate_count = facts.duplicate_count;
    evidence.conflict_count = facts.conflict_count;
    Ok(RecoveryOutcome::Synchronized)
}

enum RecoveryOutcome {
    Synchronized,
    Superseded,
    ReplaceListenKey,
}

fn validate_gap_fills(
    context: &DriverContext,
    snapshot: &BinancePapiReadOnlySnapshot,
) -> anyhow::Result<()> {
    let reports = snapshot.mass_status.fill_reports();
    let fills: BTreeMap<_, _> = reports
        .values()
        .flatten()
        .map(|fill| ((fill.instrument_id, fill.trade_id.to_string()), fill))
        .collect();
    let facts = context.shared.facts.lock();
    let applied = context.shared.evidence.lock().applied_fact_version;
    for (order, observed) in facts.fills_after(applied) {
        let symbol = &order.symbol;
        let instrument = context
            .instruments
            .get(symbol)
            .ok_or_else(|| anyhow::anyhow!("PAPI gap fill is outside the recovery scope"))?;
        let key = (instrument.id(), observed.trade_id.to_string());
        let report = fills.get(&key).ok_or(TransientRecoveryFailure(
            "PAPI trade history is missing a private-stream fill",
        ))?;
        let (family, id) = crate::reports::parse::decode_order_id(report.venue_order_id, symbol)?;
        // REST normalizes a verified conditional child to its algo parent's identities
        let linked = family == crate::reports::parse::OrderFamily::Algo
            || (id == order.order_id
                && report
                    .client_order_id
                    .is_some_and(|id| id.as_str() == order.client_order_id));
        let liquidity = if observed.maker {
            LiquiditySide::Maker
        } else {
            LiquiditySide::Taker
        };
        anyhow::ensure!(
            linked
                && report.order_side == order.side
                && report.ts_event == super::reports::milliseconds(observed.trade_time_ms)?
                && report.liquidity_side == liquidity
                && report.last_qty.as_decimal() == observed.quantity
                && report.last_px.as_decimal() == observed.price
                && report.commission.as_decimal() == observed.commission
                && report.commission.currency.code.as_str() == observed.commission_asset,
            PapiConsistencyError::new(
                "userTrades/private stream",
                "conflicting fill evidence",
                observed.trade_id
            )
        );
    }
    Ok(())
}

fn validate_projection(projection: &BinancePapiAccountProjection) -> anyhow::Result<()> {
    anyhow::ensure!(
        !projection.trading_authorized,
        "PAPI issue #4 projection cannot authorize trading"
    );
    let mut transient = None;

    for (source, status, issues) in [
        (
            "wallet",
            projection.wallet_status,
            &projection.wallet_issues,
        ),
        ("risk", projection.risk_status, &projection.risk_issues),
    ] {
        if status == BinancePapiProjectionStatus::Available {
            continue;
        }
        let detail = format!(
            "PAPI {source} projection is unavailable: {status:?}: {}",
            issues.join("; ")
        );

        match status {
            BinancePapiProjectionStatus::Inconsistent
            | BinancePapiProjectionStatus::Missing
            | BinancePapiProjectionStatus::Stale
            | BinancePapiProjectionStatus::Refreshing => {
                transient.get_or_insert(detail);
            }
            _ => anyhow::bail!(detail),
        }
    }

    if let Some(detail) = transient {
        return Err(anyhow::Error::new(TransientRecoveryFailure(
            "PAPI account observations require a fresh collection",
        ))
        .context(detail));
    }
    Ok(())
}

#[expect(
    clippy::large_enum_variant,
    reason = "Inbound actions are ephemeral and immediately consumed"
)]
enum InboundAction {
    Ignore,
    DeliverOrder {
        delta: OrderDelta,
        fact_version: u64,
    },
    RefreshRisk {
        signal: PapiRiskRefreshSignal,
        positions: Vec<(String, rust_decimal::Decimal, i64)>,
    },
    Recover,
    ReplaceListenKey,
}

fn process_inbound(
    shared: &SessionShared,
    symbols: &BTreeSet<String>,
    inbound: Inbound,
) -> Result<InboundAction, String> {
    match inbound {
        Inbound::Frame {
            owner,
            epoch,
            bytes,
        } => {
            shared.queued_bytes.fetch_sub(bytes.len(), Ordering::AcqRel);

            if owner != shared.current_owner.load(Ordering::Acquire) {
                return Ok(InboundAction::Ignore);
            }
            shared.evidence.lock().transport_epoch = epoch;
            let event = parse_event(&bytes).map_err(|e| e.to_string())?;

            if !event_in_scope(&event, symbols) {
                return Err("PAPI account-stream event is outside declared instruments".to_string());
            }

            if matches!(event, PapiWsEvent::ListenKeyExpired { .. }) {
                return Ok(InboundAction::ReplaceListenKey);
            }
            let risk_refresh = match &event {
                PapiWsEvent::Account(account) => Some((
                    account.reason.clone(),
                    account
                        .positions
                        .iter()
                        .map(|p| (p.symbol.clone(), p.quantity, account.transaction_time_ms))
                        .collect(),
                    account
                        .positions
                        .iter()
                        .map(|position| position.symbol.clone())
                        .collect(),
                )),
                _ => None,
            };
            let application = shared.facts.lock().apply(event)?;

            if !application.changed {
                Ok(InboundAction::Ignore)
            } else if let Some(delta) = application.order {
                Ok(InboundAction::DeliverOrder {
                    delta,
                    fact_version: application.version,
                })
            } else if application.refresh_risk {
                let (reason, positions, symbols) = risk_refresh.ok_or_else(|| {
                    "PAPI risk refresh did not come from an account event".to_string()
                })?;
                Ok(InboundAction::RefreshRisk {
                    positions,
                    signal: PapiRiskRefreshSignal {
                        fact_version: application.version,
                        reason,
                        symbols,
                    },
                })
            } else if application.requires_recovery {
                Ok(InboundAction::Recover)
            } else {
                Err("PAPI fact application produced no delivery or recovery action".to_string())
            }
        }
        Inbound::Transport { owner, state } => {
            if owner != shared.current_owner.load(Ordering::Acquire) {
                return Ok(InboundAction::Ignore);
            }

            if state != SocketState::Connected {
                return Ok(InboundAction::Ignore);
            }
            Ok(InboundAction::Recover)
        }
        Inbound::ReplaceListenKey { owner } => {
            if owner == shared.current_owner.load(Ordering::Acquire) {
                Ok(InboundAction::ReplaceListenKey)
            } else {
                Ok(InboundAction::Ignore)
            }
        }
    }
}

fn event_in_scope(event: &PapiWsEvent, symbols: &BTreeSet<String>) -> bool {
    match event {
        PapiWsEvent::Order(order) => symbols.contains(&order.symbol),
        PapiWsEvent::Algo(algo) => symbols.contains(&algo.symbol),
        PapiWsEvent::Account(account) => account
            .positions
            .iter()
            .all(|position| symbols.contains(&position.symbol)),
        PapiWsEvent::Dirty(_) | PapiWsEvent::ListenKeyExpired { .. } => true,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use futures_util::{SinkExt, StreamExt};
    use nautilus_core::{string::secret::SecretString, time::AtomicTime};
    use rstest::rstest;
    use rust_decimal_macros::dec;
    use serde_json::json;
    use tokio_tungstenite::{accept_async, tungstenite::Message as WsMessage};

    use super::*;
    use crate::testing::{self, MockServer, Reply};

    #[rstest]
    #[case(
        BinancePapiProjectionStatus::Stale,
        BinancePapiProjectionStatus::Available,
        true
    )]
    #[case(
        BinancePapiProjectionStatus::Available,
        BinancePapiProjectionStatus::Refreshing,
        true
    )]
    #[case(
        BinancePapiProjectionStatus::Inconsistent,
        BinancePapiProjectionStatus::Missing,
        true
    )]
    #[case(
        BinancePapiProjectionStatus::Stale,
        BinancePapiProjectionStatus::Unsupported,
        false
    )]
    #[case(
        BinancePapiProjectionStatus::Failed,
        BinancePapiProjectionStatus::Available,
        false
    )]
    fn projection_recovery_requires_fresh_supported_sources(
        #[case] wallet_status: BinancePapiProjectionStatus,
        #[case] risk_status: BinancePapiProjectionStatus,
        #[case] retryable: bool,
    ) {
        let projection = BinancePapiAccountProjection {
            account_id: AccountId::from("BINANCE-001"),
            account_state: None,
            wallet_status,
            wallet_issues: vec!["wallet source".into()],
            risk_status,
            risk_issues: vec!["risk source".into()],
            source_generations: Vec::new(),
            wallet_collection_span_ns: None,
            risk_collection_span_ns: None,
            trading_authorized: false,
        };
        let e = validate_projection(&projection).unwrap_err();
        assert_eq!(e.is::<TransientRecoveryFailure>(), retryable);
        assert!(e.to_string().contains("source"));
    }

    fn test_session(
        config: &BinancePapiReadOnlyConfig,
        handler: PapiRecoveryHandler,
        incremental_handler: PapiIncrementalHandler,
        risk_refresh_handler: Option<PapiRiskRefreshHandler>,
    ) -> BinancePapiAccountSession {
        let instruments = vec![testing::instrument("BTCUSDT")];
        let reader = BinancePapiReadOnlyClient::from_parts(
            config,
            instruments.clone(),
            testing::gate(),
            Arc::new(AtomicTime::default()),
        )
        .unwrap();
        BinancePapiAccountSession::with_reader(
            config,
            instruments,
            reader,
            handler,
            incremental_handler,
            risk_refresh_handler,
        )
        .unwrap()
    }

    async fn websocket_server(
        first_event: String,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedSender<String>,
        tokio::task::JoinHandle<()>,
        Arc<AtomicBool>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let connected = Arc::new(AtomicBool::new(false));
        let server_connected = Arc::clone(&connected);
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut websocket = accept_async(stream).await.unwrap();
            server_connected.store(true, Ordering::Release);
            websocket
                .send(WsMessage::Text(first_event.into()))
                .await
                .unwrap();

            loop {
                tokio::select! {
                    command = rx.recv() => {
                        let Some(command) = command else { break };
                        if websocket.send(WsMessage::Text(command.into())).await.is_err() {
                            break;
                        }
                    }
                    message = websocket.next() => {
                        match message {
                            Some(Ok(WsMessage::Close(_)) | Err(_)) | None => break,
                            _ => {}
                        }
                    }
                }
            }
        });
        (url, tx, task, connected)
    }

    fn partial_account_event() -> String {
        json!({
            "e": "ACCOUNT_UPDATE",
            "E": 1_700_000_000_000_i64,
            "T": 1_700_000_000_001_i64,
            "fs": "UM",
            "a": {
                "m": "ORDER",
                "P": [{"s": "BTCUSDT", "pa": "-2.00000000", "ps": "BOTH"}]
            }
        })
        .to_string()
    }

    fn order_trade_event() -> String {
        json!({
            "e": "ORDER_TRADE_UPDATE",
            "E": 1_700_000_000_003_i64,
            "T": 1_700_000_000_002_i64,
            "fs": "UM",
            "o": {
                "s": "BTCUSDT",
                "c": "client-1",
                "i": 42,
                "S": "BUY",
                "o": "LIMIT",
                "ot": "LIMIT",
                "f": "GTC",
                "q": "0.010",
                "p": "42000.10",
                "ap": "42000.10",
                "R": false,
                "ps": "BOTH",
                "x": "TRADE",
                "X": "PARTIALLY_FILLED",
                "z": "0.001",
                "l": "0.001",
                "L": "42000.10",
                "N": "BNB",
                "n": "-0.00000123",
                "m": false,
                "T": 1_700_000_000_002_i64,
                "t": 7
            }
        })
        .to_string()
    }

    #[rstest]
    fn owner_generations_are_not_reused_after_becoming_inactive() {
        let config = testing::config("http://127.0.0.1:1");
        let session =
            BinancePapiAccountSession::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
        assert_eq!(session.next_owner().unwrap(), 1);
        session.shared.current_owner.store(0, Ordering::Release);
        assert_eq!(session.next_owner().unwrap(), 2);
    }

    #[rstest]
    fn pending_owner_keeps_both_transports_receivable_until_cutover() {
        let config = testing::config("http://127.0.0.1:1");
        let session =
            BinancePapiAccountSession::new(&config, vec![testing::instrument("BTCUSDT")]).unwrap();
        let current = session.next_owner().unwrap();
        let pending = allocate_owner(&session.shared).unwrap();
        session
            .shared
            .pending_owner
            .store(pending, Ordering::Release);

        assert!(session.shared.accepts_owner(current));
        assert!(session.shared.accepts_owner(pending));

        session
            .shared
            .current_owner
            .store(pending, Ordering::Release);
        session.shared.pending_owner.store(0, Ordering::Release);
        assert!(!session.shared.accepts_owner(current));
        assert!(session.shared.accepts_owner(pending));
    }

    #[rstest]
    #[tokio::test]
    async fn session_receives_before_baseline_and_restricts_unknown_events() {
        let (websocket_url, websocket_tx, websocket_task, websocket_ready) =
            websocket_server(partial_account_event()).await;
        let baseline_before_websocket = Arc::new(AtomicBool::new(false));
        let ready = Arc::clone(&websocket_ready);
        let violated = Arc::clone(&baseline_before_websocket);
        let server = MockServer::new(move |request| {
            if request.path != "/papi/v1/listenKey" && !ready.load(Ordering::Acquire) {
                violated.store(true, Ordering::Release);
            }

            if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = SecretString::from(websocket_url);
        config.listen_key_keepalive_interval = Duration::from_secs(10);
        config.transport_rotation_interval = Duration::from_secs(10);
        config.refresh_debounce = Duration::from_millis(10);
        config.account_recovery_timeout = Duration::from_millis(50);
        let callback_count = Arc::new(AtomicUsize::new(0));
        let callback_observed = Arc::clone(&callback_count);
        let delivered_checkpoint = Arc::new(Mutex::new(None));
        let callback_checkpoint = Arc::clone(&delivered_checkpoint);
        let handler: PapiRecoveryHandler = Arc::new(move |bundle| {
            assert!(bundle.initial);
            assert!(!bundle.snapshot.mass_status.reports_complete());
            assert!(!bundle.account_state.total_only_balances.is_empty());
            *callback_checkpoint.lock() = Some(bundle.checkpoint);
            callback_observed.fetch_add(1, Ordering::AcqRel);
            Ok(())
        });
        let mut session = test_session(&config, handler, Arc::new(|_| Ok(())), None);

        session.start().await.unwrap();
        let evidence = session.evidence();
        assert_eq!(evidence.state, BinancePapiSessionState::Synchronized);
        assert!(evidence.transport_connected);
        assert!(evidence.synchronized);
        assert!(!evidence.trading_authorized);
        assert_eq!(evidence.received_fact_version, 2);
        assert_eq!(evidence.delivered_fact_version, 2);
        assert_eq!(evidence.applied_fact_version, 0);
        assert_eq!(evidence.pending_application_fact_version, Some(2));
        assert_eq!(callback_count.load(Ordering::Acquire), 1);
        assert!(!baseline_before_websocket.load(Ordering::Acquire));

        let checkpoint = delivered_checkpoint.lock().unwrap();
        session.acknowledge_application(checkpoint).unwrap();
        assert_eq!(session.evidence().applied_fact_version, 2);
        assert_eq!(session.evidence().pending_application_fact_version, None);
        assert!(session.acknowledge_application(checkpoint).is_err());

        websocket_tx
            .send(json!({"e": "UNKNOWN_CRITICAL", "E": 1_700_000_000_002_i64}).to_string())
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if session.evidence().state == BinancePapiSessionState::Restricted {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!session.evidence().synchronized);
        websocket_tx.send(partial_account_event()).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            session.evidence().state,
            BinancePapiSessionState::Restricted
        );

        let fallback = session.evidence().fallback_recovery;
        assert!(fallback.manual_intervention_required);
        assert!(fallback.next_attempt_ns.is_none());
        assert_eq!(fallback.attempts, 0);

        session.stop().await.unwrap();
        assert_eq!(session.evidence().state, BinancePapiSessionState::Stopped);
        let requests = server.requests();
        assert!(
            requests.iter().any(|request| {
                request.path == "/papi/v1/listenKey" && request.method == "DELETE"
            })
        );
        websocket_task.abort();
    }

    #[tokio::test]
    async fn full_fact_store_rebuilds_in_pages_before_releasing_queued_frames() {
        let (url, frames, socket, _) = websocket_server(partial_account_event()).await;
        let active = Arc::new(AtomicBool::new(false));
        let venue = Arc::clone(&active);
        let now = AtomicTime::default().get_time_ns().as_u64() / 1_000_000;
        let server = MockServer::new(move |request| {
            if venue.load(Ordering::Acquire)
                && request.params.contains_key("symbol")
                && matches!(
                    request.path.as_str(),
                    "/papi/v1/um/openOrders" | "/papi/v1/um/allOrders"
                )
            {
                let rows: Vec<_> = (1..=11)
                    .map(|id| {
                        let mut row = testing::order();
                        row["orderId"] = json!(id);
                        row["clientOrderId"] = json!(format!("external-{id}"));
                        row["time"] = json!(now);
                        row["updateTime"] = json!(now);
                        row
                    })
                    .collect();
                Reply::json(&json!(rows))
            } else if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = url.into();
        config.max_rows = 12;
        config.account_recovery_timeout = Duration::from_secs(1);
        let (baselines, mut snapshots) = tokio::sync::mpsc::unbounded_channel();
        let count = Arc::new(AtomicUsize::new(0));
        let delivered = Arc::clone(&count);
        let mut session = test_session(
            &config,
            Arc::new(move |bundle| {
                baselines
                    .send((
                        bundle.checkpoint,
                        bundle.snapshot.mass_status.order_reports().len(),
                    ))
                    .unwrap();
                Ok(())
            }),
            Arc::new(move |_| {
                delivered.fetch_add(1, Ordering::AcqRel);
                Ok(())
            }),
            None,
        );
        session.start().await.unwrap();
        let (initial, _) = snapshots.recv().await.unwrap();
        session.acknowledge_application(initial).unwrap();
        active.store(true, Ordering::Release);
        let mut event: serde_json::Value = serde_json::from_str(&order_trade_event()).unwrap();
        event["T"] = json!(now);
        event["E"] = json!(now);
        event["o"]["S"] = json!("SELL");
        event["o"]["p"] = json!("28511.00");
        event["o"]["x"] = json!("NEW");
        event["o"]["X"] = json!("NEW");
        for field in ["ap", "z", "l", "L"] {
            event["o"][field] = json!("0");
        }
        event["o"]["t"] = json!(0);

        for id in 1..=11 {
            event["o"]["i"] = json!(id);
            event["o"]["c"] = json!(format!("external-{id}"));
            frames.send(event.to_string()).unwrap();
        }
        let (checkpoint, orders) = tokio::time::timeout(Duration::from_secs(30), snapshots.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(orders, 11);
        assert_eq!(session.evidence().retained_facts, 11);
        assert!(session.evidence().fallback_recovery.attempts >= 2);
        frames.send(event.to_string()).unwrap();
        session.acknowledge_application(checkpoint).unwrap();
        let (replay, _) = tokio::time::timeout(Duration::from_secs(30), snapshots.recv())
            .await
            .unwrap()
            .unwrap();
        session.acknowledge_application(replay).unwrap();
        assert_eq!(count.load(Ordering::Acquire), 11);
        assert_eq!(session.evidence().retained_facts, 1);
        assert!(replay.fact_version > checkpoint.fact_version);
        session.stop().await.unwrap();
        socket.abort();
    }

    #[rstest]
    #[tokio::test]
    async fn order_delta_delivers_once_without_full_rest_recovery_and_requires_acknowledgement() {
        let (websocket_url, websocket_tx, websocket_task, _) =
            websocket_server(partial_account_event()).await;
        let server = MockServer::new(|request| {
            if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = SecretString::from(websocket_url);
        config.listen_key_keepalive_interval = Duration::from_secs(60);
        config.transport_rotation_interval = Duration::from_secs(60);
        config.refresh_debounce = Duration::from_millis(10);
        let deliveries = Arc::new(Mutex::new(Vec::new()));
        let observed_deliveries = Arc::clone(&deliveries);
        let handler: PapiRecoveryHandler = Arc::new(|_| Ok(()));
        let incremental_handler: PapiIncrementalHandler = Arc::new(move |bundle| {
            observed_deliveries.lock().push(bundle);
            Ok(())
        });
        let mut session = test_session(
            &config,
            handler,
            incremental_handler,
            Some(Arc::new(|_| Ok(()))),
        );

        session.start().await.unwrap();
        let baseline_requests = server.requests().len();
        let event = order_trade_event();
        websocket_tx.send(event.clone()).unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if deliveries.lock().len() == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let checkpoint = {
            let deliveries = deliveries.lock();
            let bundle = &deliveries[0];
            assert_eq!(bundle.order.client_order_id.unwrap().as_str(), "client-1");
            assert_eq!(bundle.fills.len(), 1);
            assert_eq!(bundle.fills[0].commission.as_decimal(), dec!(-0.00000123));
            bundle.checkpoint
        };
        let evidence = session.evidence();
        assert_eq!(evidence.received_fact_version, 3);
        assert_eq!(evidence.delivered_fact_version, 3);
        assert_eq!(evidence.applied_fact_version, 0);
        assert_eq!(evidence.pending_application_fact_version, Some(3));
        assert_eq!(server.requests().len(), baseline_requests);

        session.acknowledge_application(checkpoint).unwrap();
        assert_eq!(session.evidence().applied_fact_version, 3);
        websocket_tx.send(event).unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(deliveries.lock().len(), 1);
        assert_eq!(session.evidence().received_fact_version, 3);
        assert_eq!(server.requests().len(), baseline_requests);

        session.stop().await.unwrap();
        websocket_task.abort();
    }

    #[rstest]
    #[tokio::test]
    async fn account_update_notifies_risk_refresh_without_delaying_order_delta_or_using_rest() {
        let (websocket_url, websocket_tx, websocket_task, _) =
            websocket_server(partial_account_event()).await;
        let server = MockServer::new(|request| {
            if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = SecretString::from(websocket_url);
        config.listen_key_keepalive_interval = Duration::from_secs(60);
        config.transport_rotation_interval = Duration::from_secs(60);
        config.refresh_debounce = Duration::from_secs(2);
        let deliveries = Arc::new(Mutex::new(Vec::new()));
        let observed_deliveries = Arc::clone(&deliveries);
        let handler: PapiRecoveryHandler = Arc::new(|_| Ok(()));
        let incremental_handler: PapiIncrementalHandler = Arc::new(move |bundle| {
            observed_deliveries.lock().push(bundle);
            Ok(())
        });
        let refreshes = Arc::new(AtomicUsize::new(0));
        let observed_refreshes = Arc::clone(&refreshes);
        let mut session = test_session(
            &config,
            handler,
            incremental_handler,
            Some(Arc::new(move |_| {
                observed_refreshes.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })),
        );

        session.start().await.unwrap();
        let baseline_requests = server.requests().len();
        let refresh_acknowledger = session.application_acknowledger();
        let refresh_checkpoint = refresh_acknowledger.refresh_checkpoint().unwrap();
        websocket_tx.send(partial_account_event()).unwrap();
        websocket_tx.send(order_trade_event()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if deliveries.lock().len() == 1 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        assert_eq!(server.requests().len(), baseline_requests);
        assert_eq!(refreshes.load(Ordering::Acquire), 1);
        assert_eq!(
            refresh_acknowledger
                .acknowledge_refresh(refresh_checkpoint)
                .unwrap(),
            PapiRefreshAcknowledgement::Superseded { fact_version: 4 }
        );
        let checkpoint = deliveries.lock()[0].checkpoint;
        session.acknowledge_application(checkpoint).unwrap();
        session.stop().await.unwrap();
        websocket_task.abort();
    }

    #[rstest]
    #[tokio::test]
    async fn listen_key_expiry_during_recovery_replaces_owner_without_early_delete() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let websocket_task = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            let mut first = accept_async(first).await.unwrap();
            first
                .send(WsMessage::Text(
                    json!({"e": "listenKeyExpired", "E": 1_700_000_000_000_i64})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            let (second, _) = listener.accept().await.unwrap();
            let second = accept_async(second).await.unwrap();
            std::future::pending::<()>().await;
            drop((first, second));
        });
        let server = MockServer::new(|request| {
            if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = SecretString::from(websocket_url);
        let mut session = test_session(&config, Arc::new(|_| Ok(())), Arc::new(|_| Ok(())), None);

        session.start().await.unwrap();
        let evidence = session.evidence();
        assert_eq!(evidence.state, BinancePapiSessionState::Synchronized);
        assert_eq!(evidence.listen_key_generation, 2);
        let requests = server.requests();
        assert_eq!(
            requests
                .iter()
                .filter(|request| {
                    request.path == "/papi/v1/listenKey" && request.method == "POST"
                })
                .count(),
            2
        );
        assert!(!requests.iter().any(|request| request.method == "DELETE"));

        session.stop().await.unwrap();
        assert_eq!(
            server
                .requests()
                .iter()
                .filter(|request| request.method == "DELETE")
                .count(),
            1
        );
        websocket_task.abort();
    }

    #[rstest]
    #[case::expired_key(false)]
    #[case::buffer_overflow(true)]
    #[tokio::test]
    async fn failed_listen_key_replacement_recovers_on_a_quiet_stream(#[case] overflow: bool) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let (expire_tx, expire_rx) = tokio::sync::oneshot::channel();

        let websocket = tokio::spawn(async move {
            let (first, _) = listener.accept().await.unwrap();
            let mut first = accept_async(first).await.unwrap();
            expire_rx.await.unwrap();
            let message = if overflow {
                "x".repeat(2048)
            } else {
                json!({"e":"listenKeyExpired", "E":1_700_000_000_000_i64}).to_string()
            };
            first.send(WsMessage::Text(message.into())).await.unwrap();
            let (second, _) = listener.accept().await.unwrap();
            let mut second = accept_async(second).await.unwrap();
            while second.next().await.is_some_and(|event| event.is_ok()) {}
        });
        let creates = Arc::new(AtomicUsize::new(0));
        let requests = Arc::clone(&creates);
        let server = MockServer::new(move |request| {
            if request.path == "/papi/v1/listenKey"
                && request.method == "POST"
                && requests.fetch_add(1, Ordering::AcqRel) == 1
                && !overflow
            {
                Reply::raw(400, r#"{"code":-2013}"#)
            } else if request.path == "/papi/v1/balance" {
                Reply::json(&testing::supported_balances())
            } else {
                testing::quiet(request)
            }
        })
        .await;
        let mut config = testing::config(&server.url);
        config.websocket_url = url.into();
        config.max_websocket_message_bytes = 1024;
        config.account_recovery_timeout = Duration::from_millis(200);
        let checkpoint = Arc::new(Mutex::new(None));
        let delivered = Arc::clone(&checkpoint);
        let mut session = test_session(
            &config,
            Arc::new(move |bundle| {
                *delivered.lock() = Some(bundle.checkpoint);
                Ok(())
            }),
            Arc::new(|_| Ok(())),
            None,
        );
        session.start().await.unwrap();
        session
            .acknowledge_application(checkpoint.lock().unwrap())
            .unwrap();
        expire_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let evidence = session.evidence();
                if evidence.fallback_recovery.attempts == 1 && evidence.synchronized {
                    assert!(evidence.pending_application_fact_version.is_some());
                    assert_eq!(evidence.session_generation, 1);
                    assert!(evidence.listen_key_generation > 1);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        session
            .acknowledge_application(checkpoint.lock().unwrap())
            .unwrap();
        assert_eq!(
            creates.load(Ordering::Acquire),
            if overflow { 2 } else { 3 }
        );
        session.stop().await.unwrap();
        websocket.abort();
    }

    #[rstest]
    #[tokio::test]
    async fn handshake_failure_closes_the_created_listen_key() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let websocket_url = format!("ws://{}/ws", listener.local_addr().unwrap());
        let websocket_task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });
        let server = MockServer::new(testing::quiet).await;
        let mut config = testing::config(&server.url);
        config.websocket_url = SecretString::from(websocket_url);
        let mut session = test_session(&config, Arc::new(|_| Ok(())), Arc::new(|_| Ok(())), None);

        assert!(session.start().await.is_err());
        assert_eq!(
            session.evidence().state,
            BinancePapiSessionState::Restricted
        );
        let requests = server.requests();
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "POST")
                .count(),
            1
        );
        assert_eq!(
            requests
                .iter()
                .filter(|request| request.method == "DELETE")
                .count(),
            1
        );
        websocket_task.abort();
    }
}
