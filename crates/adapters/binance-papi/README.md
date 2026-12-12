# nautilus-binance-papi

Binance Portfolio Margin (PAPI) adapter for NautilusTrader, with Rust and Python private account
observation, read-only queries, and an explicit ordinary UM command lifecycle.
The client collects exact account observations and
ordinary/algo order, fill, and one-way UM position reports through signed GET requests.
The read-only account projection is implemented and has authenticated supported-account acceptance.
The documented scope limits and trading gate remain in place.

The execution factory supports configuration, factory extraction and `LiveNode` construction.
Factory-created Rust clients can generate scoped reports after `start()` when configured with
`read_only` and explicit, preloaded instrument IDs. A fill query requires an instrument and
an inclusive start time. It returns observed trades with their original order identities and
commissions. Failed historical legs and unverified absence return an error. Standalone historical
order vectors remain unavailable. The factory's
mass status defaults to a sixty-minute lookback and preserves the configured client identity.
Position reports support current observations only; historical position filters fail explicitly.
`QueryOrder` runs as a managed GET-only task and emits one authoritative `OrderStatusReport` when
the venue response can be verified; failures and not-found responses never become absence evidence.

With explicit credentials and preloaded instrument scope, the execution client starts a private
account stream before collecting its REST baseline. It publishes the reported totals-only account
state, delivers deduplicated ordinary order/fill updates as typed execution reports, and uses
coalesced current-state risk refreshes for account changes. Historical mass status recovery is
used at startup, after transport gaps, and to recover stalled account delivery. Connection, synchronization, delivery, application, and
trading authorization remain separate. Trading is default-off. With explicit trading
configuration, supported commands use durable admission and single-dispatch transport, but
increase-risk submission remains fail-closed until authenticated PM risk evidence is installed.
Construction performs no network requests. Cleanup is idempotent, bounded, and a later start uses
a new cancellation domain.

Quiet accounts also renew current-state risk evidence: the refresh worker wakes after one third
of `max_risk_age_ms` (at least one second) and uses the same bounded 3-5 second coalescing window,
REST collection, and engine application acknowledgement as event-triggered refreshes. Collection
failures retry without extending the installed evidence's age. Expired evidence continues to block
commands until a fresh, complete collection is applied; no private stream event or reconnect is
required for renewal. Periodic refreshes do not scan history or reset command reservations.

Account events can advance the received fact version before a new risk snapshot is collected.
Collection waits for previously delivered execution reports to be applied, not for those new
account facts to be applied in advance. The matching risk report must still be applied by the
engine before its risk generation is installed, and a newer fact invalidates an older collection.
The recovery view reports the latest received fact version and includes session `issues`.
Waiting for a prior application checkpoint is bounded by `max_risk_age_ms`, checked on each retry;
waiting for a delivered risk report acknowledgement uses the same timeout. Either timeout blocks
new risk for the lifetime of the connection and requests a fresh REST baseline. Order and fill
delivery continues after account recovery. Recreate the execution client to restore trading.

`recovery_state_json(client_id)` exposes `risk_application_failure` for these timeouts and
`restriction_cause` for the first error that stopped account delivery. Hosts should suspend
position-dependent decisions, including dry-run previews, when `account_state_current` is false.
This field compares locally observed and applied versions. Configure the LiveNode execution
engine's `position_check_interval_secs` for independent checks against venue positions when a
stream message is missed.

After startup, continuous account unavailability triggers fallback reconciliation on the same
worker. Set `BinancePapiReadOnlyConfig.account_recovery_timeout` in Rust or pass
`account_recovery_timeout_ms=180_000` in the Python constructor to adjust the three-minute
default. Receiving private events during the gap does not reset the deadline. A connected stream
can recover through REST alone. A disconnected stream or failed listen-key renewal triggers
transport replacement. Each failed fallback retries after 1, 2, 4 and then progressively longer
delays up to 60 seconds. The serial session driver owns all reconciliation attempts.

Position backfills use the source order and individual trades from the same REST collection.
A fallback can repair an external order previously sized from its first trade when the venue
bundle confirms the retained execution and accounts for the cumulative filled quantity.
The engine preserves the original trade and its fees. Account queries resume after application
is confirmed. During fallback, the worker fixes a history cutoff and joins a bounded batch of
private order and account updates to that collection. A later trade must explain the change
in cumulative executed quantity. Each trade advances the position once, and reported account
position changes must agree. The worker reads wallet and margin risk after the captured batch.
Subsequent updates stay queued until the engine acknowledges the checkpoint. Continuous
ordinary fills can therefore be applied without waiting for a quiet history scan. A temporary
stream queue overflow triggers transport replacement and a new REST baseline. An exhausted
mass-status budget switches the next fallback to individually budgeted REST pages over the
same history interval. Historical page sizes respect the configured row limit. The combined
rebuild has ceilings of 10 minutes, 10,000 page reads and 1,000,000 decoded rows. Each attempt
delivers one reconciled checkpoint. A failed page invalidates the attempt.

Near the stream identity retention limit, the worker queues new frames and takes a REST
baseline. Engine acknowledgement releases the previous identities. A late execution from the
retired interval triggers reconciliation. Conflicting REST and stream fills retain their
unapplied evidence across retries, including the trade time when it precedes the usual lookback.

Reconciliation checks the ordinary order by symbol and order ID when a fill falls outside its
execution interval or the observed trades exceed its executed quantity. The latter check also
covers multiple trades in one venue millisecond. If the timestamps still disagree, the account stays restricted and the
worker retries on the fallback schedule. The failure identifies the order, trade, three venue
timestamps in milliseconds, and how far the fill fell before creation or after the last update.

A stale, missing, refreshing or inconsistently timed wallet or risk observation triggers a fresh
collection on the fallback schedule. Identical orders, trades and scoped position rows count
once. Conflicting positions, ambiguous history coverage, invalid commission data, inconsistent
order and trade evidence, and undecodable REST responses invalidate the collection. The worker
retries full reconciliation with backoff. Conflicting identities include a source and fingerprint.
While different orders share a client order ID in the recovery window, the worker keeps
the account restricted. Never reuse a client order ID across orders.

During an outage, `fallback_recovery.unavailable_elapsed_ms` measures how long the account has
been unavailable. The first, latest and scheduled fallback attempts appear in `first_attempt_ns`,
`last_attempt_ns` and `next_attempt_ns`. After application, `last_recovered_outage_ms` records
the total duration of the recovered outage. The object also includes the last failure and whether
manual intervention is required. Authentication failures, closed rate-limit gates and conflicting
private-stream facts require intervention. Strategies can resume position-dependent work once
`account_state_current` is true. Trading admission continues to use the configured permissions.

The independent factory name and default client ID are `BINANCE_PAPI`. Instrument venue
remains `BINANCE`. The default account ID is `BINANCE-PAPI-001`, keeping its issuer
aligned with the venue used by the core account cache. Use `BinanceDataClientFactory`, `BinanceDataClientConfig` and
`load_binance_instruments` from `nautilus_trader.adapters.binance` for existing public
market data and instrument loading. No Binance code is copied or reconfigured by this adapter.

## Trading command contract

The durable operation ledger, account-level admission coordinator, quota-to-dispatch durability
barrier, typed ordinary UM write transport, and execution-engine application acknowledgment are
connected. Constructing a `BinancePapiTradingConfig` enables only this command machinery; it does
not make the client trading-ready or synthesize admission evidence. Production increase-risk
submission remains fail-closed until authenticated PM semantics produce a current
`PapiVerifiedRiskSnapshot`. Offline tests use provenance-tagged synthetic evidence.

The first command scope is fixed as follows. `QueryOrder` is connected through the read-only report
path. State-changing commands use the same coordinator for RiskEngine admission and the final
adapter check, then emit native lifecycle events from confirmed outcomes.

| Nautilus command    | PAPI operation                         | Required wire identity and parameters                                                                                                                                                                      | Required native result                                                                                                                                  |
| ------------------- | -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `SubmitOrder`       | `POST /papi/v1/um/order`               | Explicit allowlisted symbol, side, `MARKET` or `LIMIT`, exact base quantity, client order ID, and `reduceOnly`; LIMIT additionally requires exact price and GTC/IOC/FOK, with post-only mapped only to GTX | Local denial before dispatch, or native submitted/accepted/rejected/order facts according to confirmed evidence; an ambiguous result remains unresolved |
| `QueryOrder`        | `GET /papi/v1/um/order`                | Exactly one scoped symbol plus venue order ID or original client order ID                                                                                                                                  | One `OrderStatusReport`, or a distinct query failure/not-found result                                                                                   |
| `CancelOrder`       | `DELETE /papi/v1/um/order`             | Scoped symbol plus venue order ID or original client order ID                                                                                                                                              | Native cancel/final-order fact only when confirmed; an ambiguous result remains unresolved                                                              |
| `BatchCancelOrders` | Bounded per-order DELETE orchestration | A fixed, validated set of owned ordinary UM orders                                                                                                                                                         | One result per target; no atomic-success claim                                                                                                          |
| `CancelAllOrders`   | Bounded per-order DELETE orchestration | A fixed snapshot honoring the command's account, instrument, and side filters                                                                                                                              | One result per target; no wider venue cancel-all request                                                                                                |

`SubmitOrderList`, modify and cancel-replace commands, conditional/algo creation, OCO/OTO,
trailing, GTD, `closePosition`, quote-quantity, hedge-mode, CM/margin trading, transfers, borrowing,
leverage changes, and account-mode changes are outside this scope. Unsupported commands or field
combinations must fail before a trading HTTP request is made; fields must never be ignored or
silently downgraded. Observed algo orders remain part of reconciliation but are not tradable.

### Trading configuration boundary

`BinancePapiExecutionClientConfig.trading` defaults to `None`. An explicit trading configuration is
accepted only when all of these static conditions hold:

- Every trading instrument has unique positive Decimal limits for one order, absolute position,
  order notional, and total instrument exposure. The trading allowlist must be a subset of the
  complete report scope.
- All configured notionals share one explicit `risk_currency`. An instrument's actual settlement
  asset and every conversion input must later be verified against this unit. Instruments settled in
  another asset cannot inherit this authorization.
- Account exposure, in-flight operations, risk age and collection span, recovery requests and
  rounds, recheck interval, adverse market-price buffer, and fee buffer are finite and positive.
- The command journal uses an explicit absolute file path with an existing parent directory. Client
  startup opens an account-bound, checksummed append-only journal under an exclusive process lock;
  corrupt state, an account mismatch, or an uncertain durability result fails closed. The
  coordinator reconstructs exact quantity, notional, exposure, and initial-margin reservations;
  unresolved restart state blocks new increase-risk admission.
- Read-only credentials and the shared request budget are present. Recovery cannot configure more
  requests than that shared budget permits.

Decimal limits serialize as strings and Python accepts `decimal.Decimal`; no amount passes through
`f64`. These are independent hard ceilings. Reconciliation or installation of a new risk baseline
must not reset position, exposure, or in-flight limits.

### PM risk semantics required before admission

The existing PM risk observation being `available` means only that its source was readable. It does
not establish a trading unit, incremental-margin formula, or buying power. Admission remains closed
until authenticated evidence verifies the account status and one-way mode, the selected risk
currency, each required source field and unit, bracket/rule inputs, market-price source, source
generation, receipt age, and collection span.

The admission coordinator calculates its conservative order estimate from exact base quantity and
a fresh adverse buffered reference price, then adds the configured fee reserve. It accounts for
current position, same-direction open and unresolved operations, and a provenance-tagged PM
incremental-margin rule. Opposite open orders do not offset this exposure. Missing or stale prices,
rules, conversions, units, source fields, or unsupported nonzero product exposure close
increase-risk admission. A market estimate is a risk bound, not an execution-price guarantee.

The meaning and units of `accountInitialMargin`, `totalAvailableBalance`, and related PM fields have
not yet been accepted as sufficient admission evidence. No fallback uses withdrawal capacity,
totals-only wallet `free`, `accountEquity - accountMaintMargin`, or an arbitrary leverage divisor.
Until the required semantics are verified and mapped into the coordinator, configured trading
permission, current increase-risk permission, targeted cancellation permission, and safe
reduce-only permission all remain separate states; none can be inferred from `is_connected` or
`is_synchronized`.

The core risk engine has a generic totals-only native-capital delegation point bound to the exact
account and cached execution-client route. It does not bypass instrument, price, quantity,
notional, trading-state, or rate checks, and an absent or mismatched provider still fails closed.
PAPI deliberately does not register a provider until the authenticated PM units and formulas above
can populate the verified risk snapshot; configuration alone cannot activate the delegation.

On restart, a trading-configured client holds the journal lock before becoming started. Its
coordinator keeps every unresolved reservation and runs only bounded targeted GET recovery during
connection. A matching authoritative report can advance an operation to observed or terminal.
Repeated `-2011`/`-2013`, query failures, or an exhausted recovery budget remain ambiguous, retain
the reservation, and keep increase-risk admission restricted. Recovery never replays an unknown
POST. When a venue report matches a durable submitted order's account, instrument, client order ID,
terms, and any retained venue order ID, reconciliation restores its original `StrategyId` even
with an empty cache. This exact ownership takes precedence over instrument-wide external claims;
orders absent from the journal keep the normal external-order policy. Conflicting reports do not
materialize an order. This restores order attribution, not arbitrary strategy state.

Offline command verification enforces the authenticated instrument trading state, settlement
currency, tick/step alignment, quantity, price and notional bounds before durable preparation.
Targeted cancellation and cancel-all planning accept only ordinary UM orders whose ownership is
established by the journal; a verified open-order row cannot adopt an external order. Cancel-all
freezes a sorted account/strategy/instrument/side target set, and batch cancellation dispatches the
prepared set one request at a time with an independent result per target. An empty target set is an
error and no venue-wide cancel-all endpoint is used.

Risk rebaseline is a generation-bound durable transition. It requires an explicitly applied fact
checkpoint, a newer complete risk snapshot, no possibly dispatched or pending cancel operation,
and exact open-order coverage for every observed submit before ending its reservations. Repeated
rebaseline cannot reset position, open-order, instrument-exposure, or account-exposure limits.
Every replacement risk snapshot, including rebaseline, must advance the complete evidence
generation; per-instrument price and rule source generations may remain unchanged but cannot move
backward. Rejected replacements leave the last valid evidence installed.

An `ACCOUNT_UPDATE` attributable to a journal-owned order starts a soft refresh window while the
previous reservation remains charged, so another order can proceed immediately when the retained
risk and the new reservation remain within every limit. Updates are coalesced after three quiet
seconds and continuous updates force a refresh within five seconds. Unowned orders, non-order
account changes, transport uncertainty, conflicts, and failed refresh application immediately
freeze increase-risk admission. Transport changes revoke session authority synchronously, and both
admission and the final HTTP dispatch barrier check that authority. Queued increase-risk commands
cannot use a previous connection's authorization. A complete baseline, engine application, and a
fresh applied risk generation are required before authorization resumes. Reduce-only and targeted
cancellation retain their separate evidence and ownership checks. The configured risk evidence age must be at least ten seconds so
the refresh window cannot expire otherwise valid evidence. The worker reuses the risk collection's
account, scoped position, and open-order responses to publish current state, so it performs no
historical order or fill scan and does not duplicate current position/order reads. WebSocket order
and fill delivery continues while the worker is awaiting REST. A newer risk generation is installed
only after the execution engine applies the matching current-state report; failure leaves
increase-risk admission closed.

## Private-stream capability matrix

| Source or event                                                        | Observation behavior                                                                                                                                                |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| listen key POST/PUT/DELETE                                             | API-key authenticated lifecycle with empty-response support; no signed query or arbitrary write surface.                                                            |
| `ORDER_TRADE_UPDATE`                                                   | Validates ordinary type, side, TIF, quantity, price, reduce-only and one-way terms; emits one deduplicated typed order/fill delivery with signed native commission. |
| `ALGO_UPDATE`                                                          | Accepts the current `ao` UM one-way schema and retains parent/child identity; legacy conditional events are restricted.                                             |
| `ACCOUNT_UPDATE`                                                       | Treats positions as partial rows, never clears an omitted position, and schedules one 3-5 second current-state risk refresh without historical scans.               |
| Balance, liability, risk, and config notices                           | Invalidates the affected source and coalesces a bounded REST refresh; it does not synthesize PM wallet totals from UM deltas.                                       |
| Unknown critical event, unsupported product/mode, or conflicting facts | Revokes synchronization and latches the session in `restricted` until an explicit new session generation.                                                           |

The first supported private scope is declared linear UM instruments in one-way mode. WebSocket
facts and REST history share bounded identity retention. REST remains authoritative for the PM
wallet baseline and independent risk evidence. A fixed overlap window recovers activity that
opened and closed during a gap; missing or contradictory coverage fails synchronization rather
than being inferred from empty current-order results.

Session evidence records separate `received_fact_version`, `delivered_fact_version`, and
`applied_fact_version` checkpoints. Queueing a recovery or incremental execution report advances
only delivery and leaves a generation-bound application checkpoint pending. Only an explicit
application acknowledgement can advance `applied`; stale, skipped, or repeated acknowledgements
fail. The execution client receives an engine callback after reconciliation, verifies the expected
account, order, fill, and position effects in the shared cache, and only then acknowledges the
pending session checkpoint. Queueing alone never advances `applied`.

## Feature flags

- `extension-module`: Builds Python bindings into an extension module.
- `high-precision` (default): Uses 128-bit fixed-point domain values.
- `python`: Enables Python query, observation-session, configuration, and factory bindings.

The encompassing `nautilus-pyo3` crate enables `papi` by default, so regular Cargo builds,
maturin wheel builds and development installs include PAPI bindings. Pass
`--no-default-features` to Cargo or maturin to disable PAPI. Both adapters use the same
`_libnautilus` extension and factory registry. REST reads pin `binance-sdk =69.2.1`, enabling
only its Portfolio Margin product feature and Rustls. HTTP explicitly selects Rustls, but the
stock SDK still brings native-TLS/OpenSSL dependencies through its transport dependency graph.

## Python installation verification

The first verification target is CPython 3.14 on Linux x86_64. This is not a promise of
support for other platforms. The provisional distribution name is `nautilus-trader-papi`;
the import name remains `nautilus_trader`. Install this full wheel in its own environment,
without the upstream `nautilus-trader` distribution, which owns the same import files.

From a development environment prepared according to `CONTRIBUTING.md`, install the Linux
`patchelf` build requirement declared in `python/pyproject.toml` before invoking maturin
directly. It bundles the native libraries required by the SDK transport:

```bash
make sync UV_SYNC_FLAGS="--python 3.14"
uv pip install --python python/.venv/bin/python --only-binary :all: patchelf
make py-stubs
cd python
uv run --no-sync maturin build --locked --profile ci-pr-wheel \
  --config profile.ci-pr-wheel.package.nautilus-model.codegen-units=16 \
  --interpreter .venv/bin/python --out ../dist/papi-py314 --strip -j 1
```

The command uses maturin's configured feature list and the default `papi` feature.
`ci-pr-wheel` reduces local compilation cost, and the model code-generation setting and single
build job reduce peak memory use. This is an installation smoke test, not a release build or
publication. `make py-stubs` generates PAPI stubs even when the runtime feature is disabled,
just as the package retains the optional facade.

Install and test from a neutral directory, without a source installation or adapter variables:

```bash
repo="$PWD/.."  # Run from python/ after building
wheel="$(realpath ../dist/papi-py314/*-cp314-cp314-*.whl)"
check_dir="$(mktemp -d)"
uv venv --python 3.14 "$check_dir/python/.venv"
uv pip install --python "$check_dir/python/.venv/bin/python" "$wheel"
cp "$repo/python/tests/integration/binance_papi_wheel_smoke.py" "$check_dir/wheel_smoke.py"
cd "$check_dir"
bash "$repo/scripts/strip-adapter-env.bash" \
  "$check_dir/python/.venv/bin/python" -I wheel_smoke.py enabled
```

The smoke test checks the installed package location, distribution metadata, shared core
types, the existing Binance factory, combined Binance data/PAPI node construction and
offline startup failure without credential leakage. It does not connect to Binance. See
`examples/live/binance_papi/build_node.py` for the minimal construction example.

Repeat the build with `--no-default-features`, using a separate output and clean environment,
and run the smoke test with `disabled` to verify the original Binance path and absence of
PAPI bindings. Inspect `cargo tree -p nautilus-pyo3 --no-default-features` for dependency
isolation; it must contain neither `nautilus-binance-papi` nor `binance-sdk`.

## Read-only queries

Use `read_only::BinancePapiReadOnlyConfig` with an explicit account ID, HMAC key and secret,
then construct `BinancePapiReadOnlyClient`. Preloaded Binance linear UM instruments are optional
for current reports. Missing metadata is loaded from public USD-M exchange information and cached
across calls and client clones. A newly observed symbol triggers another metadata lookup within
the operation budget. Historical reports and private-session recovery still require 1 to 256
explicitly scoped instruments.
No adapter environment variables are read. HTTPS origins and local HTTP loopback origins are
supported; redirects and implicit environment proxy configuration are disabled. An explicit
HTTP or HTTPS `proxy_url` applies to both REST and WebSocket transports.

Python exposes `BinancePapiReadOnlyConfig`, `BinancePapiReadOnlyClient`,
`BinancePapiReadOnlySnapshot`, and `BinancePapiAccountSession` through
`nautilus_trader.adapters.binance_papi`. Query and session lifecycle methods are awaitable.
Python timestamps and receipt-age bounds use integer nanoseconds and milliseconds, respectively.
Configuration representations redact credentials and URLs, and no plaintext credential getters
are exposed.

The standalone no-trading observation session uses the same native state machine as the execution
client:

```python
session = BinancePapiAccountSession(config, instruments)
await session.start()
evidence = json.loads(session.evidence_json())
assert evidence["trading_authorized"] is False
await session.stop()
```

The session owns one listen key and WebSocket URL at a time. It renews the key separately from
WebSocket Ping/Pong, rotates the transport before 24 hours, and replaces an expired key without an
old owner deleting the replacement. Unknown critical events, scope violations, conflicts,
overflow, and bounded recovery failure move the session to `restricted`.

The client exposes:

- `refresh_account_observations` and `account_observations_json` for retained exact account evidence.
- `account_snapshot_json(max_receipt_age, max_collection_span)` for an independent native wallet
  projection and PM risk view with explicit validity and source metadata.
- `query_order_rate_limit` for unprojected quota JSON.
- `generate_order_status_reports(instrument_id=None, open_only=True)` for account-wide current
  ordinary and algo orders, or one instrument when supplied. `open_only=False` is unsupported;
  `generate_open_order_status_reports` remains an alias for current orders.
- `generate_position_status_reports(instrument_id=None)` for account-wide nonzero one-way positions,
  or an explicit position/flat report for one supplied instrument.
- `generate_order_status_report` for an exact venue identity or ordinary client order ID.
- `generate_mass_status(start, end)` for a fixed inclusive history window, current orders,
  positions, response metadata, and coverage issues.

Current queries omit `symbol` to discover the entire UM account, including external positions and
orders outside the preloaded metadata. They return native `PositionStatusReport` and
`OrderStatusReport` lists, following the Binance Futures report interface. A failed source,
unresolved active instrument, unsupported mode, or failed conversion raises an error; no partial
list or raw-record envelope is returned. A successful empty list means the current account query
found no positions or open orders. Each endpoint is observed separately, not as an atomic snapshot.

```python
client = BinancePapiReadOnlyClient(config)
positions = await client.generate_position_status_reports()
orders = await client.generate_order_status_reports(open_only=True)
```

Historical collection scans all explicitly scoped symbols, including those with no current exposure.
Automatically discovered metadata never extends the historical/recovery scope or trading allowlist.
Ordinary venue IDs
use `PAPI:O:SYMBOL:ID`; algo IDs use `PAPI:A:SYMBOL:ID`. Known child orders and fills retain the algo
parent's lifecycle. Contradictory identities, duplicate client IDs, missing child evidence,
unsupported states, and inexact domain conversions fail the read. Fees preserve their sign and
native currency; missing commission never falls back to a fee estimate. Hedge mode,
`closePosition` algos, and trailing algos are unsupported.

Historical pages use subwindows shorter than seven days and bisect saturated intervals without
skipping a shared timestamp. Attempts, rows, and elapsed time have fixed operation budgets.
An exhausted budget fails the operation. Saturated single milliseconds, nonprogressing pages,
and failed optional history sources appear as explicit coverage issues. Required current reads,
identity/schema failures, and commission failures return errors. Standalone report vectors
never return a partial success, and a single-order not-found result remains an error.

Every mass status has `reports_complete=false`. Exhausting pages does not prove the venue's
retention, selection timestamps or algo discovery contract. The real execution-engine tests
verify that these incomplete snapshots preserve explicit fees while suppressing historical
position/portfolio effects. Separate local REST/WebSocket tests verify that a typed order/fill
delta is applied once through the real execution engine and portfolio without forcing a full REST
recovery, while a duplicate delta has no second effect. Risk-refresh tests verify burst coalescing,
current-state report construction from the risk reads, and the absence of historical endpoints.
These tests do not establish readiness for live reconciliation.

Snapshot `to_json()` preserves the fixed window, instrument scope, reports, response metadata,
and coverage issues. `cancel()` stops outstanding and future calls on that read-only client.
Account observations distinguish `missing`, `refreshing`, `recent`, `failed`, `canceled`, and
`stale` receipt states. A completed partial refresh retains each failed source's prior response
and redacted failure reason independently of successful sources. Dropping a refresh future or
calling `cancel()` invalidates the current refresh while retaining diagnostic values; it cannot
restore the receipt validity of a prior response.

`account_observations_json(max_receipt_age)` requires a positive receipt-age bound and computes
age at each read using a monotonic clock. Each source includes `timing.receipt_age_ns` and
`timing.collection_span_ns`. Collection spans include quota waits and retries from the logical
GET start to the SDK's body receipt. Wall-clock request metadata describes the successful signed
attempt, not the logical start. Monotonic instants are not persisted or restored through replay.
These timings do not verify economic freshness or cross-endpoint atomicity. The account snapshot
requires one generation and a bounded combined span for each view. Its wallet uses
`totalWalletBalance` as native-currency totals after validating required wallet fields,
exact `Money` conversion, UM instrument scope, and the absence of unsupported positions
or orders. Missing, failed, canceled, stale, inconsistent, and semantically
unsupported results remain distinct and never return a partial `AccountState`.

Queries and recovery expose the venue's decimal strings and two exact, signed differences
under `AccountState.info["papi_wallet"]["assets"]`, in the row's native currency:

```text
cross_margin_asset_delta = crossMarginAsset - (crossMarginFree + crossMarginLocked - crossMarginBorrowed - crossMarginInterest)
total_wallet_balance_delta = totalWalletBalance - (crossMarginAsset + umWalletBalance + cmWalletBalance)
```

Each difference is a decimal string. On debt-free rows a difference is null when an optional
operand is unavailable. Rows with debt require all operands. The adapter publishes the
reported total once and leaves discrepancy handling to the consumer. The PM endpoint
supplies account-wide equity, margin and capacity separately.
Private balance and liability notifications trigger a fresh baseline.

The authenticated balance row identifies wallet assets independently of instrument listings.
Existing currency definitions retain their precision. New assets use the model's fixed-point
precision (16 decimals in the release wheel) as a storage precision. Each total must convert
exactly. Missing required components or an inexact total identify the source and
asset in the error. Dynamic totals persist their currency definition and signed minor units.
PostgreSQL users must apply the updated account-event table schema before using this version.

The PM account summary is a separate view. It preserves exact decimal strings, field availability,
known/unknown status, verified USD or ratio units, and explicitly unverified units. Wallet and PM
risk failures do not invalidate each other. Neither view grants trading authority.

## Acceptance collection

The third stage has a local collection entry point. A bounded authenticated GET collection on
2026-09-13 succeeded for the account sources, order quota, and mass status of an active one-way
position. Its one-hour history window returned no orders or fills, so that capture did not add
order/fill linkage or commission evidence and did not test retention. A separate collection scoped
to flat instruments failed the explicit `positionRisk` coverage requirement: UM account V1
supplied explicit zero rows while V2 omitted them. Those captures predate the totals-only projection
and do not constitute command acceptance. Raw captures and credentials stay outside the repository.

On 2026-09-15, the current projection and collection script completed against an active GWEI UM
position. All nine account observation sources, the order-rate-limit query, and the bounded mass
status succeeded. The wallet and PM risk views were available; the wallet contained four exact
native totals-only currencies and no synthesized free/locked values. Binance returned the newly
listed `U` asset, identified by its read-only asset configuration as United Stables and by public
spot metadata with eight-digit asset precision. The built-in currency registry now carries that
identity and precision. The active position produced one report; the one-hour window contained no
orders or fills and remains explicitly incomplete. Observed account-wide weight increments were 40
for UM ordinary orders, 40 for UM algo orders, 40 for CM orders, and 5 for margin orders. The
collection used authenticated GET requests only and did not authorize trading.

On 2026-09-19, the current build reproduced that result through an explicitly configured local
proxy. Public UM metadata used the same proxy without receiving PAPI credentials. All read-only
collections succeeded, the wallet and PM risk views remained available without issues, and mass
status returned one position with no orders or fills in its one-hour incomplete window. The
evidence retained `reports_complete=false` and `trading_authorized=false`; no write request or
trading command was issued.

Prepare a local JSON credential file with `account_id`, `api_key`, and `api_secret`. Optional
fields match the Python read-only config constructor, including `base_url` for a configured
gateway or loopback server, `proxy_url`, and integer request/operation timeout bounds in
milliseconds. When the script loads public Binance UM metadata, it also uses the configured proxy
without forwarding PAPI credentials. The file contains plaintext secrets and must stay outside
version control.

From an environment containing the newly built PAPI-enabled wheel:

```bash
python examples/live/binance_papi/read_only_acceptance.py \
  --credentials /path/to/papi-credentials.json \
  --instrument-id BTCUSDT-PERP.BINANCE \
  --instrument-id ETHUSDT-PERP.BINANCE \
  --lookback-minutes 60 \
  --output /path/to/papi-evidence.json
```

The script loads public Binance UM metadata without passing PAPI credentials to the public
adapter. Alternatively, pass `--instruments-file` with a JSON array of previously serialized
`CryptoPerpetual.to_dict()` or `CryptoFuture.to_dict()` values. The loaded metadata must match
every requested instrument exactly; a partial catalog fails before PAPI requests.

The output is a new, owner-only file containing **unsanitized private account data**. It preserves
original JSON as strings within the bundle so Python never rounds raw numeric tokens. It records
source failures and leaves later operations unattempted after a required collection fails. An
existing output file is never overwritten. A zero exit status means the selected GET collections
succeeded; every acceptance decision remains subject to review. Sanitize captures before sharing
them or adding fixtures.

Authenticated acceptance of the supported projection must establish its zero-liability scope,
account-wide CM and margin query behavior, V2 coverage, exact wallet output, and validity metadata.
Evidence that the existing account cannot provide is listed explicitly in
[ACCOUNT_VERIFICATION.md](ACCOUNT_VERIFICATION.md); unsupported debt and uncollected live algo,
retention, flat-account, and throttling cases must not be represented as live acceptance. Their
offline regressions remain distinct from authenticated evidence. PM capacity is not assigned to a
USDT/USDC wallet, and a zero balance is not substituted for an unavailable projection. Totals-only
balances deliberately leave native free/locked components unavailable.

## Request policy

SDK retries are disabled. Signed GET operations use Nautilus bounded retries for known transient
5xx statuses and adapter-owned timeouts; each retry reacquires endpoint weight before a fresh SDK
signature. Authentication, clock, decode and unknown SDK failures are not blindly retried.
Diagnostics retain typed status/code evidence without SDK error strings or signed URLs.

The ordinary UM write transport allowlists only signed POST and DELETE requests to
`/papi/v1/um/order`. It accepts validated market or limit submissions and exactly identified
cancellations, preserves quantity and price as Decimal text, and generates its signature only after
all quota waits. Every write operation has at most one dispatch and never enters the GET retry loop.
Cancellation or budget failure before dispatch is `CommandFailure::NotSent`; an explicit supported
venue rejection is `VenueRejected`; transport loss, timeout, in-flight cancellation, `-1000`,
`-1001`, `-1006`, `-1007`, rate limiting, 5xx, or response decoding after dispatch is `Ambiguous`.
Cancel not-found codes also remain ambiguous pending order recovery. SDK 69.2.1 erases 5xx response
bodies, so its different documented 503 messages cannot be distinguished safely.

All quota waits complete before the coordinator rechecks the evidence generation and send
permission. The journal then synchronously records `MayHaveDispatched` as the final fallible step
before the socket request. A failed barrier sends nothing; a valid response must return matching
symbol, venue order ID, and client order ID. Success is retained as observed until authoritative
terminal evidence, while not-sent and explicit rejection release the operation and ambiguous
outcomes keep its reservation.

All Rust client instances share a process-wide 3000-weight/minute gate, a burst of 40, and four
concurrent attempts. The write transport additionally applies a process-wide 1000 new-order/minute
gate with burst 20, below the documented account allowance of 1200/minute. Failed dispatched
submissions conservatively consume this local quota; cancellation does not consume a new-order slot
but still consumes the shared request gate. Defaults are five seconds per attempt, sixty seconds per
operation, 256 attempts and 100,000 decoded rows. Clones of one read-only client share cancellation
and retained observations. The execution session and its ad hoc query/report reader use separate
cancellation domains while sharing the process-wide gate, so stopping a query cannot prevent the
session from closing its listen key. Other processes sharing the IP or account require separate
quota coordination.

Account-wide UM ordinary/algo and CM open-order reads reserve their documented unscoped weight of
40. The margin open-orders documentation assigns IP weight 5 but separately states that an
unscoped request count equals the number of currently trading symbols. Authenticated acceptance
must compare its quota headers before this diagnostic collection is run repeatedly.

A 429, 418, or recognized throttling code permanently closes the shared gate for the process.
SDK 69.2.1 loses error response headers, so an unknown `Retry-After` cannot trigger automatic
recovery. A restart requires externally verified venue backoff. Successful response metadata
retains endpoint/symbol, request/receipt times, status and numeric quota headers. The SDK buffers
the complete body before exposing it: the adapter's 8 MiB bound limits parsing and retention,
not that SDK allocation.

## Exact account observations

The internal `observations` module parses balance, PM account summary, UM account V1/V2, UM current
ordinary/algo orders, CM positions/orders, and cross-margin current orders. It retains native asset identity,
separate liabilities/PnL/margin fields, exact decimal text, source/version/scope, account ID,
collection generation, receipt time, and the original JSON. Missing, null, empty, invalid and
valid fields remain distinct. Unknown status strings remain observations, not trading permission.

Each account/source slot retains its last parsed response after a failed refresh. Receipt age
uses monotonic time; a recently received response does not establish freshness of venue risk
data. Risk-only updates are retained independently of balance changes. A response is bounded
to 8 MiB, and invalid envelope shapes, duplicate identities, or scope mismatches fail the refresh.
Malformed scalar values remain explicitly invalid; a consumer must require and economically
validate every field it uses. PM purchasing power is not projected into a native balance.

The read-only client refreshes all nine sources within one generation and operation budget,
retaining successful sources independently after a partial failure. The SDK decodes into raw
JSON before the exact observation parser runs, preserving missing/null distinctions. There is no
native free/locked balance mapping. A successful wallet projection contains a formal reported
margin `AccountState` with `base_currency=None`, empty complete balances and margins, and exact
native `total_only_balances`. The private session publishes it after bounded recovery converges;
standard account queries use the separate conservative publication contract below. The
[synthetic account fixtures](test_data/observations/README.md) and
[official report examples](test_data/reports/README.md) do not establish live compatibility.

Authenticated endpoint behavior for the sampled scope and supported wallet projection is accepted.
A bounded 2026-09-20 live run also accepted authenticated PM risk startup and ordinary UM MARKET,
LIMIT GTC/IOC/FOK, GTX post-only, reduce-only close and exact targeted cancellation for one
allowlisted BTCUSDT scope. Final REST observations showed BTCUSDT flat with no open order and the
pre-existing read-only GWEIUSDT position unchanged. A follow-up decoder and stream-scheduling fix
delivered MARKET open and reduce-only close fills about 160 ms after submission, before subsequent
REST account recovery. Direct IOC expiration, partial and multi-fill orders, dynamic production
rebaseline, unsupported account states, unobserved historical/algo retention and live throttling
remain open acceptance work. The rationale and detailed evidence are recorded in
[ACCOUNT_VERIFICATION.md](ACCOUNT_VERIFICATION.md).

## Standard account queries

Starting with `2.0.0rc14`, a running strategy can request an account refresh using the standard API:

```python
self.query_account(account_id, client_id=BINANCE_PAPI_CLIENT_ID)
```

The execution client publishes a standard `AccountState` through the runner and portfolio into
the cache. Submission means acceptance only. Each client admits at most one account query task;
commands submitted during that task coalesce without queuing another refresh. Applications own
their timer, timeout and retry policy. There is no per-command completion or failure event.

Queries use the existing ad hoc reader, cancellation domain and shared HTTP budget. All nine
requests must succeed in the current generation: `/papi/v1/balance`, `/papi/v1/account`,
`/papi/v1/um/account`, `/papi/v2/um/account`, `/papi/v1/um/openOrders`,
`/papi/v1/um/algo/openAlgoOrders`, `/papi/v1/cm/positionRisk`, `/papi/v1/cm/openOrders`, and
`/papi/v1/margin/openOrders`. This includes the reader's UM V1 observation even though wallet
projection uses V2. Receipt age and combined collection span must fit `operation_timeout`.
Queries and recovery publish the same reported totals and wallet differences.
Starting with `2.0.0rc16`, account queries do not apply recovery's instrument or product-scope
admission checks. Nonzero UM positions and open orders outside the configured instrument scope
no longer prevent publication. Recovery and risk projections retain their existing checks;
query success does not establish recovery readiness or extend the trading allowlist.
PM `actualEquity` and `uniMMR` must both be valid exact decimal strings. A failure publishes no
query event; the account ID and failing endpoint or projection reason are logged. Retained reader
values cannot turn that failure into a successful query.

The local `info["papi"]` schema is specific to this fork, not a promised official PAPI schema:

```json
{
  "portfolio_margin": {
    "source": "/papi/v1/account",
    "actual_equity": "2234.1234567800",
    "uni_mmr": "51.12345678",
    "account_equity": "2250.9876543200",
    "account_maint_margin": "12.3400",
    "account_status": "REDUCE_ONLY",
    "units": {
      "actual_equity": "USD", "uni_mmr": "ratio",
      "account_equity": "USD", "account_maint_margin": "USD"
    },
    "ts_source": 1617939110373000000,
    "ts_received": 1800000000000000000
  },
  "wallet": {
    "source": "/papi/v1/balance",
    "coverage": "returned_assets",
    "asset_times": [{"asset": "USDT", "ts_source": null}]
  },
  "sources": [
    {"endpoint": "/papi/v1/balance", "ts_received": 1800000000000000000, "generation": 1}
  ],
  "ts_published": 1800000000000000000
}
```

The example abbreviates `sources`; actual events include all nine endpoint receipts. Times are
integer Unix nanoseconds. `ts_source` is the venue's validated `updateTime`, or `null` when
unavailable; zero remains zero. The summary and each returned wallet asset retain separate source
times. UM positions carry their own source times as described below; no venue timestamp is inferred.
`ts_published` and `AccountState.ts_init` mark event construction for publication; `ts_event` is
the `/papi/v1/balance` receipt time. None of these client times renew venue source times.
USD equity is never relabeled as a USDT balance, and no free/locked amounts are invented.

Starting with `2.0.0rc15`, the summary also includes `account_equity`, `account_maint_margin`, and
`account_status` from that same `/papi/v1/account` response. Both amounts retain the original exact
decimal strings in USD, including trailing zeros; `account_equity` is distinct from `actual_equity`.
Status retains the original nonempty string, including unknown or non-`NORMAL` values. Missing,
null, empty, or invalid optional fields appear explicitly as `null`. They do not add query success
requirements, become zero or `NORMAL`, or reuse a previous response's values. Consumers decide
whether such a summary is partial. All summary fields share that response's source and receipt
times. Empty/error responses remain rejected, and trading authorization still requires valid
`NORMAL` status independently of query publication.

Wallet coverage is the rows returned by that REST response, not an assertion that every known asset
was returned. Cache merges balances by currency: explicit zero replaces a prior value, while an
absent asset does not clear it. `last_event` is the latest event, not the complete accumulated cache
or a merged PM observation. Later recovery or balance events can have no PM summary; that means no
summary update. Consumers must retain per-source last-good values and their original times and
decide expiration independently.

Query publication holds the recovery and risk pending-application locks through enqueueing. If
either checkpoint is pending, the query fails without publication; the caller can retry later.
Queries do not create or confirm checkpoints, install trading evidence, or enable trading.
Stopping cancels the query and closes admission. Restart uses the existing task lifecycle.

The public factory still requires 1-256 explicitly scoped, preloaded instruments, including for
read-only execution. Empty scope is unsupported. Read-only connected execution supports queries.
A started execution client can also query before connection, but this does not make a LiveNode
whose startup recovery is blocked ready to run strategies. With an already running node, pending
recovery/risk application rejects publication. Retain downstream fallback collection where the
node cannot start or wallet amounts cannot be represented safely.

Offline validation includes real factory/engine checkpoint interleavings and the installed-wheel
script `python/tests/integration/binance_papi_query_account.py`. It exercises a read-only LiveNode,
standard strategy queries, two quiet-account updates, exact summary fields, coalescing, explicit
zero and missing asset semantics, optional summary updates and missing/invalid fields, failed
publication and subsequent recovery. It submits no orders
and is not live venue acceptance.

### UM position metrics

Starting with `2.0.0rc16`, `info["papi"]["position_metrics"]` contains two independent observations,
from `/papi/v1/um/account` and `/papi/v2/um/account`, collected by the existing nine-request refresh.
It adds no HTTP calls, polling, metadata discovery, or changes to `PositionStatusReport`.
Each entry has the following shape (the example abbreviates the list to one source):

```json
[
  {
    "source": "/papi/v1/um/account",
    "generation": 1,
    "ts_received": 1800000000000000000,
    "coverage": "returned_positions",
    "positions": [
      {
        "symbol": "BTCUSDT",
        "instrument_id": "BTCUSDT-PERP.BINANCE",
        "position_side": "BOTH",
        "position_side_recognized": true,
        "position_amount": {"state": "value", "value": "0.010"},
        "leverage": {"state": "value", "value": "10"},
        "unrealized_pnl": {"state": "value", "value": "0.11000000"},
        "unrealized_pnl_currency": "USDT",
        "metadata_status": "available",
        "ts_source": 1617939110373000000
      }
    ]
  }
]
```

The account identity is the enclosing `AccountState.account_id`. Rows are not filtered by the
execution scope. Symbol matching uses the validated instrument metadata's exact Binance raw
symbol; `instrument_id` is that instrument's native ID and `unrealized_pnl_currency` is its settlement
currency. Only preloaded metadata in this client's configured scope is used. Without a match,
`metadata_status` is `missing`, and both ID and currency are `null`; the source symbol and raw
metrics remain available. No currency or instrument ID is guessed from symbol spelling. A PnL
with unknown currency must not be displayed as a monetary value in an assumed currency.

`position_amount` is the signed exchange `positionAmt`, with no quantity rounding. `leverage` is
the contract's configured leverage, validated as a positive integer, not account effective leverage
or a leverage-bracket limit. `unrealized_pnl` is the exchange's `unrealizedProfit` at observation
time, not local Portfolio PnL and not a promise to update on each quote. Valid numeric values retain
exact decimal strings, including trailing zeros. Fields have states `value`, `missing`, `null`,
`empty`, or `invalid`. Only `value` is usable; an `invalid` field may include raw rejected input in
`value` for diagnostics. Missing or invalid fields never become 1x or zero. `position_side` retains
the exchange string; `position_side_recognized` accepts `BOTH`, `LONG`, and `SHORT`. Observing hedge
sides does not enable hedge-mode trading. Unknown sides must not be associated with an engine
position by guessing.

V1 and V2 are separate observations even when they share a refresh generation. The adapter never
selects individual fields across them, replaces a missing V2 field with V1, or reconciles conflicting
quantities/PnL. Consumers can prefer a complete, fresh V2 row; if it lacks required fields such as
leverage, they can instead select a complete, fresh V1 row. Select the entire row with its own
endpoint, quantity, and times. If sources disagree, retain that disagreement rather than claiming
a single consistent snapshot. Check account, symbol/instrument, side, observed quantity, and age
before associating a row with an independently received `PositionStatusReport`; quantities can
change between requests. Duplicate symbol/side rows within one response are rejected during parsing and prevent publication.

`ts_received` is the actual endpoint response receipt, and `ts_source` is the row's validated
`updateTime` in Unix nanoseconds, or `null` when unavailable. Zero remains zero. Source update time
does not guarantee that every field, including mark-dependent PnL, changed at that instant.
`generation` is local to the reader, not a globally unique account version. The two endpoints'
receipt times remain distinct; event construction, a later query, or a balance delta cannot renew
the times of previously retained metrics.

`returned_positions` covers only rows present in that response. Explicit zero amounts are retained;
absent symbols or empty arrays do not prove that previously observed positions closed. HTTP or
response parsing failure still prevents the entire query event. Missing/invalid individual numeric
metrics remain classified in a successful event and never reuse prior values. Later account events
without `position_metrics` do not update this observation. Consumers retain last-good observations
with their original times and independently expire them; the cache's `last_event` does not merge
these extensions across events.

## Execution recovery observations

Retain the `BinancePapiExecutionClientFactory` passed to the node builder and call
`factory.recovery_state_json(client_id)` to sample that exact native execution client. Factory
clones share the observation registry. An unknown client returns `None`; a disposed client returns
a stopped snapshot. This does not create an account session or expose an authorization setter.

The versioned JSON identifies the account and declared instruments, session/recovery/transport
revisions, delivered and applied fact versions, scope completion, risk generation and age, unresolved
journal commands, and current native permissions. `status="ready"` means the native scoped recovery,
engine application, and current increase-risk admission are satisfied. It does not transfer ownership
of external orders or authorize a business strategy to trade. Historical report completeness remains
explicitly false and is not used as proof that an unknown order is absent.

Consumers expire snapshots using `sampled_at_ns` and `valid_for_ms` (at most one second and no longer
than the remaining risk lifetime). A sample is not a durable trading permit: transport changes can
revoke authority immediately, and each command still crosses native admission and dispatch checks.
The `position_handoff` field reports an explicitly configured position handoff receipt; a missing
handoff is `null`. Handoff verification failures prevent engine application acknowledgement and
restrict the actual account session.

## Local tests

```bash
bash scripts/strip-adapter-env.bash cargo test --locked -p nautilus-binance-papi --lib
bash scripts/strip-adapter-env.bash cargo test --locked -p nautilus-binance-papi --features python --lib
uv run --project python --no-sync pytest \
  python/tests/unit/adapters/binance_papi
make py-stubs
make format
make pre-commit
```

The Python boundary tests require the PAPI-enabled extension to be installed. A feature-disabled
wheel skips that module; the standalone wheel smoke test uses mandatory assertions instead.
