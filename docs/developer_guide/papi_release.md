# Cairn PAPI wheel release

This fork prepares `cairn-papi` independently from the upstream NautilusTrader release
pipeline. The package intentionally preserves the `nautilus_trader` import path and therefore
conflicts with the official `nautilus-trader` distribution.

Version `2.0.0rc16` is the first independently named release target. Check the
[release workflow](https://github.com/imbingox/nautilus_trader/actions/workflows/papi-release.yml)
and [PyPI](https://pypi.org/project/cairn-papi/) for actual publication status. Earlier versioned
changes below belong to the old `nautilus-trader-papi` distribution. Existing tags and published
artifacts remain unchanged; the `cairn-papi-v2.0.0rc16` tag is distinct from old package tags.

See [third-party status and migration](../../python/README_PAPI.md). This is a temporary personal
fork with an intended future migration to upstream once its PAPI support meets these needs.

## Candidate release contract

| Field               | Value                                                       |
| ------------------- | ----------------------------------------------------------- |
| Distribution        | `cairn-papi`                                                |
| Version             | `2.0.0rc24`                                                 |
| Python              | CPython 3.14, GIL build                                     |
| ABI                 | `cp314`                                                     |
| Platform            | Linux x86_64                                                |
| Platform baseline   | `manylinux_2_34`                                            |
| Build profile       | Cargo `release`                                             |
| Python extension    | Full `nautilus-pyo3` extension with high precision and PAPI |
| Source distribution | Not published                                               |
| Release tag         | `cairn-papi-v2.0.0rc24`                                     |

The upstream baseline is
`46a5658a2f66cf0a798d414dc1b63d98cf10fcc1`. The PAPI feature head before upstream integration is
`67a5fb9a9c1d938bfdb5d3c2531b3e975097423b`, the verified feature merge is
`dda2c3d8f6e6d6bfc3e5a7e72917e69c69129e9a`, and the first `main` integration is
`06c658b3606e052fd6f1cac43b53205d746fb35a`. The final release manifest records the later release
commit and tag.

The version belongs to this distribution. Increment it for every changed PAPI release candidate,
even when the upstream Python version remains unchanged. PyPI files are immutable, so never rebuild
different bytes under an uploaded version.

## Changes in 2.0.0rc24

The account worker accepts identical scoped position rows once and retries conflicting
positions, ambiguous history pages, inconsistent order and trade evidence, invalid fees and
undecodable account responses. The worker keeps the account restricted until reconciliation
and engine application succeed. Authentication errors and closed request gates still require
operator intervention.

## Changes in 2.0.0rc23

Account reconciliation deduplicates identical REST rows, rechecks same-millisecond partial fills
and retries conflicting observations on the same worker. Recovery can rebuild in bounded pages
after exhausting a history budget. When stream identity storage approaches capacity, the worker
queues new frames until the engine confirms the replacement baseline. Recovery diagnostics expose
elapsed unavailability, fallback attempt times and the duration of the last recovered outage.

## Changes in 2.0.0rc22

Position backfill uses the original venue order quantity and individual trades. Recovery can
repair an external order previously sized from its first fill and apply later executions once.
During reconciliation, the worker verifies a bounded batch of private updates against REST
observations before releasing the account checkpoint. Temporary stream queue overflow and
request budget exhaustion trigger automatic recovery.

## Changes in 2.0.0rc21

Account reconciliation rechecks the source order when a fill falls outside its execution interval.
If the venue timestamps still disagree, the running worker keeps the account restricted and retries
with backoff. Diagnostics include the symbol, order and trade IDs, raw venue timestamps, and the
direction and size of the discrepancy. Position-dependent strategies can resume after the engine
confirms the reconciled state.

## Changes in 2.0.0rc20

The PAPI execution client retries recoverable account-session failures on the same worker.
The fallback deadline defaults to three minutes and is configurable. Account recovery diagnostics
report the next retry and whether manual intervention is required. Strategies can resume
position-dependent calculations once the execution engine confirms that the account is current.

## Changes in 2.0.0rc19

Risk application timeouts request a new account baseline and keep new risk blocked. The execution
client supports scoped, bounded fill queries for the LiveNode position check. Recovery diagnostics
expose account application progress and the first restriction cause. See the adapter README for
the host decision gate and periodic reconciliation configuration.

## Changes in 2.0.0rc18

Wallet queries and recovery expose signed, exact component differences alongside the original
venue amounts. Strategies can inspect the differences while the execution client recovers orders
and processes cancellations. The account event uses the existing rc17 storage schema.

## Changes in 2.0.0rc17

Wallet projection reconciles native principal and interest on each nonzero-liability row and
discovers wallet-only currencies from authenticated balance responses. Account events retain the
exchange components and currency definitions across recovery and storage. Apply the updated SQL
table definitions when using PostgreSQL. The adapter README describes the supported identities,
precision bounds, and diagnostics.

## Changes in 2.0.0rc16

Standard account queries publish UM position metrics from the already collected V1 and V2 account
responses. Each source retains exact quantities, configured leverage, exchange unrealized PnL,
field availability, and original receipt/source times. Instrument IDs and PnL currencies come from
known metadata; missing metadata remains explicit. Rows from different responses are not merged.
Queries no longer reject account observations because positions or orders are outside the configured
instrument scope. Recovery, risk, and trading admission keep their existing scope checks.

## Changes in 2.0.0rc15

Standard account queries additionally publish optional `account_equity`, `account_maint_margin`,
and `account_status` from the same PM account response. Amounts retain exact decimal text in USD;
status retains the raw nonempty string. Missing or invalid fields are explicitly null and never
reuse prior values. These fields do not add query success requirements or change trading admission.
Installed-wheel verification covers distinct equity values, precise amounts, non-normal status,
successive updates, and missing/invalid optional fields.

## Changes in 2.0.0rc14

Standard `QueryAccount` refreshes a supported PAPI wallet and publishes exact PM `actualEquity`
and `uniMMR` in `AccountState.info["papi"]`. Queries coalesce per execution client and publish only
when the current observation round succeeds. Source timestamps remain separate from receipts and
publication time. Pending recovery or risk application checkpoints prevent query publication;
queries never grant trading authorization. Empty execution instrument scope remains unsupported.

See the adapter README's standard account query contract and the installed-wheel integration
script `python/tests/integration/binance_papi_query_account.py`. Validation is offline and does not
add a live venue acceptance claim.

## Changes in 2.0.0rc13

Account-only private-stream events no longer block current risk collection while waiting for the
same facts to be applied. Collection waits for previously delivered execution reports, and the
new risk snapshot still requires engine application before authorization resumes. Newer facts
invalidate an older collection, and evidence freshness limits remain unchanged.

Recovery diagnostics report the latest received fact version and include session `issues`.
An application checkpoint or risk-report acknowledgement timeout restricts the session and stops
the refresh worker. The host must handle this state and recreate the execution client; late
acknowledgements cannot restore authority. This release adds offline regression coverage and no
new live trading acceptance claim.

## Changes in 2.0.0rc12

Ordinary UM orders claimed by a strategy can be canceled through the standard single, batch,
and cancel-all APIs without an original Submit journal entry. The adapter validates the engine
order's account, strategy, instrument, and venue identity. Cancel-all selects the current engine
orders within the command scope rather than enumerating historical submissions.

The journal retains cancellation dispatch and recovery records, duplicate-request protection, and
local cancellation of submissions that have not crossed the dispatch boundary. Cancel recovery
checks the persisted venue identity before applying terminal reports. No synthetic Submit,
position handoff, or journal migration is required for an already claimed order.

## Changes in 2.0.0rc11

Quiet accounts periodically refresh their current risk snapshot. The refresh interval is
`max_risk_age_ms / 3`, with a minimum of one second. Refreshes reuse request coalescing, REST
collection, and engine application confirmation. Failed collection retries automatically while
the old snapshot expires on schedule and restricts trading. Once data collection recovers, the
account can become ready without reconnecting.

## Changes in 2.0.0rc10

The production execution factory exposes current recovery evidence through
`recovery_state_json(client_id)`, including generation, scope, freshness, engine application
progress, and operation permissions. Readers do not retain native journal ownership.

Explicit position handoff verifies the stable strategy context and current venue position before
persisting an applied receipt. External orders retain their original ownership, and fills already
covered by the position snapshot do not duplicate recovered positions. Startup reconciliation
notifies the source execution client after applying recovered positions. Missing receipts and
foreign open orders prevent new risk-increasing orders.

These changes support nacre_trader issue #48. The rc9 recovery admission and journal ownership
fixes remain in effect. Validation uses loopback HTTP/WebSocket fixtures, real wheel/client/engine
paths, and isolated persistence. This release adds no live trading acceptance claim.

## Downstream dependency audit

The wheel declares no runtime dependency on the official distribution. A repository scan found no
dependency on `nautilus-trader` inside this fork. The `nacre_trader` project uses a `worker` extra pinned to `nautilus-trader-papi`; its release
upgrade must pin the new published version and artifact hash before delivery.
Do not use an empty compatibility package or a permanent `--no-deps` installation to bypass the
declared dependency.

For every downstream environment:

1. Resolve direct and transitive `nautilus-trader` and `nautilus-trader-papi` requirements.
2. Create a new environment and install exactly one of the three distributions.
3. Run `pip check` or `uv pip check` after all downstream dependencies are installed.
4. Confirm both `nautilus-trader` and `nautilus-trader-papi` distribution metadata are absent.

## Build and verification

The scripts in `scripts/papi-release` are the release entry points. They default to validation and
never upload files.

The formal builder requires a clean checkout at an explicit commit or release tag, CPython 3.14,
Linux x86_64, the locked Rust/Python dependencies, and the exact maturin pin. It builds the full
release wheel and rejects a non-`manylinux_2_34_x86_64` artifact.

```bash
bash scripts/papi-release/build-wheel.bash <release-commit-or-tag> dist/papi
bash scripts/papi-release/verify-wheel.bash dist/papi
python3 scripts/papi-release/generate-manifest.py \
  --wheel-dir dist/papi \
  --source-ref <release-commit-or-tag> \
  --tag cairn-papi-v2.0.0rc24 \
  --output dist/papi/release-manifest.json
```

`verify-wheel.bash` checks the filename and tags, package metadata, archive contents, license,
forbidden files, size, wheel integrity, dynamic-library policy through `auditwheel`, rendered
metadata through pinned `twine`, and an isolated installed-wheel smoke test. The smoke test runs
outside the source tree with `python -I`; it verifies the shared extension, the PAPI facade,
constructor-only secrets and endpoints, exact `Decimal` trading limits, explicit journal wiring,
default trading disablement, and bounded offline failure.

The formal wheel uses the features declared by `python/pyproject.toml`: `extension-module`, `arrow`,
`betfair`, `high-precision`, `mimalloc`, `papi`, `redis`, `postgres`, `defi`, `hypersync`, and
`tracing-bridge`. The Binance SDK remains pinned at `69.2.1`. PAPI HTTP requests select Rustls, but
the full dependency graph also contains native-TLS/OpenSSL. `auditwheel show` is therefore required;
the repaired wheel must carry allowed native libraries rather than depend on undeclared build-host
paths.

A PAPI-disabled wheel is a regression artifact only. Build it from the same source with the other
release features unchanged, verify the SDK and PAPI crate are absent from its dependency graph, and
run `binance_papi_wheel_smoke.py disabled`. Never upload it under the release name and version.

## Capability statement

| Status                           | Scope                                                                                                                                                                                                         |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Implemented and offline verified | Authenticated account observations, account-wide current reports, scoped history, durable command journal, bounded recovery, exact fee/quantity handling, explicit admission limits, default-disabled trading |
| Limited live evidence            | BTCUSDT one-way market open/reduce-only close, GTC/GTX targeted cancellation, FOK behavior, live market fills                                                                                                 |
| Not fully live verified          | Partial or multiple fills, direct IOC terminal delivery, every concurrent scheduling case, complete account-flat coverage, retention boundaries, venue throttling, latest dynamic rebaseline optimization     |
| Unsupported and rejected         | Hedge mode, coin-margined or margin products, unspecified trading instruments, ambiguous credentials or account identity, malformed required wallet fields, unbounded or stale risk evidence                  |

The release does not broaden the adapter's trading scope. Additional live acceptance requires a
separate operator decision with explicit account, action, and size; packaging work never authorizes
orders or account changes.

## Candidate builds

The manually dispatched `.github/workflows/papi-build.yml` builds and verifies the selected commit
using the same release builder and Linux/Python baseline. It uploads the wheel, verification report,
and source commit as `cairn-papi-build-candidate`, without publishing permissions. Candidate verification
does not replace the signed-tag and index verification requirements for a published release.

## Trusted Publishing and promotion

The workflow template is stored outside `.github` at
`scripts/papi-release/papi-release.yml`. A fork maintainer must review and place an approved version
at `.github/workflows/papi-release.yml`, because repository policy reserves that path for
maintainers.

Configure separate `cairn-papi` pending publishers or projects on TestPyPI and PyPI with owner `imbingox`,
repository `nautilus_trader`, the exact adopted workflow filename, and environments `testpypi` and
`pypi`. Only publish jobs receive `id-token: write`; the production environment must restrict the
release tag and require approval where the GitHub plan supports it.

The following steps require a separate release decision; none are performed by the rename:

The promotion sequence is:

1. Merge the validated release branch into `main` without changing the candidate tree.
2. Create signed tag `cairn-papi-v2.0.0rc24` at that exact commit.
3. Build and verify the wheel once, then freeze its SHA-256 manifest.
4. Upload the frozen wheel to TestPyPI through the protected OIDC job.
5. Run `verify-index.bash testpypi ...`; it downloads the file, compares SHA-256, and repeats the
   isolated installation check.
6. Approve the PyPI environment and upload the same artifact bytes without rebuilding.
7. Run `verify-index.bash pypi ...` and archive the manifest and job URLs.

Any source, version, build flag, repair step, metadata, or byte change creates a new candidate and
restarts TestPyPI validation. A missing publisher, registry size limit, failed native audit, or
hash mismatch blocks promotion.

## Upgrade and rollback

Before installation, stop the existing process, capture its package version and account state, and
back up the command journal and related persistence. Install into a fresh environment, verify only
`cairn-papi` owns the `nautilus_trader` package, then start through recovery and venue
reconciliation.

Do not delete or rewrite a journal to clear an unknown command. Before rollback, confirm the older
binary understands the persisted format and reconcile current venue state. If compatibility cannot
be proven, keep trading restricted and recover with an operator-reviewed procedure. Registry files
and release tags are immutable; corrections use a new package version.
