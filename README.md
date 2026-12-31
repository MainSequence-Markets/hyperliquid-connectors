# Hyperliquid read-only perpetuals connector

The service reads the [public Info endpoint](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)
for original perpetuals on mainnet and testnet. Signed-in users can watch
any public account without prior approval. The optional named API wallet is
sealed separately. There are no signing or order routes. The API records
private bindings, sync operations and fill evidence
through MetaTables and publishes snapshots through Markets. Wallet registration
reads equity and creates an account without writing holdings or instruments.

## Instrument discovery and automatic registration

`GET /v1/assets/perpetuals?network=mainnet` returns the live active original
perpetuals. Use `network=testnet` for the paper venue and `active_only=false`
to include delisted rows. The list preserves native ordinals before filtering.
HIP-3 builder markets and spot are separate markets outside this connector.

Sync freezes the network, full ordered venue catalog and positions together.
It validates all nonzero positions, then resolves the underlying oracle
references and perpetual contracts needed by that observation. Missing rows
are created through Markets and verified by UID, economic terms and calendar
before the complete holdings set is published. A flat capture creates no assets.
Sync never opens the trading credential. A missing, conflicting or delisted
open contract blocks publication of the whole snapshot. Resolve the cause and
recover the saved operation for a publication error.

Mainnet contracts keep `HYPERLIQUID:PERP:<coin>`. Discovery resolves existing mainnet identities from Markets, including the original ETH contract.
New paper snapshots use `HYPERLIQUID:PERP:TESTNET:<coin>` and testnet oracle
references because native IDs and lot sizes can differ. The paper portfolio
uses the verified USD quote and USDC settlement terms. Historical snapshots
retain the identifiers they were published with.

## Deployment

The Production branch uses `.mainsequence/workflows/hyperliquid.yaml`.
The private API, migration Job and manual enrollment Job use the platform's
workload identities. A successful migration on the candidate image is required
before rollout. The branch owns the `hyperliquid` namespace. Only the API
and enrollment Job need access to Markets. The workflow enables no public
ingress, execution, MCP tools or recurring Jobs.

Revision hl0002 adds a separate sealed credential table. Roll back via a reviewed compatible code
revision that preserves the tables, workflow keys and private history.
Do not downgrade hosted tables from a workstation.

### Install or relocate

The workflow selects the Production role in each organization. The API and Jobs
require the SDK's verified runtime identity. No branch or Environment UUID goes in
source. Grant the named MetaTables and Markets dependencies and provision the
Environment's own `HYPERLIQUID_CONNECTORS_DATA_KEY` through the platform before
deploying. Preserve the existing key on upgrade. Never copy secrets from another
Environment or place them in a workflow.

The registry uses the active Markets backend. It requires the venue-specific
`HYPERLIQUID:USDC` collateral asset, a stored calendar sourced from 24/7 and the Markets types for derivatives and
crypto indices. An empty inventory uses CRYPTO_24_7 by default. Set
HYPERLIQUID_CALENDAR_IDENTIFIER to select another exact calendar identifier.
Normal sync resolves or creates required oracles and contracts on demand.
The optional mainnet operator flow below uses pre-existing oracle references
to review a batch before registration.

```sh
hyperliquid-connectors plan --calendar CRYPTO_24_7 --index-pattern 'HYPERLIQUID:ORACLE:{coin}' --symbol BTC --symbol ETH > plan.local.json
# Review the complete plan, including every dependency and native ordinal.
hyperliquid-connectors register --calendar CRYPTO_24_7 --index-pattern 'HYPERLIQUID:ORACLE:{coin}' --symbol BTC --symbol ETH --approved-plan plan.local.json
```

Omit repeated `--symbol` flags to plan all active original perpetuals. A missing
index blocks the plan. The operator re-reads the ordered catalog before writing
and verifies stored terms afterward. Preserve existing contracts. Roll the API
after adding instruments to reload the registry. Testnet watch accounts use network-specific contracts. Startup and catalog reads never create assets. The standalone operator
still accepts its prior `HYPERLIQUID_MARKETS_CONFIG` file without discovery flags.

For a **new** installation set `cors_allowed_origins: []` until the platform
returns the site's public URL. Use its exact HTTPS origin. The shared
`python -m ms_markets_connectors.cli.deployment` workflow renderer supports
`--portable` and `--site-origin`. For **existing** releases the checked-in
omission preserves the stored policy on reconciliation. Verify the exact
origin, reader grants, workload identity, existing account UIDs and positions
before promotion. Keep the workflow path, keys, namespace and previous image.

CI runs the installed wheel from outside the checkout. The tests use isolated
storage, synthetic identities and simulated service responses. They do not
provide live workload authentication evidence.

The shared explorer models and set-aware holdings functions come from
the pinned `ms-markets-connectors==0.1.5.dev12` PyPI build of commit
`a8dcb1f`. Install from `requirements.txt` to reproduce the deployed version.

## Sync performance and verification

An authorized sync measures the venue, account verification, instrument
resolution and publication stages in the HTTP completion log under
`data.sync`. Counters track logical calls, verified cache hits and misses.
The elapsed timer includes ledger work. Compare the same HTTP or operation
clock for each run. Keep cold registration separate from reuse.

Each publisher retains verified public contract identities for at most
120 seconds, keyed by network, native terms and configuration. It checks
current future terms and calendar links on every open book. Overlapping
instrument registrations coordinate within the publisher. Recovery refreshes
identities and checks for an exact prior snapshot before writing. A fresh
capture uses immutable registration and verifies the returned set against
its exact nonempty rows. Flat observations still require an explicit header.
The hosted ledger checks the active lease, owner and revocation atomically
when it commits the result. No account authorization or credentials are cached.

## Enrollment and access

Use the site for normal registration. The legacy enrollment Job is restricted
to trusted operators. Existing mainnet accounts using
`HYPERLIQUID:PERP:<lowercase address>` retain their identifiers and owner.
New watches use the existing unique address column as a locator of the form
`<network>:<scope>:<lowercase address>`. The scope is a stable UUID derived
from market, network, owner and address. The locator is also the Markets
identifier suffix. Only the public address goes to Info. A second owner gets
a separate Markets UID, name, history, credential and revocation boundary.
Testnet uses paper accounts. The signed requester determines access on every call.

Use the Job with `revoke --account-uid <account UUID> --owner-uid <user UUID>`
to revoke a binding and erase any enrolled credential. Never use the standalone
PostgreSQL operator to modify the hosted binding.

Call the release with the Main Sequence SDK. Caller identity comes from
verified platform authentication. Sync and recovery are bodyless.
Check readiness and the saved operation, then compare the receipt against
Markets. A successful HTTP status alone does not establish a successful sync.

### Site registration

Send the same public payload to preflight and create.

```json
{"account_name":"ETH reader","network":"testnet","address":"0x1111111111111111111111111111111111111111"}
```

Select mainnet or testnet. Use the actual account or subaccount address.
Registration never accepts a private key. Use Sync to write the first snapshot.

### Optional API wallet

Only use a named delegated wallet that Hyperliquid already lists for this
address on this network. Never enter an account private key or seed phrase.
The owner-only enrollment action accepts address, network, api_wallet_address
and api_wallet_private_key over the authenticated API. It validates the derived
address and unexpired extraAgents entry before sealing the key using AES-256-GCM
and the Production HYPERLIQUID_CONNECTORS_DATA_KEY Secret. Only the API needs
value_reader. Provision 32 random bytes encoded as URL-safe base64 before
deployment. Never replace the data key without a migration for stored envelopes.

Enrollment replaces a previous credential. Removal erases the stored envelope
and leaves monitoring intact. Revoke the delegation separately on Hyperliquid.
The public API wallet address records enrollment, not ongoing validity. No
credential is opened for reads and this release cannot place orders. Any future
execution path must independently check authorization, network, delegation,
expiry and trading policy. Do not log request bodies or enable tracing of keys.

## Test locally

Install `requirements.txt` and pytest with Python 3.13 and run
`python -m pytest -q`. Tests exercise the migration and compiled guarded
writes against disposable storage. The standalone PostgreSQL adapter uses
`HYPERLIQUID_DATABASE_URL` and `HYPERLIQUID_MARKETS_CONFIG`. It is independent
of the MetaTables ledger. Only point `HYPERLIQUID_TEST_POSTGRES_URL` at a
disposable PostgreSQL instance.

| Authenticated route | Behavior |
| --- | --- |
| `GET /v1/assets/perpetuals` | Read a network’s original perpetual universe without registering assets. |
| `GET /v1/project-state/configuration` | Read networks, enrollment availability and trading status. |
| `POST /v1/accounts/{account_uid}/actions/enroll-api-wallet` | Store or replace a named API wallet after verification. |
| `POST /v1/accounts/{account_uid}/actions/remove-keys` | Remove the stored credential. |
| `GET /v1/project-state/capabilities` | Lists account features for the verified requester. |
| `GET /v1/accounts` | Search, filter and page authorized bindings. |
| `GET /v1/accounts/discovery` | Read the account collection contract. |
| `POST /v1/accounts/registration/preflight` | Review a public address without writing. |
| `POST /v1/accounts` | Register the reviewed account and return its public record. |
| `GET /v1/accounts/{account_uid}` | Read the account and last confirmed publication. |
| `GET /v1/accounts/{account_uid}/holdings/latest` | Read the latest set, including flat accounts. |
| `GET /v1/accounts/{account_uid}/holdings` | Read rows from up to 100 recent nonempty snapshots. |
| `GET …/holdings/discovery` and `GET …/holdings/latest/discovery` | Describe the authorized position collections. |
| `GET /v1/project-state/readiness` | Verifies the private schema and pinned Markets dependencies. |
| `POST /v1/accounts/{account_uid}/actions/sync` | Bodyless capture for the owner. Check the returned operation status even on HTTP 200. |
| `GET /v1/operations/{operation_uid}` | Reads a saved result. Unknown, revoked and other-owner lookups return 404. |
| `POST /v1/operations/{operation_uid}/actions/recover` | Resumes the stored observation after a failure or expired claim. No new venue read. |

Local requests use a valid SDK bearer token. Hosted requests use the SDK's
verified caller and requester. Only registration and review accept a public
address. The owner always comes from verified identity. The browser test
harness in `tests/site_server.py` runs only on loopback with isolated storage
and synthetic peers. The site test runner starts and stops it automatically.

## Operational limits and recovery

- The venue limits [historical fills](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)
  to the most recent 10,000, in pages of up to 2,000. History is always marked
  partial. Mixed markets count toward paging limits. An unpageable timestamp
  stops capture. Historical quantities retain their original precision.
  A changed trade under the same account, coin and ID fails the transaction.
- A short publishes a positive quantity with direction `-1`. When the last
  position closes, the service creates an empty Markets `AccountHoldingsSet`
  at the observation time. Verified flat syncs return a new set UID and zero
  rows. Exact replay preserves the UID. Never infer a cash position from equity.
  A legacy null UID is local-only evidence. Run a fresh sync with a later
  venue timestamp to establish a published state.
- For an authorized connector account, call
  `hyperliquid_connectors.holdings.read_snapshot(account_uid)`
  on the configured remote backend. A missing set returns `None`. A flat
  set has `holdings == []`. Supply `at` for the historical observation.
  Markets 6.6.3 selects the last **row** on an undated
  `AccountHoldingsSnapshots.get` call. It can still show the prior short.
  The Markets `GET /api/v1/account/{account_uid}/holdings/by-fund/` route
  selects the latest **set**. Check `source_account_holdings_set_uid`,
  date, fund holdings and residuals when verifying a close.
- A concurrent sync returns 409 and a `Location` pointing to the operation.
  If a process stops before responding, a later sync exposes the same pending
  operation. Wait for the worker lease (360 seconds on the hosted service) before recovery.
  Recover `publication_unresolved` with the same operation UID. Verify the
  contract and any existing Markets snapshot before retrying. A request may
  be sent again after a lost response. Markets publication uses the frozen
  account and time, readback and `overwrite=false`. Investigate disagreements
  before resuming. Never clear a pending row to bypass a conflict.
- Revoke future access with the enrollment Job.
  Quiesce in-flight calls first. Revocation keeps audit history and blocks
  re-enrollment. It cannot retract an already sent publication.
- Monitor request latency, failed captures, coverage, active operation age and
  Markets dependency failures. Restore the last compatible image, configuration
  and lock on rollback. Check the schema and reconcile pending work before
  resuming. No signing, asset transfers, execution, target allocation or
  portfolio calculation is part of this deployment.
