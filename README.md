# Hyperliquid read-only perpetuals connector

The service reads the [public Info endpoint](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)
for the original mainnet perpetuals universe. It has no exchange signing keys
or order routes. An operator provisions instruments and verifies account authority. Approved
users can link a read-only account through the site. The API records private bindings, sync operations and fill evidence
through MetaTables and publishes snapshots through Markets. The initial
Production configuration covers ETH perpetuals. Unknown contracts refuse a
capture before publication.

## Deployment

The Production branch uses `.mainsequence/workflows/hyperliquid.yaml`.
The private API, migration Job and manual enrollment Job use the platform's
workload identities. A successful migration on the candidate image is required
before rollout. The branch owns the `hyperliquid` namespace. Only the API
and enrollment Job need access to Markets. The workflow enables no public
ingress, execution, MCP tools or recurring Jobs.

The migration adds three tables. Roll back via a reviewed compatible code
revision that preserves the tables, workflow keys and private history.
Do not downgrade hosted tables from a workstation.

Use `src/hyperliquid_connectors/production.json` only with its verified
Environment and branch. Use the operator's `plan` and `register --approved-plan`
commands with `HYPERLIQUID_MARKETS_CONFIG` when adding approved contracts.
Verify collateral, oracle, calendar, ordered universe ID and precision.
The shared explorer models and set-aware holdings functions come from
the pinned `ms-markets-connectors==0.1.4.dev8` PyPI build of commit
`71dbf73`. Install from `requirements.txt` to reproduce the deployed version.

## Enrollment and access

Restrict enrollment Job runner access to trusted operators. Verify authority
over the address outside the service. Provision or identify the active
non-paper Markets account named by the stable identifier
`HYPERLIQUID:PERP:<lowercase address>`. Run `hyperliquid-enrollment` with
`enroll --account-uid <account UUID> --owner-uid <user UUID>`. The Job obtains
the public address from Markets. It refuses to reassign or reactivate a
binding. Run it with `revoke` and the same arguments to revoke access.
Do not use the standalone PostgreSQL operator to modify the hosted binding.

Call the release with the Main Sequence SDK. Caller identity comes from
verified platform authentication. Sync and recovery are bodyless.
Check readiness and the saved operation, then compare the receipt against
Markets. A successful HTTP status alone does not establish a successful sync.

### Site registration

For self-service registration an operator first verifies authority over the
mainnet account outside the connector. Set the **server-only** environment
variable `HYPERLIQUID_REGISTRATION_APPROVALS` to a JSON list of grants. An example
with synthetic values follows.

```json
[{"owner_uid":"673ec18b-24d4-4a43-92ac-4a396aa46ae7","address":"0x1111111111111111111111111111111111111111"}]
```

Use a lowercase address and one verified owner UUID per address. The API reads
this policy at startup. Invalid or duplicate grants fail startup. An empty or
missing list disables registration while existing bindings remain usable. Use
the operator Job to revoke a binding. Removing a grant alone only blocks new
registration. Never put this policy, private keys or bearer tokens in a site build.

The authenticated site sends the same three fields for review and confirmation.

```json
{"account_name":"ETH reader","network":"mainnet","address":"0x1111111111111111111111111111111111111111"}
```

Review reads the public state without collecting fills or making writes. Check
`allowed`, `blockers` and `unresolved_symbols`. Confirmation repeats the checks,
provisions or verifies the canonical Markets account and saves the owner's
binding. It cannot rename, reactivate or transfer an account. If the response is
lost, inspect the account list and Markets record before resubmitting the same
name and address. The same verified pair can complete an interrupted binding.
Holdings are published only by a separate sync. Testnet addresses must never
be enrolled as a substitute for mainnet authorization.

The Production workflow admits the exact Hyperliquid Connectors site origin.
The site resolves the `hyperliquid` FastAPI release at build time. Recheck the
allowed origin if the static release is recreated. Browser access does not
grant registration rights.

## Test locally

Install `requirements.txt` and pytest with Python 3.13 and run
`python -m pytest -q`. Tests exercise the migration and compiled guarded
writes against disposable storage. The standalone PostgreSQL adapter uses
`HYPERLIQUID_DATABASE_URL` and `HYPERLIQUID_MARKETS_CONFIG`. It is independent
of the MetaTables ledger. Only point `HYPERLIQUID_TEST_POSTGRES_URL` at a
disposable PostgreSQL instance.

| Authenticated route | Behavior |
| --- | --- |
| `GET /v1/project-state/capabilities` | Lists account features for the verified requester. |
| `GET /v1/accounts` | Search, filter and page authorized bindings. |
| `GET /v1/accounts/discovery` | Read the account collection contract. |
| `POST /v1/accounts/registration/preflight` | Review an approved public address without writing. |
| `POST /v1/accounts` | Register the reviewed mainnet account and return its public record. |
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
