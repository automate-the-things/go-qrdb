# Desktop GUI — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

## Build tags

| Tag | File | Behaviour |
|---|---|---|
| `desktop` | `cmd/qrdb/gui_desktop.go` | full Wails v2 GUI with embedded assets |
| `!desktop` | `cmd/qrdb/gui_stub.go` | returns `GUIUnavailableError`; the binary falls through to the CLI |

**The `desktop` tag requires CGO** for native window integration. The Makefile's
`DESKTOP_TAGS` is `desktop production webkit2_41` plus the ordinary
`BUILD_TAGS`.

The embedded server the GUI's connection manager starts is composed under
`qrdb_embedded`. The CLI's `--transport embedded` value is accepted but every
verb given it fails with `EmbeddedTransportUnavailableError`: `buildClient`
(`cmd/qrdb/config.go`) short-circuits it, in every build.

## Exported surface

**Go side** — Wails bindings in `cmd/qrdb/bindings_*.go`, one file per subject
area (kv, mvcc, sql, vector, timeseries, seal, tenant, database, collection,
index, lease, lock, watch, batch, transaction, users, roles, certs, credential,
officer, ceremony, invitations, backup, rebalance, admin, audit, daemon, config,
connection_manager, server). Several have `_stub.go`
counterparts for builds without the corresponding feature tag, so the binding
surface exists whether or not the feature is compiled in.

**TypeScript side** — `@qrdb/sdk` (`sdk/typescript`):

```ts
getClient()   // auto-detects the runtime, returns WailsClient or RestClient
```

| Client | Environment | Mechanism |
|---|---|---|
| `WailsClient` | desktop | Wails IPC to the Go bindings |
| `RestClient` | browser | `fetch()` against the qrdbd REST API |

The service interfaces, error type hierarchy (transport, service, vector,
management, feature errors), watch streaming and npm packaging are documented in
[typescript-sdk/](../typescript-sdk/).

## Invariants

- **One frontend codebase runs in both environments.** A view that only works on
  one is a defect, not a variant.
- **`getClient()` auto-detects.** Frontend code does not branch on environment.
- **The `qrdb` binary imports only `sdk/go/...`.** Neither the CLI nor the Go
  bindings reach into `pkg/` or an internal package; they use the SDK every
  public consumer uses, and a missing symbol is added to the SDK, never copied
  into the CLI. `TestCLI_ImportsOnlyTheSDK` (`test/buildgates`, run by
  `make test` and `make check-action-pins`) enforces it for non-test code. The
  one exception is the in-process server the `qrdb_embedded` build composes for
  the desktop app (`bindings_server.go`, `embedded_barrier.go`,
  `database_instance_registry.go`, `host_adapter.go`); the gate lists those four
  files and fails when one stops needing its place.
- **There is no login screen and no password path.** Authentication is mTLS at
  the TLS handshake; the header identity is the client certificate's Subject CN.
- **The browser path uses the ordinary REST API plus CORS.** No GUI-only
  endpoint exists, so the GUI is exactly as privileged as the certificate it
  presents.
- **Views are capability-gated** against the server's reported capabilities
  rather than a hardcoded list, so a server without a feature shows no view for
  it.
- **Assets are embedded** with `//go:embed` by `make build-client`; the binary
  needs no external files at runtime.
- **Display detection decides whether the GUI launches with no arguments** —
  Linux on `DISPLAY`/`WAYLAND_DISPLAY`, Darwin always **unless `SSH_TTY` is
  set**, Windows always.
- **A non-`desktop` build returns `GUIUnavailableError`** and falls through to
  the CLI rather than failing.
- **The database wizard's barrier passphrase is write-only.** Choosing the
  passphrase barrier asks for the passphrase and a confirmation (both
  `type="password"`); the create request carries `barrier: { enabled: true,
  mode: "passphrase", secret }`. The passphrase lives in the barrier step, then
  in the wizard store only until the create request is built:
  `takeBarrierPassphrase` hands it to the request and clears it before the
  request is sent, so neither a successful nor a failed create leaves it
  behind, and cancelling the wizard (`resetDatabaseWizard`) clears it. It is
  never logged -- the create step logs a summary of the request, not the
  request -- and the summary step shows only that it is set. Returning to the
  barrier step asks for it again, and tearing the wizard down by any route
  (`onDestroy` → `clearBarrierPassphrase`) clears it. The barrier defaults to
  none, so the barrier is opt-in.
- **The database wizard enrols a Shamir database's share holders.** Choosing
  the Shamir barrier asks for M of N as whole numbers, 2 <= M <= N <= 255,
  the bounds the server's seal enforces (a share's x-coordinate is a non-zero
  byte, so a key splits to at most 255 shares). The create request carries `barrier: { enabled: true, mode:
  "shamir", sharesRequired: M, sharesTotal: N }` and no secret: the server
  creates the database sealed, with its custody not yet initialized. A
  **holders** step follows the create, for a Shamir database only. It enrols
  exactly N holders through the unified holder model -- one
  `HolderEnrolmentForms` entry per holder (username, role, the holder's own
  CSR), each sent as `officers.registerDatabaseOfficer` -- and shows each
  CA-issued certificate to hand to its holder. Once all N are enrolled,
  **Initialize** calls `officers.initializeDatabaseShamir`, which splits the
  database's key at the M-of-N the create fixed and seals one envelope to
  each holder. The step then shows the CLI commands with which holders claim
  and unseal. **The wizard administers holders; it never claims or submits.**
  No share, no envelope and no holder private key passes through it: claims
  and quorum submissions are made with the holder's own keys from the qrdb
  CLI or the desktop app's holder bindings, which keep the keys in Go, and
  the wizard runs no cryptography in the page.
- **The wizard refuses Shamir only when the server cannot serve it.** It keeps
  no list of seal modes it withholds: the Shamir card is always selectable,
  and whether the server can build the barrier is the server's answer to the
  create. A server whose database barrier manager has no share-holder custody
  wired refuses with `ShamirCustodyNotConfiguredError` (FailedPrecondition),
  an M-of-N it cannot split with `ErrShamirThresholdInvalid`, and a database
  without its own store with `SharedStoreBarrierUnsupportedError`. The create
  step shows the server's refusal, and a refused create leaves no database
  behind.
- **Leaving the holders step before Initialize** leaves the database created,
  sealed and without custody; nothing it holds is usable until custody is
  initialized. The step says so before the wizard closes. Custody is
  completed in the database's admin view, with `qrdb database barrier-officer
  register` and `qrdb database barrier-init-shamir`, or by dropping the
  database.
- **The database view resumes a pending custody.** `DatabaseHoldersPanel`
  reads the database barrier's status (`database.barrierStatus`) and treats a
  Shamir database as not yet initialized while it reports no `initializedAt`.
  Such a database shows the enrolled holders, each with a **Remove**
  (`officers.unenrolDatabaseOfficer`: before initialization a holder holds no
  share, so no quorum is needed), `HolderEnrolmentForms` for the N less those
  already enrolled (N is the database's `sharesTotal`), and **Initialize**,
  enabled only once exactly N are enrolled; the rekey and
  revocation rounds appear only once custody is initialized. The same rule
  holds as in the wizard: holder admin only, no share, envelope or holder key
  in the page.
- **Enrolment stops at N.** The server refuses a holder past N before
  initialization (`HolderLimitReachedError`), so two tabs, the wizard beside
  the database view, or the CLI cannot overfill a database. A database
  already enrolled past N shows why **Initialize** cannot
  run (`db-holders-over-limit`), offers no further enrolment, and is cleared
  by removing the extra holders.

- **`ServerInitWizard` drives one `ceremony.initialize` call.** `qrdb init` is
  the only system bootstrap, so a holder cannot be registered on a
  ceremony-backed system barrier before that call: `BarrierInitializeShamir`
  on it refuses outright (`*SystemBarrierInitRefusedError`). Share holders are
  collected locally by `CeremonyOfficerForms` -- no server call per holder --
  and sent together with the chosen barrier secret (passphrase mode) or
  officer list (Shamir mode) and the bootstrap admin credential
  (`StepAdminCredential`: CSR, bring-your-own-certificate, or
  dev/test/evaluation-only generate) in the one request. The response carries
  every holder's issued certificate, so the "complete" step shows them
  directly.
- **The generated admin key never reaches this page on the desktop
  (Wails) path.** `CeremonyBinding.Initialize`
  (`cmd/qrdb/bindings_ceremony.go`) intercepts
  `CeremonyInitializeResponse.AdminKeyPEM` when the admin-generate path was
  used, writes it to a local file under this machine's own qrdb config
  directory (`os.UserConfigDir()/qrdb/admin-key-<ts>.pem`, mode 0600), wipes
  it from memory, and returns `AdminKeyPath` -- where it was saved -- in
  place of the key itself. `CeremonyInitializeResponse.adminKeyPem` is
  therefore **never populated on the Wails client**; only `adminKeyPath` is.
  REST has no local machine of its own to save the key to, so it returns
  `admin_key_pem` to the browser directly; the TypeScript type carries both
  fields, mutually exclusive by transport. The key is generated and saved
  locally in Go, so nothing crosses the Wails IPC boundary that would need
  wiping after the write.
- **`ConnectionManager`'s embedded-server creation wizard drives the same
  `ceremony.initialize` call, for every barrier mode including `none`.**
  `BarrierInitialize` (passphrase/none) refuses on a ceremony-backed system
  barrier exactly as `BarrierInitializeShamir` does. The wizard's steps are
  name → mode → discovery (Raft only) → barrier → officers (Shamir only,
  `CeremonyOfficerForms`, validated before the server is created) → admin
  (`StepAdminCredential`, every mode) → summary → applying. "Applying" makes
  exactly one `ceremony.initialize` call after starting the server, tolerant
  of a "none"-strategy barrier `StartEmbedded` already auto-initialized
  (Initialize's own already-unsealed/matching-credential path), and shows the
  same admin-certificate/holder-certificate/admin-key-path result panel
  `ServerInitWizard` does before connecting.

## App shell states and wizard steps

The `AppState` machine and the two wizards' steps are in
[architecture.md](architecture.md#app-shell-state-machine) and
[architecture.md](architecture.md#initialization-wizard).

## Error semantics

| Condition | Behaviour | Fails closed? |
|---|---|---|
| Non-`desktop` build asked for the GUI | `GUIUnavailableError`, CLI runs instead | **yes** |
| No display detected | GUI does not launch; CLI runs | n/a |
| Server sealed | the shell shows the unseal state; no data views | **yes** |
| Capability absent on the server | its view is not shown | **yes** |
| No client certificate | the TLS handshake fails — there is no fallback | **yes** |
| Compliance trail enabled (`EmbeddedConfig.Audit`) but it cannot be opened, or its path leaves the data directory | `StartEmbedded` fails with `EmbeddedAuditError` / `AuditPathOutsideDataDirError`; nothing is started | **yes** |

The TypeScript SDK's error hierarchy separates transport, service, vector,
management and feature errors so a frontend can distinguish "the server said
no" from "the connection failed".

## Makefile targets

The build targets are in [cli.md](cli.md#building-it).

## TypeScript in CI

CI's `test-typescript` job, required by the CI gate, runs the TypeScript SDK's
`tsc`, `npm test` (which typechecks the tests, then runs the vitest suites) and
build, then `svelte-check` on this frontend against the built SDK. The job
also runs the mocked Playwright tier (`playwright.config.ts`, no backend), as
two Playwright shards, one job each (`PLAYWRIGHT_SHARD=1/2` and `2/2`); the
SDK checks and `svelte-check` run in the first. The real-backend (`playwright.real.config.ts`) and DOM (`playwright.dom.config.ts`)
tiers need a live `qrdbd` and run through `make test-e2e` (all three tiers),
`make test-e2e-real` or `make test-e2e-dom`.

The mocked tier uses **per-run ports**, never fixed ones: CI job containers use
host networking, so two jobs on one runner host share a loopback interface. `playwright.port.ts` picks
two distinct free loopback ports when the config loads (or honours
`PLAYWRIGHT_PORT` and `PLAYWRIGHT_PROXY_PORT`) and exports them so worker
processes agree. The first goes to `vite preview` with `--strictPort` and to
`use.baseURL`. The second is the preview server's API proxy target
(`QRDB_PROXY_TARGET`), on which nothing listens: the tier has no backend, so a
request a spec leaves unmocked is refused rather than proxied to whatever
another job's `qrdbd` serves on the conventional admin port. `reuseExistingServer`
stays off in CI, so a run never tests against another job's server.

A refused request is not enough on its own: the UI tolerates many failed
requests (a fallback form, a retry with backoff), so an unmocked call would let
the spec pass. Every mocked-tier fixture and spec therefore extends `test` from
`e2e/fixtures/api-guard.ts`, never `@playwright/test`'s. The guard registers a
catch-all route for every API path before any mock does, matching the prefix
list in `api-routes.ts`, the one list the Vite proxy is built from too.
Playwright tries the most recently registered matching route first, so each
mock answers its own requests and a mock that declines one calls
`route.fallback()`, which hands it to the guard. The guard aborts the request
as the dead proxy would and fails the spec at teardown, naming each unmocked
`METHOD /path`. Specs wait on conditions (a locator, a request, a load state),
never on `waitForTimeout`.

The mocked and DOM tiers serve the UI over **https**, as `qrdbd` serves web
mode: the REST server that carries the embedded UI binds TLS only, and every
secret-bearing SDK call refuses an `http` base URL, so a tier served over
`http` would test an origin production never has and fail its secret-bearing
specs at the SDK. `playwright.tls.ts` generates a self-signed ECDSA P-256
certificate for `localhost` and `127.0.0.1` per run, in memory with
`node:crypto` alone (no dependency, no file written or committed), and hands
it to the Vite server in `QRDB_VITE_TLS_CERT` and `QRDB_VITE_TLS_KEY`, which
`vite.config.ts` reads for both `vite` and `vite preview`. The browser accepts
the certificate only through each tier's `ignoreHTTPSErrors`; no application
code path changes. The real-backend tier starts no web server and talks to
`qrdbd` over https directly.

The mocked tier runs against the **production bundle**, the one `build-client`
embeds. `make test-typescript` builds it (`npm run build`) as its own step
before Playwright starts, and the config's web server only serves `dist/` with
`vite preview`, which proxies the same API prefixes the dev server does, under
Playwright's default start-up timeout. `playwright.bundle.ts` refuses to start
a run whose `dist/` is missing or older than any of the bundle's inputs (the
sources, the build configuration, the lockfile and the built SDK), so
`npx playwright test` run by hand fails with the command to run rather than
testing a stale bundle.

The shared fixtures answer every endpoint the app calls on its own, at start-up
or on navigation, with a response shaped like the real API: the Wails mock
(`e2e/fixtures/wails-mock.ts`) for the desktop bindings, `injectWebRestMock`
(`e2e/fixtures/web-mode-mock.ts`) for web mode. A spec routes only what it
asserts on; its route, registered later, takes precedence over the fixture's.

## Test strategy

- **Go side**: the bindings have unit tests per subject area, including stub
  builds, so the binding surface compiles and behaves with and without each
  feature tag.
- **Display detection** is tested per platform against the environment
  variables above.
- **TypeScript side**: the SDK's vitest suites and `svelte-check` run in CI
  (above). The wizard's barrier passphrase is covered by
  `e2e/database-wizard-barrier-passphrase.spec.ts` (mocked tier): validation,
  the exact create request, and that the passphrase appears on no page and in
  no console message after a successful or a failed create. The Shamir path
  is covered by `e2e/wizard-shamir.spec.ts` (mocked tier): the exact create
  request, enrolment of exactly N holders through the database scope,
  initialization, that no claim or submission is made from the page, that
  the server's refusal of a Shamir barrier is shown and leaves no database,
  and that a database left by "Finish later" resumes its enrolment in the
  database view and initializes once exactly N are enrolled. The specs that assert on the create request share
  `e2e/fixtures/database-create-capture.ts`. On the Go side,
  `TestDatabaseBinding_CreateWithBarrierInitialisesIt` drives a barrier create
  through the binding into a real barrier manager and proves the passphrase it
  sent is the one that unseals the database. `ServerInitWizard`'s
  ceremony.initialize flow is covered by `e2e/ceremony-init-wizard.spec.ts`
  (mocked tier): the exact request for both passphrase and Shamir modes,
  that holder collection makes no network call, that every holder's
  certificate is shown from the single response, that a refusal returns to
  the admin step without losing the already-collected holders, and that a
  generated admin key is never printed on the page. `CeremonyBinding` itself,
  including `saveAdminKeyLocally`'s local-file behavior, is covered by
  `cmd/qrdb/bindings_ceremony_test.go` on the Go side.
  `ConnectionManager`'s embedded-server creation wizard's ceremony.initialize
  flow is covered by `e2e/admin-seal-officers.spec.ts`'s "ConnectionManager"
  suites (mocked tier, served by the Wails mock's `CeremonyBinding`): a
  passphrase-barrier create and a Shamir-barrier create (holders collected
  on their own step, before the server is created), the officers step's
  Next gating, a ceremony refusal shown without connecting a server, that
  the admin-generate path's key never appears on the page, and that
  "Continue to Server" transitions to the main app for both modes.

## Observability

**The embedded server keeps qrdbd's compliance trail when it is enabled.**
`EmbeddedConfig.Audit` (`{"enabled": true, "path": "..."}`, `audit` in the
TypeScript SDK's `EmbeddedConfig`) is off by default. Enabled, the trail is
`audit.OpenTrail` at `path` relative to the data directory -- qrdbd's
`audit-events.ndjson` when the path is omitted -- opened before anything else
in `StartEmbedded`, so the seal barrier records from its first moment. It is
handed to the system barrier, the tenant registry, the service graph (holder
and database barrier events) and the embedded transport (the audit query), and
closed by `StopEmbedded`. A path that is absolute or leaves the data directory
is refused, and the trail is confined to the data directory
(`audit.OpenTrailIn`): a symbolic link in it, at the trail's name or at a
directory on its path, that resolves outside refuses the start
(`EmbeddedAuditError`) rather than carrying the trail there.

The GUI's own state machine is the operator-visible signal: `unseal` means the
server is sealed, and a missing view means the capability is absent. Neither is
an error state to debug — both are the shell reflecting the server.

## Integration Target

Run `make integration-test-desktop-gui` for this feature. The target intentionally selects zero Go integration tests because desktop coverage is the TypeScript SDK and Playwright suite; the accounting row is `test/integration/COVERAGE.md` under `desktop-gui`.
