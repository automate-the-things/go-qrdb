# Threat model: go-qrdb

**Layer 2, data.** go-qrdb is:

- the multi-tenant database (KV/MVCC, SQL, vector, time-series);
- **the single barrier authority**: no other project seals, unseals or holds the barrier root key;
- **the single RBAC policy decision point** (PDP) for the portfolio;
- the identity store: users, SPKI certificate binding, the `FactorRegistry`, and first boot.

**Status:** design-level. Code verification is owed.

## Scope

- **In scope:**
  - `pkg/seal`: `StorageBarrier`, `BarrierRegistry`, `TenantBarrier`, `StrategyRegistry`, `StrategySystemBarrier`;
  - `pkg/ceremony` and Shamir custody;
  - `pkg/clustermig`, the enable-encryption migration;
  - the isolation ladder: prefix, barrier, volume and raft modes;
  - `pkg/permission` and the PDP;
  - `pkg/user` and `pkg/firstboot`, admin mTLS enrolment paths A, B and C;
  - the six SDK transports: embedded, gRPC, REST, QUIC, Unix and MCP;
  - `pkg/secret`, the resolver SPI;
  - the backup and replication path through go-objstore.
- **Out of scope:**
  - hardware strategies (go-xkms, composed in);
  - Raft (go-quicraft);
  - token minting and the IAM front end (go-quicbaas).

## Assets

| Asset | Notes |
|---|---|
| D1: system barrier root key, and each tenant's root key | Decrypt all data. A tenant root key may be wrapped under the system barrier (`AllowSystemManagedBarrier`, opt-in, entitlement-gated). |
| D2: Shamir unseal key and its shares | A random 256-bit unseal key wraps the root key, and the shares come from the unseal key. |
| D3: tenant data across all engines | Includes the vector and time-series stores. |
| D4: permission vocabulary, role bindings and the six canonical roles | `so`, `admin`, `operator`, `user`, `auditor`, `custodian`. `owner` is a superuser, inert under separation of duties or FIPS. |
| D5: user records, `CertBinding` SPKI thumbprints, factor enrolments | Authentication anchors for every layer above. |
| D6: invitation tokens and their single-use markers | Pre-auth bootstrap. |
| D7: `__sys:` system keyspace | Includes the migration intent `__sys:encmig/{tenant}/{db}`. |
| D8: chained audit event log | Non-repudiation for every decision. |

## Actors

- **Legitimate:**
  - the system operator (holds the unseal authority);
  - tenant admins;
  - `so`, `custodian`, `auditor` and the other roles;
  - quicbaas, xkms and TP as SDK callers.
- **Adversaries:**
  - a malicious tenant admin or user;
  - another tenant;
  - a compromised quicbaas (it holds broad service credentials);
  - a disk or backup thief;
  - a rogue or colluding custodian;
  - a network attacker on any of the six transports.

## Trust boundaries

1. **SDK transports** (gRPC, REST, QUIC, Unix, MCP): network or local clients cross into qrdb. Embedded is in-process with no boundary.
2. **Tenant to tenant**, inside one process: the isolation ladder.
   - prefix: shared system barrier;
   - barrier: own keying;
   - volume: own storage;
   - raft: own consensus group, per-node keys.
3. **Process to storage and backup** (go-objstore, ruling 228: qrdb is its only consumer).
4. **Operator or custodian to the ceremony** (HPKE envelopes, signed-nonce claim).
5. **qrdb to composed strategies** (an xkms hardware strategy is injected at construction).

## Entry points

- Every transport listener.
- First boot (admin enrolment A, B, C).
- The invitation redemption routes in `preAuthRouteTemplates`.
- The ceremony and share-claim endpoints.
- Unseal and seal.
- MVCC restore.
- The migration journal on start.
- Backup restore.

## Threats

| ID | STRIDE | Threat | Existing control (design) | Gap / question | Risk |
|---|---|---|---|---|---|
| DB-1 | E | **A capability is missing on some transports** and degrades silently instead of failing. | `capability[T]` fails loudly. | **V12 (high, LIVE):** `PermissionClient` exists on embedded only. `Client.Permissions()` returns nil on other transports, and `SealStoreClient` exists on embedded and MCP only. A caller that treats nil as "no policy" gets fail-open behaviour. | H |
| DB-2 | I | **A cross-tenant read through a shared-prefix tenant** (prefix mode). | A tenant prefix plus the shared system barrier. | In prefix mode the separation is logical only. A key-construction bug, or a scan with an unanchored prefix, crosses tenants. Make sure every List/Scan path joins the tenant prefix server-side, never from the caller. | H |
| DB-3 | I/T | **The `__sys:` guard is only a discovery filter.** | `__sys:` is excluded from List/Scan and refused by MVCC restore. | **V24:** quicbaas writes system records under bare `sys:` (scheduler jobs with payloads, KMS version status, DB records). Any tenant prefix sweep enumerates them, and MVCC restore can write them. | H |
| DB-4 | E | **Permission wildcards** (`*:*`, `resource:*`, `*:action`) are granted too broadly, or expanded inconsistently between the PDP and the token's `scp`. | Exact-match `scp` at the PEP. | Where wildcards expand: at mint (quicbaas, from the qrdb-resolved set) or at check. A role that is given `*:*` reaches `so`-denied crypto. Check that the `so` deny holds against wildcard grants. | M |
| DB-5 | S | **Admin enrolment path C** (adopt-presented, against `AdminCertPool`) lets anyone holding a certificate from that pool become admin at first boot. | System-level enrolment is certificate-only. | The pool's contents and the race window at first boot. Bind first boot to TP attestation or a one-time token. | M |
| DB-6 | S | **Invitation token replay or theft.** | 32-byte token, SHA-256 at rest, single use through `SaveIfAbsent`, TTL above zero, a per-tenant store. | Good design. Check: constant-time compare, the token kept out of logs and URLs (query strings), and rate limits on pre-auth routes. | L |
| DB-7 | E | **A `pubkey` enrolment kind** is trusted only on the admin's assertion. | Admin-only. | No proof of possession at enrolment. Record it as accepted, and require a challenge signature at first use. | M |
| DB-8 | I | **Seal and in-flight write crash window.** | Ruling 164: closes in a follow-up SPEC row. | Writes that land during Seal may be persisted unencrypted or under the wrong epoch. Track the follow-up row. | M |
| DB-9 | T/I | **Enable-encryption migration.** A partial migration leaves mixed plaintext and ciphertext, or a hostile node replays the `__sys:encmig` intent. | Journal, generation guard, HPKE envelopes for the unlock credential. | Whether the old plaintext files are securely removed after the swap, and whether a stale-generation node is refused at every step. | M |
| DB-10 | S/E | **Shamir custody.** A colluding quorum below threshold, a share claimed twice, or a share delivered to the wrong holder. | Shares in memguard; claimed once by signed nonce; HPKE to the enrolled holder key; rekey revokes every share. | The custodian's enrolled HPKE key is the anchor, so check how it is enrolled, and that a `custodian` cannot re-enrol another holder's key. | M |
| DB-11 | I | **Passphrase strategy offline attack.** | Argon2id (PBKDF2 under FIPS); never stored in config. | PBKDF2 parameters under FIPS. | M |
| DB-12 | I | **`none` protection reaches production.** | Dev only. | Make sure a non-dev build or profile refuses `none` at start, and that the entitlement `AllowedBarrierModes` cannot list it for a customer tenant. | M |
| DB-13 | T | **Backup or replication builds client-named backends.** | go-objstore. | go-objstore replication builds the source and destination backends from the client's policy, so a client that reaches any replication listener can name a `local` backend at any directory (or a remote target), and the syncer reads or writes there. | H |
| DB-14 | I | **Raft-mode tenants replicate logical plaintext.** | mTLS between nodes, and per-node keys at rest. | The payload crosses the QUIC transport in the clear inside TLS, so a cluster peer that passes go-quicraft QR-1 reads every raft-mode tenant. | M |
| DB-15 | S | **Secret resolver SPI.** A `literal://` fallback for strings with no scheme means a typo'd reference becomes a literal secret. `env://` is declared with no resolver. | `WithFailClosed()`. | Make `WithFailClosed()` the default in every server binary; refuse a bare string where a reference is expected. | M |
| DB-16 | R | **Audit log truncation or tampering.** | Chained event log. | Where the chain head is anchored (log co-signing is a TP SDK row, `log-cosigning`). A local admin can truncate and rebuild the chain. | M |
| DB-17 | D | **Pre-auth route abuse** (invitations, first boot). | — | Rate limits and size limits on pre-auth routes. | L |
| DB-18 | T | **Release tag moved.** | — | (C-1). | H |

## Related boundary items

- C-1 to C-9.
- **Boundary violations:** V12 (high), V24 (medium-high, via quicbaas), V27 and V31 (parallel storage, lease and watch managers in quicbaas, which avoid qrdb's controls).

## Recommendations (InfoSec proposes; Software applies)

1. **Close V12:** implement the transport halves, or make the nil accessor fail loudly as `capability[T]` does. A nil `Permissions()` must never be read as "allowed".
2. **Close V24:** move the quicbaas `sys:` records under `__sys:`, then make `__sys:` a write ACL as well as a discovery filter (only service principals can write it).
3. **Fail-closed secret resolution:** make `WithFailClosed()` the server default and remove the no-scheme fallback to `literal://` in server binaries.
4. **Refuse `none` outside dev:** refuse protection `none` unless a dev build tag is set, and log every barrier mode at start.
5. **Fix it in go-objstore:** build replication targets only from an operator-registered allowlist, never from names given by the client.
6. **Anchor the audit-chain head** outside the node: TP `sdk-transparency-log` and qrdb `log-cosigning`.

## Code verification owed

- [ ] All List/Scan/MVCC paths join the tenant prefix server-side (DB-2).
- [ ] The `so` deny is evaluated against wildcard grants (DB-4).
- [ ] The first-boot path C window and the `AdminCertPool` source (DB-5).
- [ ] Invitation compare is constant-time; the token never appears in logs (DB-6).
- [ ] The state of the ruling 164 follow-up row (DB-8).
- [ ] `none` refusal outside dev (DB-12).
- [ ] The default resolver mode in each binary (DB-15).

## Basis, method and common threats

### Basis and limits

- **These models are design-level:** they were built from the design documents, not from a read of the source code. Each ends with a list of code verification still owed.
- **No secret values appear in any model.** Paths, shapes and evidence only.
- **Unconfirmed items stay here.** A threat in a model is a hypothesis until it is verified.

### Method

- **Decomposition.** For each model: the assets, the actors, the trust boundaries and the entry points.
- **Threats.** STRIDE per boundary crossing and per entry point. Each threat names its existing control (as the design states it), its gap, and a risk rating.
- **Risk rating.** Impact × likelihood at the project's current stage (alpha, not yet exposed to customers unless stated):
  - **H**: key or tenant-data compromise, or a cross-tenant break, reachable by a realistic actor;
  - **M**: needs an insider, a prior foothold or an unusual configuration, or a lower-impact break;
  - **L**: defence in depth, or hygiene.
- **Recommendations** prefer go-enclave (in-memory material), go-xkms (keys and certificates), go-quicbaas (credentials resolved at use time) and go-trusted-platform (attestation decides who receives what).

### Threats common to every model

These hold for all ten models and are not repeated in each one.

| ID | Threat | Evidence | Risk |
|---|---|---|---|
| C-1 | **Release tampering.** Releases are unsigned and replaceable, and a release tag has been moved once already. A consumer pinned by tag can receive different code. | | H |
| C-2 | **Unsigned history on main.** The signatures rule was removed from the P1 rulesets, and one ruleset requires no signed commits. A forged or unsigned commit is not stopped at merge. | | M |
| C-3 | **Review gate not enforced.** A required check that the ruleset does not require can be bypassed by merge. | Check every P1 ruleset the same way. | M |
| C-4 | **Rewritten or hidden history still served.** Old lineages, blobs included, are still fetchable by SHA from GitHub, and fold refs sit outside the branch view. Secrets removed by a rewrite remain public. | | M |
| C-5 | **CI host trust.** Host-local caches and shared builders written by PR jobs and read by main, and build entitlements on the host. | | M |
| C-6 | **Agentic SDLC injection.** Lane briefs and self-check lists can quote text from fork PRs and review titles, so a crafted title becomes an instruction to a coding agent. | | M |
| C-7 | **Dependency vulnerabilities and private modules.** Known-vulnerable modules, and builds that need private modules (reproducibility and exposure). | mcp-go SSRF | M |
| C-8 | **Duplicated security primitives.** Parallel transports, storage engines, locked memory and SPKI-pin copies outside their owning project mean a fix in the owner does not reach the copy. | V23, V27, V31, V33, V41 | M |
| C-9 | **FIPS posture drift.** FIPS is activated at runtime, so a non-FIPS curve or KDF can be selected silently when activation is missing. | | L |
