# go-qrdb threat model

go-qrdb is a multi-tenant database: KV with MVCC, SQL, vector and time-series. It is also the platform's:

- **barrier authority:** the only component that seals and unseals the data-encryption root;
- **single authorisation point:** the role-based policy decision point for every platform product;
- **identity store:** users, certificate binding, authentication factors and first boot.

This threat model is built from the product design. It covers the product as an operator deploys it and as its tenants and users use it. A control marked **planned** is part of the design; do not rely on it until the release notes for your version say it is available.

## Security properties the product provides

- **Barrier and sealing.** All data is encrypted at rest, under a system barrier and per-tenant barriers. The root key is never stored in the clear. The database starts sealed and serves nothing until it is unsealed by one of:
  - a Shamir quorum;
  - a passphrase;
  - a hardware strategy from go-xkms (TPM 2.0, PKCS#11, cloud KMS).
- **Shamir unseal ceremony.**
  - A random unseal key wraps the root key and is split into shares.
  - Each share is delivered by HPKE to an enrolled custodian's key and can be claimed once, against a signed nonce.
  - A rekey revokes every outstanding share.
- **Tenant isolation, chosen per tenant.** Four modes, from weakest to strongest:
  - **prefix:** logical separation under the shared system barrier;
  - **barrier:** the tenant's own keys;
  - **volume:** the tenant's own storage;
  - **raft:** the tenant's own consensus group.
- **The single authorisation point.** One policy decision point decides every request on every transport.
  - Six canonical roles: `so`, `admin`, `operator`, `user`, `auditor` and `custodian`.
  - Separation of duties is enforced in separation-of-duties and FIPS profiles.
- **Certificate-bound identity.** User records are bound to certificate SPKI thumbprints, and authentication factors are held in a factor registry.
- **Safe invitations.** Invitation tokens are 32 random bytes, stored only as a SHA-256 hash, single-use and time-limited.
- **Audit.** Decisions are recorded in a chained, tamper-evident event log.
- **Online encryption migration.** An existing tenant can be moved to encryption without downtime, behind a journal and a generation guard.

## Scope

### Deployment models

- Embedded in an application process.
- A standalone server reached over gRPC, REST, QUIC, a Unix socket or MCP.
- A cluster replicated with go-quicraft.
- Backup and replication to object storage through go-objstore.

### Assets

| Asset | Notes |
|---|---|
| System and tenant root keys | They decrypt all data. |
| The unseal key and its Shamir shares | Together they unlock the root key. |
| Tenant data, in every engine | KV, SQL, vector and time-series. |
| Roles, role bindings and permissions | They decide every access decision on the platform. |
| User records, certificate bindings and factor enrolments | The authentication anchors for every product above. |
| Invitation tokens | Bootstrap before authentication. |
| The reserved system keyspace | Internal records, including migration state. |
| The chained audit log | Non-repudiation for every decision. |

### Actors

- **Legitimate:**
  - the system operator, who holds the unseal authority;
  - tenant administrators and users;
  - custodians and auditors;
  - other platform services that call the SDK.
- **Adversaries:**
  - a malicious tenant user or administrator;
  - another tenant;
  - a compromised platform service that holds service credentials;
  - a thief of a disk or a backup;
  - a rogue custodian, or custodians colluding;
  - a network attacker on any transport.

### Trust boundaries

1. **Clients to the server** over gRPC, REST, QUIC, Unix or MCP. Embedded use has no network boundary.
2. **Tenant to tenant** inside one deployment, governed by the isolation mode.
3. **Process to storage and to backup targets.**
4. **Custodians to the unseal ceremony:** HPKE envelopes and signed-nonce claims.
5. **The database to the hardware strategies** composed in from go-xkms.

### Entry points

- Every transport listener.
- First-boot administrator enrolment.
- Invitation redemption.
- The ceremony and share-claim operations.
- Seal and unseal.
- MVCC restore and backup restore.
- Replay of the migration journal at start.

## Threats

| ID | STRIDE | Threat | How the product mitigates it | Residual risk | What the operator must do |
|---|---|---|---|---|---|
| T1 | Elevation of privilege | A request reaches data or an administrative operation through a transport that does not enforce policy. | **The single authorisation point:** every transport asks the same policy decision point. A capability that a transport does not offer fails loudly rather than degrading. **Planned:** every capability on every transport, with a missing capability always failing closed. | Some administrative capabilities are offered on fewer transports than others. | Treat an unavailable capability as a denial in client integrations. Expose administrative transports only to administrators. |
| T2 | Information disclosure | One tenant reads another tenant's data in prefix mode. | The tenant prefix is applied on the server, from the authenticated identity, never taken from the caller. The stronger isolation modes add separate keys, storage or consensus. | Prefix mode is logical separation under a shared barrier. | Use barrier mode or stronger for tenants with different trust levels. Restrict the allowed isolation modes per tenant through entitlements. |
| T3 | Information disclosure, Tampering | Records in the reserved system keyspace are read or written by a tenant. | The reserved keyspace is excluded from list and scan, and MVCC restore refuses it. **Planned:** a write ACL that only service principals pass. | The reserved keyspace is a namespace control, not a separate encryption domain. | Grant restore and bulk-scan rights only to trusted roles. |
| T4 | Elevation of privilege | Wildcard permissions (`*:*`, `resource:*`, `*:action`) grant more than intended. | Exact-match scopes at every enforcement point. Under separation of duties, `so` is denied data crypto. **Planned:** that deny is evaluated against wildcard grants. | A broad wildcard grant reaches everything it names. | Avoid `*:*` grants, review role bindings regularly, and enable the separation-of-duties profile. |
| T5 | Spoofing | Someone takes the administrator role during first boot. | System-level enrolment accepts certificates only. **Planned:** first boot bound to platform attestation or to a one-time token. | Anyone who holds a certificate from the configured administrator pool during the first-boot window can enrol. | Run first boot on an isolated network. Limit the administrator certificate pool to a dedicated CA. Complete first boot immediately after start. |
| T6 | Spoofing | An invitation token is stolen or replayed. | 32 random bytes, stored only as a SHA-256 hash, single-use, time-limited, held per tenant. **Planned:** rate and size limits on routes reached before authentication. | A token intercepted before it is used works once. | Use short lifetimes and deliver invitations over a trusted channel. |
| T7 | Spoofing | A public key is enrolled for a user who does not hold the private key. | Only an administrator can enrol a public key. **Planned:** a challenge signature at first use. | The enrolment rests on the administrator's verification. | Verify the key out of band before enrolling it. |
| T8 | Tampering, Information disclosure | Writes in flight while the database is sealing land unencrypted or under the wrong epoch. | Sealing stops service. **Planned:** writes that arrive during a seal are refused, or are completed under the current epoch. | — | Stop writes before sealing. |
| T9 | Tampering, Information disclosure | An enable-encryption migration is left half-done, or its intent is replayed. | A journal and a generation guard. The unlock credential travels in HPKE envelopes. **Planned:** old plaintext files are securely removed after the swap. | Plaintext data from before the migration may remain on media. | Enable encryption before loading sensitive data. Run any migration on encrypted volumes, and take no plaintext backups during it. |
| T10 | Spoofing, Elevation of privilege | Custodians collude below the threshold, a share is claimed twice, or a share is delivered to the wrong holder. | Threshold reconstruction; HPKE delivery to the enrolled custodian key; claim-once against a signed nonce; a rekey revokes every share; shares held in guarded memory. | The custodians' enrolled keys are the anchor of the scheme. | **Key ceremony:** custodians are separate people; their keys are on hardware (for example go-xkey); the threshold is at least two; rehearse a rekey. |
| T11 | Information disclosure | Offline guessing against the passphrase strategy. | Argon2id; PBKDF2 under FIPS. The passphrase is never stored in configuration. | A weak passphrase can be guessed offline from a stolen disk. | Prefer the Shamir or hardware strategy. If you use a passphrase, make it long and never pass it through an environment variable. |
| T12 | Information disclosure | Protection mode `none` reaches production. | `none` exists for development. The barrier modes allowed per tenant are set through entitlements. **Planned:** non-development builds refuse `none`, and the barrier mode is logged at start. | — | Never configure `none` outside development. |
| T13 | Tampering, Information disclosure | Backup or replication writes to, or reads from, an unintended target. | Replication and backup run through go-objstore. **Planned:** targets come only from an allowlist the operator registers, never from names a client sends. | — | Expose replication listeners only on the backup network, to authenticated peers. Encrypt the backup storage. |
| T14 | Information disclosure | A raft-mode tenant's data is visible to cluster peers. | Mutual TLS between nodes, and per-node keys at rest. | Every cluster member can read the data it replicates. | Admit only attested nodes. Use a dedicated CA for cluster nodes (see go-quicraft). |
| T15 | Spoofing | A mistyped secret reference is taken as a literal secret. | A secret-resolver interface with a fail-closed mode. **Planned:** fail-closed by default in server builds. | — | Enable fail-closed resolution, and always use scheme references such as `kms://`. |
| T16 | Repudiation | A local administrator truncates or rewrites the audit log. | A chained event log, so tampering is evident. **Planned:** the chain head is anchored outside the node, through a co-signed transparency log. | Until the head is anchored, a local administrator can rebuild the chain. | Ship audit events to an external store. |
| T17 | Denial of service | Routes reached before authentication (invitations, first boot) are flooded. | **Planned:** rate and size limits. | — | Put a rate-limiting proxy in front of public listeners. |

## Out of scope

- Consensus internals (go-quicraft).
- Hardware strategies and key custody (go-xkms).
- Token minting and identity federation (go-quicbaas).
- Security of the host operating system and physical security.
- The build and release process of the product.
