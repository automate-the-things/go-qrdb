# Bootstrap Initialization

> **Status: REFERENCE** · Scope: go-qrdb · Last verified: 2026-12-23
> First-run commands for one node and for a three-node cluster, plus a pointer table to the feature folders that own each startup step.

<!--
Copyright 2026 Jeremy Hahn
Licensed under the Apache License, Version 2.0
-->

This document describes the startup and initialization sequence for a fresh go-qrdb daemon (`qrdbd`).

go-qrdb is the **single owner** of bootstrap, first-boot, ceremony, the user/identity model, and the barrier. Higher-level projects (go-xkms, go-quicbaas) drive these only through `go-qrdb/sdk/go` — never by importing `pkg/*` directly or reimplementing them.

## Default ports

| Port | Purpose | Flag |
|------|---------|------|
| 63001 | Raft bind (`--listen`, default `0.0.0.0:63001`); peers dial `--raft-address` (default `127.0.0.1:63001`) | `--listen`, `--raft-address` |
| 63002 | REST and admin HTTP | `--admin-port` |
| 63003 | gRPC | `--grpc-port` |
| 63004 | QUIC (off by default) | `--enable-quic`, `--quic-port` |
| 63005 | MCP (off by default) | `--enable-mcp`, `--mcp-port` |
| 63006 | Noise bootstrap (only when qrdbd manages TLS) | `--bootstrap-noise-port` |
| 63007 | CSR join (off by default) | `--cluster-join-listen-port` |

`--listen` is the Raft bind address, not REST. With no `--config` file and a non-`static` discovery method, `qrdbd start` picks free ports and a data directory instead. The default discovery is `static`, so the defaults above apply. The full port table is in [cluster-verification/user.md](cluster-verification/user.md#pinned-port-set).

## First run: one node

The commands below start one node on the certificates you supply and bring up its barrier. They run from an empty directory and need `openssl`.

```bash
# 1. A CA and one node certificate (ECDSA P-256).
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out ca-key.pem
openssl req -x509 -new -key ca-key.pem -subj "/CN=qrdb-example-ca" -days 30 -sha256 \
  -out ca.pem \
  -addext "basicConstraints=critical,CA:TRUE" \
  -addext "keyUsage=critical,keyCertSign,cRLSign"

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out node1-key.pem
openssl req -new -key node1-key.pem -subj "/CN=node-1" -out node1.csr
printf '%s\n' \
  'subjectAltName=IP:127.0.0.1,URI:spiffe://qrdb.cluster/node/127.0.0.1:63001' \
  'keyUsage=critical,digitalSignature' \
  'extendedKeyUsage=serverAuth,clientAuth' > node1.ext
openssl x509 -req -in node1.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -days 30 -sha256 -extfile node1.ext -out node1.pem

# 2. Start the daemon (Raft mode, a one-replica group).
qrdbd start --data-dir ./data/node1 \
  --tls-ca-file ca.pem --tls-cert-file node1.pem --tls-key-file node1-key.pem
```

Use `--mode standalone` for a node without a consensus layer; see [run-modes.md](run-modes.md).

In a second terminal, check that the node answers and has not been initialized:

```bash
curl --cacert ca.pem https://127.0.0.1:63002/v1/config/initialized
```

Then run first boot. It needs an SO PIN and a User PIN, each from a file here; `qrdb` refuses a PIN file that group or other can access. `--barrier-strategy none` stores data unencrypted and takes no passphrase; `--admin-generate` has `qrdb init` generate the bootstrap admin credential. Use `--barrier-strategy passphrase --passphrase '<passphrase>'` (the default strategy) for encryption at rest, and `--admin-csr` or `--admin-cert` to bring your own admin credential.

```bash
printf '%s' 'change-me-so-pin'   > so.pin
printf '%s' 'change-me-user-pin' > user.pin
chmod 600 so.pin user.pin

qrdb --transport rest --server https://127.0.0.1:63002 --ca-file ca.pem \
  init --so-pin-file so.pin --user-pin-file user.pin \
  --barrier-strategy none --admin-generate
```

Exactly one of `--admin-csr`, `--admin-cert` or `--admin-generate` is required. All `qrdb init` flags are in [firstboot/cli.md](firstboot/cli.md); the walkthrough is [firstboot/user.md](firstboot/user.md).

## First run: three-node cluster

A multi-node cluster needs:

- Node certificates from one shared CA, passed with `--tls-ca-file`, `--tls-cert-file` and `--tls-key-file`.
- On each certificate, a SPIFFE URI SAN `spiffe://<trust-domain>/node/<raft-address>`, where `<raft-address>` is that node's `--raft-address`. The trust domain is `--cluster-trust-domain` (default `qrdb.cluster`) and must be the same on every node. Keys are ECDSA P-256 and the certificate carries both `serverAuth` and `clientAuth`.
- `--peers` listing every member as `id=address`.
- `--member-identities` listing the **other** members as `id=spki:<hex>`. Print a node's value with `qrdbd node-identity --cert <node-cert>`.

This example runs three nodes on one host, so each node has its own Raft, REST and gRPC port and data directory. On separate hosts, keep the default ports and give each host its own address.

```bash
# CA: as in the one-node steps (ca-key.pem, ca.pem).

# One certificate per node. The SAN address must equal the node's --raft-address.
issue() { # <n> <raft-address>
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "node$1-key.pem"
  openssl req -new -key "node$1-key.pem" -subj "/CN=node-$1" -out "node$1.csr"
  printf '%s\n' \
    "subjectAltName=IP:127.0.0.1,URI:spiffe://qrdb.cluster/node/$2" \
    'keyUsage=critical,digitalSignature' \
    'extendedKeyUsage=serverAuth,clientAuth' > "node$1.ext"
  openssl x509 -req -in "node$1.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
    -days 30 -sha256 -extfile "node$1.ext" -out "node$1.pem"
}
issue 1 127.0.0.1:63001
issue 2 127.0.0.1:63011
issue 3 127.0.0.1:63021

# Each node's identity pin.
ID1=$(qrdbd node-identity --cert node1.pem)
ID2=$(qrdbd node-identity --cert node2.pem)
ID3=$(qrdbd node-identity --cert node3.pem)
PEERS="1=127.0.0.1:63001,2=127.0.0.1:63011,3=127.0.0.1:63021"

# Start the nodes, one terminal each.
qrdbd start --replica-id 1 --data-dir ./data/node1 \
  --listen 127.0.0.1:63001 --raft-address 127.0.0.1:63001 \
  --admin-port 63002 --grpc-port 63003 \
  --discovery static --peers "$PEERS" \
  --member-identities "2=$ID2,3=$ID3" \
  --tls-ca-file ca.pem --tls-cert-file node1.pem --tls-key-file node1-key.pem

qrdbd start --replica-id 2 --data-dir ./data/node2 \
  --listen 127.0.0.1:63011 --raft-address 127.0.0.1:63011 \
  --admin-port 63012 --grpc-port 63013 \
  --discovery static --peers "$PEERS" \
  --member-identities "1=$ID1,3=$ID3" \
  --tls-ca-file ca.pem --tls-cert-file node2.pem --tls-key-file node2-key.pem

qrdbd start --replica-id 3 --data-dir ./data/node3 \
  --listen 127.0.0.1:63021 --raft-address 127.0.0.1:63021 \
  --admin-port 63022 --grpc-port 63023 \
  --discovery static --peers "$PEERS" \
  --member-identities "1=$ID1,2=$ID2" \
  --tls-ca-file ca.pem --tls-cert-file node3.pem --tls-key-file node3-key.pem
```

Once the nodes elect a leader, run `qrdb init` once, against any node, as in the one-node steps (use `--server https://127.0.0.1:63002`). The result is replicated; every node leaves "awaiting admin credential" when the admin binding commits. Operating the cluster afterwards (members, drain, rebalance) is in [clustering/user.md](clustering/user.md) and [deployment-multi-node-raft.md](deployment-multi-node-raft.md).

A cluster on certificates you supply has no cluster CA to hand out, so it never binds ports 63006 or 63007. To join a new node without issuing its certificate by hand, see [clustering/user.md](clustering/user.md#adding-a-node-member-side-csr-join).

## Barrier protections (canonical)

A barrier is protected by exactly one of three core strategies:

| Protection | Credential | Notes |
|------------|-----------|-------|
| `none` | none | Identity passthrough; data stored in cleartext. Dev/test or OS-level FDE. |
| `passphrase` | admin-supplied passphrase | KDF'd (Argon2id, or PBKDF2-SHA256 in FIPS 140 mode). Supplied at `Initialize` and every `Unseal`; **never stored in config**. |
| `shamir` | M-of-N shares | Shares enrolled via the M-of-N ceremony. |

Hardware and KMS strategies are not core strategies: go-xkms provides them and registers them into qrdb's `StrategyRegistry` at composition time (`server.WithStrategyRegistry`). See [seal/README.md](seal/README.md).

### System vs per-tenant barriers

- **System barrier** holds the **system tenant** (control plane: tenant records, and the identities of every tenant that does not keep them behind its own barrier, `tenant.IAMBehindTenantBarrier`). `bootstrap.BootstrapSystem` initializes a sealed `none` or `passphrase` barrier per `SystemConfig.Strategy`, leaves one that is already unsealed as it is, and never initializes a `shamir` barrier, which is the ceremony's job.
- **Per-tenant barriers** are registered when a tenant is created with `barrier`, `volume` or `raft` isolation (`tenant.TenantService`, `seal.BarrierRegistry.RegisterBarrierTenant`). A system-managed (auto-unseal) tenant's DEK is wrapped under the system barrier and its barrier is initialized at once. A self-managed tenant's barrier is registered sealed and uninitialized: the tenant admin initializes it with `none` or `passphrase` (`bootstrap.InitializeTenantBarrier`), or with `shamir` over the tenant's enrolled share holders. The system admin holds no key for a self-managed tenant's barrier.

## Bootstrap entry points (`pkg/bootstrap`)

System admin enrollment is certificate-only: the ceremony (`ceremony.CeremonyService.Initialize`) signs the admin's CSR, adopts the admin's own certificate or generates one, and first boot binds its SPKI thumbprint to the admin (`SystemConfig.AdminCertPEM`; a composer that drives the CA itself sets `SystemConfig.AdminCSRPEM`). Tenant admin enrollment follows `TenantProvisionConfig.AdminEnrollment`: `cert` (the default) signs the admin's CSR or verifies its own certificate against the tenant's trust anchors and binds its SPKI thumbprint; `deferred` creates the admin pending, for an invitation (`pkg/invite`) that the composing host layers on top. No key is generated for a tenant admin. The control-plane (system) and data-plane (tenant) scopes are orchestrated through the `pkg/bootstrap` entry points:

- **System bootstrap** (`bootstrap.BootstrapSystem`) — system barrier + system tenant + system admin + admin-mTLS.
- **Provision tenant** (`bootstrap.ProvisionTenant`) — tenant record, tenant-scoped built-in roles, tenant admin and its credential. It initializes no tenant barrier.
- **Initialize tenant barrier** (`bootstrap.InitializeTenantBarrier`) — tenant-admin self-service: register (if needed) and initialize THIS tenant's barrier. The caller's authorization is checked at the API layer, not here.

See [identity-rbac/architecture.md](identity-rbac/architecture.md) for the user model and SPKI binding.

## Startup sequence

`qrdbd start` runs one sequence on first boot and on every restart; only the
first run initializes. The steps, in order: configuration loading, TLS
certificates, barrier initialization and unsealing (while the barrier is sealed
an API-only listener serves the seal endpoints and the data plane waits),
storage and Raft initialization, role and user bootstrap, multi-protocol
servers start. Each step belongs to a feature folder, which is the contract for it:

| Step | Owner |
|------|-------|
| Configuration, listeners and flags | [12-configuration.md](12-configuration.md), [api-server/cli.md](api-server/cli.md) |
| Barrier initialization and unsealing | [barrier-seal/architecture.md](barrier-seal/architecture.md), [seal/README.md](seal/README.md) |
| M-of-N share enrollment and claim | [ceremony/architecture.md](ceremony/architecture.md), [shamir-custody/architecture.md](shamir-custody/architecture.md) |
| First admin, built-in roles, idempotency | [firstboot/architecture.md](firstboot/architecture.md) |
| Joining an existing cluster | [clustering/architecture.md](clustering/architecture.md), [clustering/cli.md](clustering/cli.md) |

First-boot orchestration is idempotent: roles and the admin user are created
once, and a restart skips every step that already completed.
