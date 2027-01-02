# Firstboot and System Bootstrap — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

One client verb, `qrdb init`, plus the daemon flags that shape what it does.

## `qrdb init`

Bootstrap a fresh qrdb system in one call. It delegates to the ceremony service
and creates the **barrier, the CA, the initial admin certificate and the
default role set in a single transactional ceremony**.

### PINs

Both PINs are **required**. Each comes from a no-echo terminal prompt by
default, or from its `-file` or `-stdin` flag (mutually exclusive; at most one
PIN per command on stdin). No PIN is ever taken from argv or the environment.
Without a source and without a terminal, `qrdb init` fails with
`qrdb: <PIN name> required: stdin is not a terminal; pass --<flag>-file PATH or --<flag>-stdin`.

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--so-pin-file` | string | none | file holding the Security Officer PIN (FIPS 140-3 / PCI-DSS v4 SO credential); a regular file owned by the caller, mode 0600 or stricter (on Windows: owned by the caller, SYSTEM or Administrators, with a DACL that grants access only to the owner, SYSTEM and Administrators; a NULL DACL or any other allow entry is refused, fix with `icacls FILE /inheritance:r /grant:r "%USERNAME%:R"`), one trailing newline stripped |
| `--so-pin-stdin` | bool | `false` | read the Security Officer PIN as one line from stdin |
| `--user-pin-file` | string | none | file holding the User PIN (FIPS 140-3 / PCI-DSS v4 user credential); same file rules |
| `--user-pin-stdin` | bool | `false` | read the User PIN as one line from stdin |

**The SO PIN and the User PIN are both required on every call, not an
optional pair.** This is the system barrier's dual control: `qrdb init` is the
only way a fresh node's system barrier is ever brought up, and that same call
demands both PINs, so one party holding only one PIN can never bring it up
alone. (A tenant's own barrier has no equivalent dual-control pair; see
[../barrier-seal/user.md](../barrier-seal/user.md#common-tasks).)

### Barrier and share holders

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--barrier-strategy` | string | `passphrase` | `none \| passphrase \| shamir \| pkcs11 \| tpm2 \| awskms \| gcpkms \| azurekv \| vault` |
| `--passphrase` | string | none | the system barrier's secret — **required when `--barrier-strategy=passphrase`**, rejected otherwise |
| `--shares` | int | `0` (unset) | total Shamir shares, at least 2 — required when `--barrier-strategy=shamir`, rejected otherwise. When holders are named it must equal the number of `--officers` plus `--custodians` |
| `--threshold` | int | `0` (unset) | Shamir M-of-N threshold, `2 <= threshold <= shares` — required when `--barrier-strategy=shamir`, rejected otherwise |
| `--officers` | stringArray | none | Security Officer share holder, `username=path/to/csr.pem`, repeatable; mutually exclusive with `--officers-file`. With `--barrier-strategy=shamir`, at least one holder is required through `--officers`, `--custodians` or `--officers-file` |
| `--custodians` | stringArray | none | key custodian share holder, `username=path/to/csr.pem`, repeatable; mutually exclusive with `--officers-file` |
| `--officers-file` | string | none | JSON file naming every initial share holder with the full holder shape `--officers`/`--custodians` cannot express ([../ceremony/cli.md](../ceremony/cli.md)); mutually exclusive with `--officers`/`--custodians` |
| `--policy` | string | empty (means `designated`) | factor policy of the initial share set: `designated` or `any-enrolled` |
| `--hostname` | string | none | CommonName of the server certificate the ceremony CA issues; the admin certificate always carries `CN=admin` |
| `--sans` | string | none | comma-separated additional DNS / IP SANs |

### Admin credential

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--admin-csr` | string | none | path to a PEM CSR; selects the CSR-sign admin-credential path (mutually exclusive with `--admin-cert`/`--admin-generate`) |
| `--admin-cert` | string | none | path to a PEM certificate the admin already holds; selects bring-your-own-certificate (mutually exclusive with `--admin-csr`/`--admin-generate`) |
| `--admin-cert-pool` | string | none | PEM trust-anchor bundle `--admin-cert` and `--so-cert` must chain to; only valid with `--admin-cert` or `--so-cert` (so a CSR or generated admin can still present an SO certificate), and required unless the certificate was issued by this deployment's own CA |
| `--admin-generate` | bool | `false` | selects the dev/test-only GENERATE path explicitly (mutually exclusive with `--admin-csr`/`--admin-cert`) |

Exactly one of `--admin-csr`, `--admin-cert` or `--admin-generate` is
**required** -- there is no credential-less default.
`--admin-generate` makes the server mint the admin's key pair and return the
private key in the response exactly once. `qrdb init` prints a warning on stderr
when this path is taken; it does not meet FedRAMP, HIPAA or PCI DSS.

### System Security Officer

| Flag | Type | Default | Meaning |
|---|---|---|---|
| `--so-username` | string | none | the system tenant's Security Officer, enrolled at first boot with only the `so` role and the Security Officer PIN as its PIN; needs exactly one of `--so-csr`/`--so-cert`. Optional in both postures |
| `--so-csr` | string | none | path to a PEM CSR for the system SO, signed under the system tenant; its key must not be the admin's unless, in the standard posture, the SO is the admin (mutually exclusive with `--so-cert`) |
| `--so-cert` | string | none | path to a PEM certificate the system SO already holds, naming the system tenant; verified against `--admin-cert-pool` or this deployment's own CA and refused without the client-auth profile (digital signature key usage, client authentication EKU); an `--admin-cert-pool` it chains to becomes system tenant trust anchors, loaded into runtime client trust before the SO is bound (mutually exclusive with `--so-csr`) |
| `--so-chain` | string | none | path to PEM intermediates for `--so-cert`; only valid with `--so-cert` |

The hardware strategy names (`pkcs11`, `tpm2`, `awskms`, `gcpkms`, `azurekv`,
`vault`) are accepted here, but each must have been registered into this
server's strategy registry at composition time — see [../barrier-seal/](../barrier-seal/architecture.md).

**The system SO flags are all-or-nothing**: none at all, or `--so-username`
with exactly one of `--so-csr` and `--so-cert`. `qrdb init` refuses a partial
set before it calls the server. Under strict separation the SO must be a
different principal from the admin, by username and by key; in the standard
posture `--so-username admin` names the admin as the SO, and only another SO
holding the admin's key is refused. The ceremony refuses either case with
`*ceremony.SystemSORejectedError` (400). The SO's PIN is the Security Officer PIN: the
ceremony keeps it only as its hash, and first boot commits that hash as the
SO's PIN record. On success `qrdb init` prints the SO's certificate as
`SOCertPEM`.

**The system SO is optional in both postures.** Under strict separation of
duties (`auth.separation_of_duties`, always on in FIPS 140-3 mode) role create
and the built-in role reconciles run only as a separate SO, and the system
admin can never be given the `so` role. A strict deployment that booted
without an SO starts and serves, and refuses only those SO-exclusive
operations until an SO is enrolled. Enrolment is idempotent across restarts:
once the SO is enrolled its pending record is marked consumed.

Standard mode lets the admin be named as the system SO. A server that
restarts with `auth.separation_of_duties=true` refuses to start while any
system-tenant account holds the `so` role together with system or tenant
Admin; the error names the user ID. To repair, restart with
`separation_of_duties=false`, move the `so` role to a distinct principal, then
restart strict.

### Environment variables

All Viper-bound, and equivalent to the flags. No PIN is read from the
environment: the PINs come only from a no-echo prompt, a PIN file or stdin.

| Variable | Flag |
|---|---|
| `QRDB_BARRIER_STRATEGY` | `--barrier-strategy` |
| `QRDB_PASSPHRASE` | `--passphrase` |
| `QRDB_SHARES` | `--shares` |
| `QRDB_THRESHOLD` | `--threshold` |
| `QRDB_HOSTNAME` | `--hostname` |
| `QRDB_SANS` | `--sans` |
| `QRDB_SO_USERNAME` | `--so-username` |

### Examples

```bash
# Single admin, passphrase-strategy system barrier, admin key kept local
qrdb init --so-pin-file so.pin --user-pin-file user.pin \
          --barrier-strategy passphrase --passphrase '<passphrase>' \
          --admin-csr admin.csr

# Single admin, no encryption (--passphrase omitted; rejected if given)
qrdb init --so-pin-file so.pin --user-pin-file user.pin --barrier-strategy none \
          --admin-cert admin.pem --admin-cert-pool corp-ca.pem

# M-of-N, 3 of 5, five holders named -- the barrier stays sealed
# until officers reconstruct it from their shares, so no --passphrase here
qrdb init --barrier-strategy shamir --shares 5 --threshold 3 \
          --so-pin-file so.pin --user-pin-file user.pin --admin-csr admin.csr \
          --officers alice=alice.csr --officers bob=bob.csr \
          --officers carol=carol.csr \
          --custodians dave=dave.csr --custodians erin=erin.csr

# Strict separation of duties: name the system SO beside the admin
qrdb init --so-pin-file so.pin --user-pin-file user.pin --barrier-strategy none \
          --admin-csr admin.csr --so-username secofficer --so-csr so.csr

# Passphrase from the environment, User PIN as one line on stdin
QRDB_PASSPHRASE=... qrdb init --barrier-strategy passphrase --admin-csr admin.csr \
  --so-pin-file so.pin --user-pin-stdin < user.pin
```

**A Shamir request that names no share holder fails closed** with
"M-of-N requires at least one officer". Each `--officers` or `--custodians`
entry points at a PEM-encoded PKCS#10 CSR the holder generated themselves.

### Output

On success `qrdb init` prints the ceremony state, the system's SPKI pin, the
share count and each holder certificate, then `AdminCertPEM (source=...)`
where the source is `csr`, `byoc` or `generated`, and `SOCertPEM` when a
system SO was named. With `--admin-generate` it also prints `AdminKeyPEM`
once.

## M-of-N enrollment

After an M-of-N `qrdb init` (`--barrier-strategy shamir`, `--threshold >= 2`)
the system stays in `enrolling`; officers claim their
certificates and shares through the ceremony verbs before the system becomes
`operational`. See [../ceremony/cli.md](../ceremony/cli.md).

## State machine check

**Every `qrdbd start --sm` state machine type can run first boot.** Role and user
creation commits each identity claim and its records as one guarded batch, and
every type — `pebble` (the default), `mvcc`, `memory`, `standard`,
`concurrent`, `fast`, `disk`, `highperf`, `regular` — serves guarded batches.
`qrdbd start` still confirms it on **every start**, right after leader election
and before any role or user is created, by asking the running shard for a
real no-op guarded batch. A state machine that could not answer it would stop
the start with:

```text
cli: auth bootstrap failed at "atomic role/user creation requires an --sm state machine with transaction support": kvstore: store does not support atomic conditional writes
```

No registered type does. On a follower the check cannot be asked — only the
leader proposes — so a follower defers to the leader's answer; every replica of
a shard runs the same state machine. Any other probe error after the leader
wait (a transport failure, for one) is inconclusive, and the start stops on it
rather than guess:

```text
cli: auth bootstrap failed at "guarded batch capability probe": <cause>
```

## Checking the result

```bash
qrdb ceremony status              # awaiting_init | enrolling | operational
qrdb roles list                   # the built-in roles
qrdb users list                   # the admin user
qrdb barrier status
```

## Files produced

After a successful bootstrap the data directory holds `ca.pem` (readable by
operators), the node's TLS key and certificate (`node-key.pem`,
`node-cert.pem`), the storage directory and the Raft WAL.

## Notes

- Re-running `qrdb init` on an initialized system never repeats the bootstrap.
  It is the admin-credential retry: it checks the SO PIN, is refused while the
  admin holds an unexpired certificate binding, and otherwise binds a new
  admin certificate. The command still needs both PINs and its barrier flags.
  See [user.md](user.md#troubleshooting).

## Parity

`test/integration/init_cli_test.go` drives `qrdb init` end to end over REST,
gRPC, QUIC, MCP and the Unix socket.
