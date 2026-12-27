# Trust Bootstrap — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Command group: `qrdb bootstrap` — trust bootstrap for a **fresh client**
establishing CA trust to a remote node.

> **Every mode in this group fails.** Each returns a typed
> `PendingBootstrapBackendError`. The implementation is go-xkms's; qrdb exposes
> the command shape only.

**Distinct from `qrdb init`**, which is server-side first touch — see
[../firstboot/cli.md](../firstboot/cli.md) — and from the `qrdbd`
`--bootstrap-*` flags, which a node uses to join a cluster — see
[../clustering/cli.md](../clustering/cli.md#trust-anchor-fetch).

## The modes

| Verb | Mechanism it names |
|---|---|
| `qrdb bootstrap auto` | pick the strongest available trust mode automatically |
| `qrdb bootstrap dane` | DANE TLSA pinning (RFC 6698) |
| `qrdb bootstrap noise` | Noise NK out-of-band trust handshake |
| `qrdb bootstrap spki` | SPKI SHA-256 pin |
| `qrdb bootstrap direct` | direct CA bundle copy (operator-supplied trust root) |

**None of them has a flag of its own**; only the global flags apply. Any other
flag is refused as unknown. Each accepts arbitrary positional arguments and
ignores them.

```bash
qrdb bootstrap auto
qrdb bootstrap spki
```

Each verb writes this line to stderr and exits `1`:

```text
bootstrap <mode> is owned by xkms; invoke via xkmsctl bootstrap <mode> or platformctl bootstrap <mode>
```

Like most `qrdb` commands, these verbs connect to the server first. If no server
is reachable on the selected transport, the connection error is printed instead
of the line above, and the exit code is still `1`.

## What works

A public endpoint serves the CA bootstrap certificate to a client with no
credentials:

```bash
curl -k https://db.example.com:63002/v1/ca/bootstrap -o ca-bootstrap.pem
```

The connection is not verified, so check the file before you use it; see
[user.md](user.md#getting-a-bundle). The route exists only when the server has a
bootstrap source; otherwise it is a 404. A server that is sealed or awaiting its
admin credential answers 503.

Use the verified bundle as `--ca-file` on ordinary commands:

```bash
qrdb --server https://db.example.com:63002 --ca-file ca-bootstrap.pem \
     --cert-file client.pem --key-file client-key.pem barrier status
```

You can also ask a server whether it has been initialized before you have any
credentials. It answers 503 in the same two states:

```bash
curl -k https://db.example.com:63002/v1/config/initialized
```

## Parity

`test/integration/bootstrap_cli_test.go` runs all five verbs over REST, gRPC,
QUIC, MCP and Unix and asserts the pending-backend error on each. It also
asserts that positional arguments are accepted and that an unregistered flag is
refused.
