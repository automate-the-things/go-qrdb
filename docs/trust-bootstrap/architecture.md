# Trust Bootstrap — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

> **Command shape only in this repository.** `qrdb bootstrap` exposes the
> command surface; **every mode returns `PendingBootstrapBackendError`.** The
> implementation is go-xkms's. See [cli.md](cli.md).

## Problem

A fresh client has no CA bundle. Fetching one over the connection you have not
yet authenticated is circular: whatever answers can hand you its own root and
you have no way to tell. Every solution gets one piece of trusted information
out of band, and the modes differ in *which* out-of-band channel they use.

## Shape chosen

Five named modes:

| Mode | Out-of-band channel | What it pins |
|---|---|---|
| `dane` | DNSSEC-validated DNS | a TLSA record (RFC 6698) |
| `noise` | a Noise NK handshake against the server's pre-shared static key | the server's static key |
| `spki` | an operator-conveyed hash | the SHA-256 of the server's SPKI |
| `direct` | operator file copy | the CA bundle itself |
| `auto` | — | picks the strongest of the above that is available |

The table is what each name means. None of it runs in `qrdb`.

### Alternatives rejected

- **Fetching the CA bundle over plain TLS and trusting it.** That is
  trust-on-first-use with no verification at all, which these modes exist to
  avoid.
- **A single mandatory mode.** DANE needs DNSSEC, Noise needs a distributed
  static key, SPKI needs a conveyed hash, and `direct` needs a file. Different
  deployments can supply different things.
- **Implementing the client modes in qrdb.** Client trust bootstrap belongs to
  go-xkms. qrdb exposes only the command shape, so the command surface is the
  same across the stack's binaries.

## Not to be confused with

- **`qrdb init`** — server-side first touch: barrier, CA, admin, roles. See
  [../firstboot/](../firstboot/). Trust bootstrap is the *client* side,
  establishing trust to a remote node.
- **Node enrollment** — a `qrdbd` node joining a cluster fetches the cluster
  CA certificate by Noise, P-256, SPKI, DANE or direct HTTPS, through its
  `--bootstrap-*` flags. That is implemented here, in `pkg/clusterenroll`, and
  is separate from the `qrdb bootstrap` verbs. See
  [../clustering/cli.md](../clustering/cli.md#trust-anchor-fetch).
- **Cluster discovery** — finding Raft peers. See
  [../clustering/](../clustering/architecture.md).

## Component boundaries

| Piece | Package | Owner |
|---|---|---|
| `qrdb bootstrap` command shape | `cmd/qrdb/bootstrap.go` | go-qrdb — **shape only** |
| `auto` / `dane` / `noise` / `spki` / `direct` client implementations | — | **go-xkms** |
| `GET /v1/ca/bootstrap`, the route a client fetches the certificate from | `pkg/api/rest`, configured through `pkg/server` | go-qrdb |

The route is registered only when exactly one source is configured: qrdb's
cluster CA (`WithCABootstrap`), or a bundle the embedding host supplies through
`WithBootstrapCABundle`. Configuring both is a startup error. `qrdbd` configures
the cluster CA on every node that holds a self-issued one.

## Trust boundaries

- **Every mode's security rests on its out-of-band channel.** DANE is only as
  good as the DNSSEC chain; SPKI only as good as how the hash reached the
  client; `direct` only as good as the file copy.
- **`GET /v1/ca/bootstrap` is unauthenticated by necessity** — a client in the
  bootstrap window has no credentials.
- **Because it is unauthenticated, it serves certificates only.** No CA
  private key is ever served, by this route or by a node's Noise listener.
- **The server does not vouch for the bundle.** A client that fetches it over an
  unverified connection must check it against something it received by another
  channel.

## What this feature deliberately does not do

- **It does not implement any of the client modes.** In this repository they
  are command shapes returning a typed pending error.
- **No server-side trust decisions.** Trust bootstrap is a client-side act.
