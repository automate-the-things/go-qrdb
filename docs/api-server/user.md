# Unified API Server — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

One server, six ways to reach it. Which one you pick is a deployment and
performance question, not a capability question — the same operations are
available on all of them.

## Prerequisites

Client certificates. Every transport authenticates with mTLS; there is no
password path. You need a CA file, a client certificate and a client key.

## First steps

Start a node, then check it and store a value. This example uses the REST port
(63002). Replace the host with your own.

```bash
# 1. Start the daemon (REST and gRPC are on by default).
qrdbd start --config /etc/qrdbd/qrdbd.yaml

# 2. Health needs no credentials.
curl --cacert ca.pem https://db.example.com:63002/health

# 3. Run commands with your certificate.
qrdb --server https://db.example.com:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
     admin capabilities

qrdb --server https://db.example.com:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
     kv put hello world

qrdb --server https://db.example.com:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem \
     kv get hello
```

## Picking a transport

| Transport | Use it when |
|---|---|
| `unix` (default) | you are on the same host — no network, no TLS handshake cost |
| `rest` | you want curl, a browser, or an HTTP client library |
| `grpc` | you want a typed client and streaming |
| `quic` | you want low-latency over a lossy network |
| `mcp` | you are wiring the database into an agent toolchain |
| `embedded` | you are linking qrdb into your own Go process; the `qrdb` command refuses it |

```bash
qrdb kv get hello                                          # unix socket, default
qrdb --server https://db.example.com:63002 kv get hello    # scheme implies REST
qrdb --server grpcs://db.example.com:63003 kv get hello    # scheme implies gRPC
```

The examples leave out `--ca-file`, `--cert-file` and `--key-file` for space.
Pass them on every network transport.

A URL scheme on `--server` picks the transport, so you rarely need
`--transport` as well; when you give both, `--transport` wins. Recognised: `https://`, `grpcs://`, `quics://`,
`unix://`, `http://`, `grpc://`, `quic://`, `mcp://`. A `--server` value
without a scheme is an address for the transport in effect, which is `unix`
unless you set `--transport`.

## Default ports

| Transport | Port |
|---|---|
| Raft bind (`--listen`) | 63001 |
| REST | 63002 |
| gRPC | 63003 |
| QUIC | 63004 (UDP) |
| MCP | 63005 |
| Bootstrap Noise | 63006 |
| Unix | `/var/run/qrdbd/qrdbd.sock` |

REST and gRPC are on by default. QUIC (`--enable-quic`), MCP (`--enable-mcp`)
and Unix (`--enable-unix`) are off until enabled. The REST port also serves
HTTP/3 on UDP. MySQL (3306) and PostgreSQL (5432) listen only in binaries built
with the `qrdb_mysql` and `qrdb_pgsql` build tags. A per-database etcd listener
uses the database's `listen_addr` (no daemon default; `qrdb database create
--etcd` takes it from `--etcd-listen-addr`, default `localhost:2379`).

## Calling from a browser — gRPC-Web

A browser cannot speak native gRPC, so the REST port can also serve every gRPC
service as gRPC-Web. It is off by default; turn it on in the config file:

```yaml
protocols:
  rest: true
  grpc: true          # required: gRPC-Web is served through the gRPC server
server:
  grpc_web:
    enabled: true
    allowed_origins:            # browser origins allowed to call; empty = none
      - https://app.example.com
    allow_credentials: true     # let the browser send its client certificate
```

There is no `qrdbd start` flag for it. Point a gRPC-Web client (grpc-web,
connect-web, or any client speaking the protocol) at
`https://db.example.com:63002/grpc-web`. Select a database with the
`x-qrdb-database` header. Only POST is accepted; any other method gets 405 with
`Allow: POST`.

A gRPC-Web call is a gRPC call: it authenticates with your client certificate
and gets exactly the status code native gRPC would give the same caller. An
`allowed_origins` entry is a full origin (`https://app.example.com`, with the
port when it is not 443) or `*`; `*` cannot be combined with
`allow_credentials`, and either mistake stops the node at startup with a
configuration error naming the key.

## WebTransport sessions on an embedded node

A program that embeds a node can serve WebTransport sessions
(draft-ietf-webtrans-http3-16) on the REST port's HTTP/3 listener. Register one
handler for one path in the server options you start the node with:

```go
n, err := node.NewStandaloneNode(ctx, cfg, []sdkserver.ServerOption{
	sdkserver.WithWebTransportHandler("/wt",
		func(sess *sdkserver.WebTransportSession, caller *auth.Identity, tenantID string) {
			defer sess.CloseWithError(0, "")
			// serve the session's streams and datagrams for caller in tenantID
		}),
})
```

`CloseWithError` takes a `sdkserver.WebTransportSessionErrorCode`, and
`CancelRead`/`CancelWrite` a `sdkserver.WebTransportStreamErrorCode`; convert
a `uint32` code with `sdkserver.WebTransportSessionErrorCode(code)`. Match the
peer's application errors with `errors.As` against
`*sdkserver.WebTransportSessionError` or `*sdkserver.WebTransportStreamError`;
`ErrorCode` holds the code and `Remote` reports whether the peer sent it.

A client opens `https://db.example.com:63002/wt` over HTTP/3. The session is
authenticated exactly like a REST request, with your client certificate or
token. A caller REST would refuse gets the same status (401 when
unauthenticated, for example), and the session is never opened. A request over
HTTP/1.1 or HTTP/2, or a CONNECT with any `:protocol` other than
`webtransport-h3`, gets 400. A client that did not send `SETTINGS_WT_ENABLED`=1,
`SETTINGS_H3_DATAGRAM`=1 or the `reset_stream_at` transport parameter
(draft-ietf-webtrans-http3-16 section 3.1) has its CONNECT stream reset with
`H3_MESSAGE_ERROR`, and the session is never opened. A client that sends
`SETTINGS_H3_DATAGRAM` without `max_datagram_frame_size` has its connection
closed with `H3_SETTINGS_ERROR` instead.
A browser's `Origin` must match the host it connects to.

A client-certificate (mTLS) caller authenticates the `CONNECT` exactly as it
authenticates a REST request: the HTTP/3 listener uses the TLS settings you
give the REST port, client-certificate verification included, and the same
binding policy and authenticators run. A certificate REST would refuse (for
example, one with no enrolled account under `auth.mtls_binding_policy:
required`) gets the same status, and the session is never opened. A
certificate from a CA the listener does not trust fails the TLS handshake. The
handler's `tenantID` is always the authenticated caller's tenant: a client
`X-QRDB-Tenant` header is ignored.

Without this option the server announces no WebTransport support, and `/wt`
is an unknown path (404). A nil handler, or a path not starting with `/`, stops
the server at startup with `InvalidWebTransportHandlerError`. Deviations from
the draft are listed in
[docs/reference/README.md](../reference/README.md#the-draft-ietf-webtrans-http3-pin-and-its-deviations).

## Scoping your requests

**Your tenant comes from your certificate**, not from a flag. To act as a
different tenant, use that tenant's certificate.

**Your database is a flag**, and defaults to `system`:

```bash
qrdb --database billing kv list invoices/
```

Over REST that is the `X-QRDB-Database` header; over gRPC the
`x-qrdb-database` metadata value.

## Checking what the server can do

```bash
qrdb admin health           # works without credentials
qrdb admin capabilities     # what is actually compiled in and enabled
qrdb admin status
```

`admin capabilities` is the answer to almost every "why is this command
missing" question — it reports build tags intersected with run mode intersected
with configuration, plus the mode itself.

## Reaching it without credentials

A few routes work with no credential, by design, so a client can get started:

```bash
curl --cacert ca.pem https://db.example.com:63002/health
curl --cacert ca.pem https://db.example.com:63002/v1/config/initialized
curl --cacert ca.pem https://db.example.com:63002/v1/ca/bootstrap     # only if configured
```

So do redeeming an invitation (`POST /invitations/redeem`) and registering an
account (`POST /v1/registrations`, refused unless the tenant's registration mode
is open); both carry their own proof in the request. Where configured, so do the cluster join routes and the bundled web
UI's static page. [api.md](api.md#unauthenticated-routes--the-complete-list)
has the whole list. Everything else needs a certificate. The cluster key routes
(`/v1/cluster/nodekey`, `/v1/cluster/keydelivery`) take no user credential and
run their own checks. They exist only when the node can receive cluster keys.
`/v1/cluster/nodekey` serves joining nodes.
`/v1/cluster/keydelivery` answers 401 unless the TLS connection carries a node
certificate issued by the cluster CA, then applies the placement check.

`qrdb admin health` works with no certificate and no token on every transport
— REST, gRPC, QUIC, MCP and Unix — and prints the node's status. Any other
command without a credential connects and then fails with an
unauthenticated refusal (`401` over REST, `Unauthenticated` elsewhere). Where
the deployment declares an `admin:health` rate-limit policy, Health is charged
against it per client address before it is served, so a probe loop is refused
past its budget.

Over MCP, an anonymous caller can `initialize`, list the public tools and call
them, and nothing else: `qrdb_health` and `qrdb_register`, plus any the deployment's
embedder declared — typically liveness, readiness and a login ceremony. Once
authenticated, `tools/list` shows the tools your grants let you call, not the
whole surface.

## Binding the caller on the embedded transport

A network transport learns who is calling from the connection. The embedded
transport has no connection: whatever identity is on the `context.Context`
your code passes is the caller. A program that serves its own users through an
embedded node — a desktop application, a service that fronts qrdb with its own
login — installs a **context binder** so that no call reaches qrdb without one.

```go
n, err := node.NewStandaloneNode(ctx, cfg, nil,
	node.WithContextBinder(func(ctx context.Context) (context.Context, error) {
		id, err := sessions.Identity(ctx) // your application's own session lookup
		if err != nil {
			return ctx, err // the call fails with this error; nothing runs
		}
		return auth.WithIdentity(ctx, id), nil
	}),
)
```

The binder runs once before every call through `Node.Client()`: every KV,
SQL, barrier, ceremony, credential, IAM and admin request, and every watch
stream. It runs before authorization, so the identity it binds is the one the
permission check and the operation see. When it returns an error, the call
fails with that same error (`errors.Is` matches it) and nothing is executed.

- It binds only the client `Node.Client()` returns. The node's own internal
  calls, and the services `Node.Services()` returns, are not behind it.
- A binder that returns a `nil` context fails the call with
  `*embedded.NilBoundContextError`, which names the operation.
- `node.WithContextBinder(nil)` fails node construction with
  `*embedded.NilContextBinderError`. Leave the option out to install no
  binder; then the context you pass is used as it is.

A program that builds the transport itself passes `embedded.WithContextBinder`
to `embedded.New`, with the same behaviour.

## Metrics

```bash
curl --cert client.pem --key client-key.pem --cacert ca.pem \
     https://db.example.com:63002/metrics
```

Prometheus format. Authenticated, but no specific permission. Every server
serves it — `qrdbd` and a node embedded through the Go SDK alike — unless the
embedder passed `server.WithGatherer(nil)` to leave it off.

A scrape carries the Go runtime and process series, qrdb's own `qrdb_*` series,
and go-quicraft's `quicraft_*` series for the Raft groups this process hosts.
The `quicraft_*` series are the process's aggregate over every Raft host in it;
the per-shard ones carry a `shard_id` label.

### Disk sync latency

Two histograms answer "are my disks keeping up":

| Metric | What one sample is |
|---|---|
| `quicraft_logdb_fsync_latency_seconds` | one fsync of the Raft write-ahead log |
| `qrdb_storage_sync_duration_seconds{backend}` | one durable sync by a storage backend: a pebble write committed with sync (`backend="pebble"`), or one file or directory fsync (`backend="file"`) |

A pebble database opened without per-write sync (the default for a standalone
pebble database) records nothing under `pebble`: none of its writes is a sync.

The other go-quicraft series:

- Raft: `quicraft_raft_proposals_dropped_total{shard_id}`,
  `quicraft_raft_elections_total{shard_id}`, `quicraft_raft_commit_batch_size`,
  `quicraft_raft_proposal_latency_seconds`, `quicraft_raft_commit_latency_seconds`,
  `quicraft_raft_apply_latency_seconds`, `quicraft_raft_read_index_latency_seconds`,
  `quicraft_raft_proposal_batch_size`, `quicraft_raft_snapshots_total`,
  `quicraft_raft_piggyback_commits_total`, `quicraft_metrics_per_shard_enabled`;
- log storage: `quicraft_logdb_write_latency_seconds`,
  `quicraft_logdb_compaction_latency_seconds`, `quicraft_logdb_write_bytes_total`,
  `quicraft_logdb_memory_bytes` (log entry bytes held in memory; when one process
  runs several Raft hosts, it reads the first host only);
- transport: `quicraft_transport_send_latency_seconds`,
  `quicraft_transport_messages_sent_total`, `quicraft_transport_messages_received_total`
  (and their `_detailed_total` forms), `quicraft_transport_messages_dropped_total`,
  `quicraft_transport_snapshots_sent_total`, `quicraft_transport_snapshots_received_total`,
  `quicraft_transport_snapshots_rejected_total` and the snapshot byte counters;
- security: `quicraft_security_unauthorized_messages_dropped_total`,
  `quicraft_security_unauthorized_snapshots_dropped_total`.

`quicraft_raft_elections_total{shard_id}` counts the campaigns this node
launched for that shard, one per round of vote requests it sent. A
single-replica shard elects itself without sending any, so on a one-node
deployment the counter stays at zero.

### Slow-sync warning

A sync slower than one second logs one warning per sync, at `WARN`, whatever
the scrape interval:

```text
level=WARN msg="slow storage sync" backend=file database=orders dir=<install-dir>/data/orders took=1.42s threshold=1s
level=WARN msg="slow raft WAL fsync" wal_dir=<install-dir>/data/wal took=1.18s threshold=1s
```

`took` is the sync's duration and `threshold` the limit it crossed; `backend`,
`database` and `dir` name the storage, `wal_dir` the write-ahead log.

The threshold is `observability.slow_sync_threshold`, a Go duration. It
defaults to one second, which is etcd's slow-fdatasync threshold. It must be
greater than zero and at most one minute: `0`, a negative value or anything
above `1m` stops the node at startup with a configuration error naming the
key. It is an observation threshold for the stall signal only, NOT a
durability knob: quicraft keeps per-entry fsync with no tunable. Lowering it
makes the warning more sensitive and changes nothing about how data is
written. It covers the Raft write-ahead log and every storage backend, on
`qrdbd` and on a node embedded through the Go SDK.

```yaml
observability:
  slow_sync_threshold: 1s
```

`QRDB_OBSERVABILITY_SLOW_SYNC_THRESHOLD=250ms` overrides the file.

A steady stream of these warnings means the disk under that directory cannot
keep up with the write rate; the histograms above show by how much.

## Extending the server

Higher layers add capabilities as **modules** registered into this same server,
rather than running a second one. That is Go code at composition time, not
configuration — see the [module author guide](modules.md). The property worth knowing
as an operator: a module can establish *who* a caller is, but the host still
decides *what they may do*, and roles always come from the store rather than
from any token a module accepts.

A module can also observe connections on every listener (`ConnObserver`), which
is how a composing host's own active-connection metrics count the connections
this server accepts for it. qrdb itself exports no such gauge.

## Troubleshooting

**A command exists in the help but returns 501 or "unimplemented".** Either the
capability needs raft mode and the server is standalone, or it needs a build tag
the binary lacks. `qrdb admin capabilities` distinguishes them.

**A route 404s that you are sure exists.** Some routes are registered
conditionally — `/v1/ca/bootstrap` only when exactly one CA bundle source
(the cluster CA or a host bundle) is configured,
`/metrics` unless the embedder turned it off. An unregistered route is a 404,
not a 501.
`/v1/barrier/enable-encryption` is *not* one of these: it is always
registered, and refuses with a 501 (not a 404) when no encryption migrator is
configured for the deployment (standalone mode) — see
[../barrier-seal/api.md](../barrier-seal/api.md).

**The server refused to start with an authorization assertion.** A route, RPC or
tool has no permission declaration. This is the default-deny assertion doing its
job: the failure is at boot instead of an open endpoint in production.

**The MCP server refused to start naming a public tool.** A module declared a
tool public that reaches data (`PublicMCPToolRefusedError`), or named a tool
no module registered (`UnknownPublicToolError`). Only tools that reach no data
may be public; drop the name from the module's declaration.

**The server refused to start naming a route and two owners.** Two
registrations claim the same REST route — two modules, or a module and a
built-in endpoint. Nothing is allowed to take over another's route silently, so
it stops at construction. Parameter names do not distinguish routes:
`/devices/{id}` and `/devices/{deviceID}` collide. Move the module's routes
under its own path prefix. If the message says a route was registered
"directly on the router", the module bypassed `Handle`/`HandlePublic`/`HandleOptional`;
register it through those. If it names `Mount`, `Route`, `NotFound`, `MethodNotAllowed` or
`Use`, the module called a router method that would serve requests outside any
registration; register a subtree as `Handle(method, "/prefix/*", perm, h)`
instead.

**Everything returns 503.** The barrier is sealed, the node is draining, or this
node is not the leader and no resolver is configured. `qrdb barrier status` and
`qrdb admin status` tell you which. A `SEAL_STATE_UNCONFIRMED` code means the
barrier is not sealed: this node cannot read the cluster seal records — the
system shard has no leader, for example — and the call succeeds on retry once
it can.

**Every gRPC-Web call answers `Unimplemented` / HTTP 404.** gRPC-Web is not
enabled on that node: set `server.grpc_web.enabled: true`. A browser call that
fails before reaching the node with a CORS error means its origin is not in
`allowed_origins`.

**The same call behaves differently on two transports.** It should not — that is
the property this feature exists to guarantee, and the parity suite exists to
check. Report it as a defect rather than working around it.
