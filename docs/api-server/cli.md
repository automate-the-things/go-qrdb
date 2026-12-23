# Unified API Server — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

**No `qrdb` verb group.** The unified server is hosting infrastructure: it is
configured on the daemon and observed through `admin`, not driven by a client
verb of its own.

## Starting it — `qrdbd`

Each transport has its own enable flag and port. REST and gRPC are on by
default. QUIC, MCP and Unix are off until you enable them. Representative
flags:

```bash
qrdbd start \
  --config /etc/qrdbd/qrdbd.yaml \
  --listen 0.0.0.0:63001 \
  --admin-port 63002 \
  --grpc-port 63003 \
  --enable-quic --quic-port 63004 \
  --enable-unix --unix-socket-path /var/run/qrdbd/qrdbd.sock \
  --enable-mcp --mcp-port 63005 --mcp-endpoint /mcp
```

| Flag | Default | Meaning |
|---|---|---|
| `--listen` | `0.0.0.0:63001` | Raft bind address |
| `--admin-port` | `63002` | REST port (also serves HTTP/3 on UDP and gRPC-Web) |
| `--grpc-port` | `63003` | gRPC port |
| `--quic-port` | `63004` | QUIC port, used with `--enable-quic` |
| `--mcp-port` | `63005` | MCP port, used with `--enable-mcp` |
| `--mcp-endpoint` | `/mcp` | MCP path |
| `--bootstrap-noise-port` | `63006` | Bootstrap Noise listener |
| `--unix-socket-path` | `/var/run/qrdbd/qrdbd.sock` | Unix socket, used with `--enable-unix` |
| `--enable-rest`, `--enable-grpc` | `true` | REST and gRPC listeners |
| `--enable-quic`, `--enable-unix`, `--enable-mcp` | `false` | Off until set |
| `--enable-http3` | on | HTTP/3 on the REST port (config key `protocols.http3`) |
| `--mode` | `raft` | `raft` or `standalone` |
| `--config` | none | Configuration file |
| `--tls-ca-file`, `--tls-cert-file`, `--tls-key-file`, `--tls-client-auth` | none | Server TLS |

The MySQL and PostgreSQL listeners (`--enable-mysql` with `--mysql-port`, default
3306; `--enable-pgsql` with `--pgsql-port`, default 5432) exist only in
binaries built with the `qrdb_mysql` and `qrdb_pgsql` build tags.

The per-database etcd listener is configured on the database, not here — see
[../etcd-compatibility/cli.md](../etcd-compatibility/cli.md).

gRPC-Web has no flag: it is the `server.grpc_web` block of the configuration
file `qrdbd start --config` reads, served on the REST listener under
`/grpc-web/` — see [user.md](user.md#calling-from-a-browser--grpc-web). It is a
browser transport; `qrdb` never uses it, so it is not a `--transport` value.

## Selecting a transport as a client

Every `qrdb` verb takes the root persistent flags:

| Flag | Values | Default |
|---|---|---|
| `--transport` | `rest \| grpc \| quic \| mcp \| unix \| embedded` | `unix` |
| `--server` | address; a URL scheme picks the transport when `--transport` is not set | auto-detect |
| `--ca-file`, `--cert-file`, `--key-file` | client TLS files (mTLS) | none |
| `--database` | database to act on | empty, which the server treats as `system` |
| `--output` | `table \| json \| yaml` | `table` |
| `--timeout` | request timeout | `10s` |

Recognised schemes: `https://`, `grpcs://`, `quics://`, `unix://`, `http://`,
`grpc://`, `quic://`, `mcp://`. An explicit `--transport` wins over the scheme.
A `--server` with no scheme means gRPC.

With neither flag, `qrdb` uses the Unix socket if the file exists. Otherwise it
connects over gRPC to `localhost:63003`.

```bash
qrdb --transport grpc --server grpcs://db.example.com:63003 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem kv get hello
qrdb --server https://db.example.com:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem kv get hello   # scheme implies REST
qrdb kv get hello                                     # default: local unix socket
```

`embedded` is for Go programs that link a node. The `qrdb` binary refuses it
with an error.

## Observing it

```bash
qrdb admin health           # public on every transport — works without credentials
qrdb admin status
qrdb admin capabilities     # effective feature set: build tags x mode x config
curl --cacert ca.pem --cert client.pem --key client-key.pem \
     https://db.example.com:63002/metrics    # Prometheus, authenticated
```

`admin capabilities` is the first thing to check when a capability appears
missing — see [../run-modes/cli.md](../run-modes/cli.md).

## Adding a capability module

There is no CLI for this. Modules are Go code registered at composition:

```go
import sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"

node, err := node.NewStandaloneNode(ctx, cfg, []sdkserver.ServerOption{
	sdkserver.WithModule(myModule),
	sdkserver.WithStrategyRegistry(reg),
	sdkserver.WithPINBackend(backend),
	sdkserver.WithCeremonyCA(ca),
})
```

See [engineering.md](engineering.md).
