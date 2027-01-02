# Unified API Server — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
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
  --enable-mcp --mcp-port 63005 --mcp-endpoint /mcp \
  --enable-mysql --mysql-port 3306 \
  --enable-pgsql --pgsql-port 5432
```

| Flag | Default | Listener |
|---|---|---|
| `--host` | `0.0.0.0` | bind host of every API listener |
| `--listen` | `0.0.0.0:63001` | Raft bind address |
| `--enable-rest` | `true` | REST, on `--admin-port` |
| `--admin-port` | `63002` | |
| `--enable-http3` | on | REST over HTTP/3 on the admin port (UDP), advertised with `Alt-Svc` |
| `--enable-grpc` | `true` | gRPC, on `--grpc-port` |
| `--grpc-port` | `63003` | |
| `--enable-quic` | `false` | native QUIC, on `--quic-port` |
| `--quic-port` | `63004` | |
| `--enable-unix` | `false` | gRPC over the socket at `--unix-socket-path` |
| `--unix-socket-path` | `/var/run/qrdbd/qrdbd.sock` | |
| `--enable-mcp` | `false` | MCP, on `--mcp-port` at `--mcp-endpoint` |
| `--mcp-port` | `63005` | |
| `--mcp-endpoint` | `/mcp` | |
| `--bootstrap-noise-port` | `63006` | bootstrap Noise listener |
| `--enable-mysql` | `false` | MySQL wire protocol, on `--mysql-port` |
| `--mysql-port` | `3306` | |
| `--enable-pgsql` | `false` | PostgreSQL wire protocol, on `--pgsql-port` |
| `--pgsql-port` | `5432` | |

The MySQL and PostgreSQL flags exist only in a binary built with the
`qrdb_mysql` and `qrdb_pgsql` build tags.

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
| `--server` | address; a URL scheme picks the transport **when `--transport` is not given** | the local socket for `unix`, `localhost:63003` for `grpc`, `localhost:63004` for `quic` |
| `--ca-file` | CA certificate PEM that verifies the server | none |
| `--cert-file`, `--key-file` | client certificate and key PEM | none |
| `--output` | `table \| json \| yaml` | `table` |
| `--timeout` | request timeout, a Go duration | `10s` |
| `--database` | database the data-plane commands act on | the server's default database |
| `--log-level` | `trace \| debug \| info \| warn \| error` | `info` |
| `--log-file` | file the client log is written to | standard output |

`rest` and `mcp` have no useful default address: give `--server`. A `--server`
value without a scheme is an address for the transport in effect, so pass
`--transport` with it.

Recognised schemes: `https://`, `grpcs://`, `quics://`, `unix://`, `http://`,
`grpc://`, `quic://`, `mcp://`. An explicit `--transport` wins over the scheme.
`--transport` defaults to `unix`, so a `--server` with no scheme and no
`--transport` is read as a Unix socket path.

With neither flag, `qrdb` connects to the Unix socket
`/var/run/qrdbd/qrdbd.sock`.

```bash
qrdb --server grpcs://db.example.com:63003 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem kv get hello
qrdb --server https://db.example.com:63002 \
     --ca-file ca.pem --cert-file client.pem --key-file client-key.pem kv get hello   # scheme implies REST
qrdb kv get hello                                     # default: local unix socket
```

`embedded` is recognised but always refused: the `qrdb` command does not link a
server in-process, and answers `EmbeddedTransportUnavailableError`. The
in-process transport is a Go API — see
[user.md](user.md#binding-the-caller-on-the-embedded-transport).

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

See the [module author guide](modules.md) and [engineering.md](engineering.md).
