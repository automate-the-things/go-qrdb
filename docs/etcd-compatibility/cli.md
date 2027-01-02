# etcd Compatibility — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

etcd compatibility has **no `qrdb etcd` command group.** It is a per-database
protocol, so it is configured through the `qrdb database` verbs — see
[../databases/cli.md](../databases/cli.md) for that group in full. The verbs
that matter here:

```bash
# Create a database with etcd protocol enabled
qrdb database create k8s --etcd --etcd-listen-addr :2379

# Enable etcd on an existing database
qrdb database update-etcd k8s --enabled --listen-addr :2379

# Disable etcd on a database
qrdb database update-etcd k8s --disabled
```

`database create <name>` flags (none is required):

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--etcd` | bool | `false` | Enable etcd protocol on database creation |
| `--etcd-listen-addr` | string | `localhost:2379` | etcd gRPC listen address (loopback by default; set `:2379` or a routable address for remote clients) |
| `--etcd-advertise-urls` | string list | (none) | Advertised client URLs, recorded with the database; the listener does not use them |

`database update-etcd <name>` flags (exactly one of `--enabled` and
`--disabled` is required; a call with neither is refused and changes nothing):

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--enabled` | bool | `false` | Enable the etcd listener |
| `--disabled` | bool | `false` | Disable the etcd listener |
| `--listen-addr` | string | (none) | etcd gRPC listen address; `--enabled` needs it |
| `--advertise-urls` | string list | (none) | Advertised client URLs, recorded only |

The call replaces the whole etcd setting. `--enabled` without `--listen-addr`
is refused by the server and the stored setting stays; `--disabled` without an
address clears the stored address and URLs.

Both verbs exit `0` on success and `1` on any error, which they print to
stderr. On success they print the database: as `Name:`, `Backend:`, `Status:`
lines with an `Etcd:` block (`Enabled`, `Listen`, `Advertise`) under
`--output table`, or the database record under `--output json` / `yaml`.

The listener starts, moves or stops at once; the daemon is not restarted.
`update-etcd` replaces the whole etcd setting, so pass `--listen-addr` and
`--advertise-urls` each time. If the listener cannot start, `update-etcd` fails
with the reason and the setting stays recorded; run it again to retry.
`database create` succeeds and the daemon logs the reason.

The database's backend must be `raft`, the default on a node in mode `raft`;
any other `--backend` is refused. The node must run in mode `raft` and the
daemon's `raft.sm_type` must be `mvcc`, or the listener refuses to start.

**All three etcd flags, and `database update-etcd` itself, exist only on a
`qrdb` built with `WITH_QRDB_ETCD=1` (the default).** A build with
`WITH_QRDB_ETCD=0` has no `database update-etcd` subcommand at all — cobra
reports `unknown command` — and `database create` has no `--etcd`,
`--etcd-listen-addr` or `--etcd-advertise-urls` flag. The service layer
mirrors this on every transport, CLI included: enabling etcd on any database
— through `create`, `update-etcd`, or a YAML `databases[].etcd` block in
`qrdbd`'s own configuration file — is refused before anything is persisted,
with a typed error whose message, exactly as printed, is `service: database:
etcd wire protocol not compiled in: requires build tag qrdb_etcd`.

## Driving it with etcd's own tools

Once a database has etcd enabled, its endpoint is an etcd v3 endpoint. Use
`etcdctl`:

```bash
# Set environment for mTLS
export ETCDCTL_API=3
export ETCDCTL_ENDPOINTS=https://localhost:2379
export ETCDCTL_CACERT=/etc/qrdb/tls/ca.pem
export ETCDCTL_CERT=/etc/qrdb/tls/client.pem
export ETCDCTL_KEY=/etc/qrdb/tls/client-key.pem

# Basic KV operations
etcdctl put mykey "hello world"
etcdctl get mykey
etcdctl del mykey

# Range queries
etcdctl get --prefix /config/
etcdctl get --prefix /config/ --keys-only

# Watch
etcdctl watch --prefix /events/

# Leases
etcdctl lease grant 60
# (use the lease ID that grant printed)
etcdctl put mykey "value" --lease=694d7b0c6b5ae90a
etcdctl lease keep-alive 694d7b0c6b5ae90a
etcdctl lease revoke 694d7b0c6b5ae90a

# Transactions
# (compares, then success requests, then failure requests, split by blank lines)
etcdctl txn <<EOF
mod("mykey") = "0"

put mykey "initial"

get mykey

EOF

# Cluster info
etcdctl member list
etcdctl endpoint status
```

There is no username or password: `etcdctl user` and `etcdctl role` commands
are refused with `PERMISSION_DENIED`.

## Parity

`qrdb database update-etcd` is driven on every transport by the Docker-based
`test/integration/api` suite. The etcd protocol itself is covered by
`make test-etcd` (unit) and by the `clientv3` flows in
`test/integration/etcd_test.go`; it has no `qrdb` verb of its own.
