# etcd Compatibility — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

Point `etcdctl` or a `clientv3` program at a qrdb database and it works as an
etcd v3 endpoint. A `Txn` evaluates its compares and then runs its chosen
branch as separate operations until the SPEC row etcd-txn makes it one atomic
entry ([api.md](api.md#rpc-coverage)). `kube-apiserver` is not a supported client until the SPEC row
etcd-kubernetes-conformance passes ([api.md](api.md#kubernetes)).

## Prerequisites

- A daemon built with `WITH_QRDB_ETCD=1` (the Makefile default). Check with
  `qrdb admin capabilities` — `etcd` must be listed.
- TLS and auth enabled on the daemon; the etcd listener refuses to start
  otherwise.
- Client certificates from the same CA. There is **no username or password** —
  the CN is your username, the OU is your tenant.

## First run

Create a database with etcd enabled, on a node running in mode `raft`; any
backend serves it.

```bash
qrdb database create k8s --etcd --etcd-listen-addr :2379
```

Then talk to it as etcd:

```bash
export ETCDCTL_API=3
etcdctl --endpoints=https://db.example.com:2379 \
        --cacert=ca.pem --cert=client.pem --key=client-key.pem \
        put /foo bar

etcdctl --endpoints=https://db.example.com:2379 \
        --cacert=ca.pem --cert=client.pem --key=client-key.pem \
        get /foo
```

## Common tasks

**Set the TLS server name.** `etcdctl` sends the host of `--endpoints` as the
TLS server name (SNI) and checks the server certificate against it. It has no
flag for another name, so use the name in the endpoint and have it resolve to
the address you want. A `clientv3` program can dial an address and set the name
itself:

```go
tlsConfig.ServerName = "db.example.com"
cli, err := clientv3.New(clientv3.Config{
    Endpoints: []string{"https://192.0.2.10:2379"},
    TLS:       tlsConfig,
})
```

**Turn etcd on or off for an existing database.**

```bash
qrdb database update-etcd k8s --enabled --listen-addr :2379
qrdb database update-etcd k8s --disabled
```

**Grant a client what it calls.** The client certificate's role needs the
permission of every RPC the client calls ([api.md](api.md#rpc-coverage)), for
example `kv:range`, `kv:put`, `kv:delete`, `transaction:execute`,
`watch:watch_prefix`, `admin:status` and the `lease:*` permissions, and must
belong to the tenant that owns the database. The daemon's `raft.sm_type` must
be `mvcc`: the etcd API depends on revisions, watches, leases and transactions.
On a state machine without MVCC revision history (the default `pebble`) the etcd
server refuses to start with "etcd: the etcd API requires a state machine with
MVCC revision history (raft.sm_type: mvcc)", and a put that reached one would
be refused with `FAILED_PRECONDITION` rather than answered with revision 0.

**Run more than one etcd cluster.** Create a second database with etcd enabled.
Each listener serves only its own database's keys, watches and leases, so two
etcd clients can share a qrdb deployment without seeing each other. On the
shared shard revisions are store-global; give each cluster a raft-isolated
tenant if it needs a revision counter of its own.

## Troubleshooting

**The etcd listener never came up.** The listener refuses to start rather than
fail later. Check that the node runs in mode `raft`, that TLS and auth are both
enabled, that `raft.sm_type` is `mvcc`, and that the database is not sealed.

**`etcdctl user` or `etcdctl role` returns "permission denied".** That is
permanent. Authentication is mTLS and authorization is qrdb RBAC; etcd's own
auth RPCs are not served. Use `qrdb roles` to grant permissions.

**The etcd listener refuses to start with "refusing to serve database ...
without authentication".** The node has no TLS or no authentication configured.
The listener never serves an unauthenticated port.

**Every RPC fails with "unauthenticated" or "etcd: permission denied".** Present
a client certificate, issued to a user of the tenant that owns the database.

**Operations fail with permission errors partway through a workload.**
Authorization is per RPC, mapped from the etcd operation to a qrdb permission.
Your certificate's role is missing one of them — the mapping table is in
[api.md](api.md#rpc-coverage).

**A client reports compacted revisions.** A client that calls `Compact`
discards this database's revision history by design -- never another
database's. If a watcher fell
behind further than the retained window, it must re-list rather than resume.

**A client's `Compact` returns `permission denied`.** Its
certificate's role lacks `mvcc:compact`. Grant it to the role in the tenant
that owns the database; a role in any other tenant cannot compact it.

**`etcdctl defrag` is refused.** `Maintenance.Defragment` is not served; the
storage engine compacts on its own.

**A watch on one database saw nothing from another.** Correct — watch streams do
not cross databases. Each listener serves only its own database's keys, watches
and leases.
