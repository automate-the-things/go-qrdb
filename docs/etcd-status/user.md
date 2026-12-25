# Reading etcd status

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Any etcd v3 client can read the status of a database through its etcd listener. First set up [the listener and the client certificate](../etcd-compatibility/user.md) and [the `etcdctl` environment](../etcd-compatibility/cli.md). The caller needs `admin:status` for the status and `admin:peers` for the members.

## With etcdctl

```bash
# Version, size, leader, term and applied index
etcdctl endpoint status --write-out=table

# The members of the Raft group that serves the database
etcdctl member list --write-out=table
```

## From Go

With `go.etcd.io/etcd/client/v3`, `client` being a connected `*clientv3.Client`:

```go
st, err := client.Status(ctx, "https://localhost:2379")
if err != nil {
	return err
}
fmt.Println(st.Version, st.DbSize, st.Leader, st.RaftTerm, st.RaftAppliedIndex)

members, err := client.MemberList(ctx)
if err != nil {
	return err
}
for _, m := range members.Members {
	fmt.Println(m.ID, m.PeerURLs, m.ID == st.Leader)
}
```

## Name the endpoints yourself

The member list carries Raft addresses, not etcd listeners. Do not use `etcdctl --cluster`, `client.Sync` or `clientv3.Config.AutoSyncInterval`: each connects to the addresses in the member list.

## Troubleshooting

| Symptom | Do |
|---|---|
| `serving group not configured` | The database's store is on one node and has no Raft group. Its status is not available through etcd. |
| `serving group <id> is not held by this node` | Ask a node that holds a replica of the group. |
| `INTERNAL`, `status: ...` | The group could not serve a read, for example because it has no leader. Retry. |
| `endpoint status` is slow after writes | The size is read again when the revision changes. Ask less often on a large database. |
