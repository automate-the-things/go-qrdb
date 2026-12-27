# Using etcd watch

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Any etcd v3 client can watch a database through its etcd listener. First set up [the listener and the client certificate](../etcd-compatibility/user.md) and [the `etcdctl` environment](../etcd-compatibility/cli.md). The caller needs the permission `watch:watch_prefix`.

## Watch with etcdctl

```bash
# One key
etcdctl watch mykey

# A prefix, with previous values
etcdctl watch --prefix --prev-kv /events/

# The keys from a up to, not including, m
etcdctl watch a m

# Everything since revision 42, then live
etcdctl watch --prefix --rev=42 /events/
```

A key deleted because its lease expired arrives as a delete event.

## Watch from Go

With `go.etcd.io/etcd/client/v3`, `client` being a connected `*clientv3.Client`:

```go
ctx := clientv3.WithRequireLeader(context.Background())
for resp := range client.Watch(ctx, "/events/",
	clientv3.WithPrefix(),
	clientv3.WithPrevKV(),
	clientv3.WithProgressNotify(),
) {
	if err := resp.Err(); err != nil {
		return err
	}
	for _, ev := range resp.Events {
		fmt.Println(ev.Type, string(ev.Kv.Key))
	}
	// Every event through this revision has been received.
	next = resp.Header.Revision + 1
}
```

To resume, watch again with `clientv3.WithRev(next)`. Add `clientv3.WithFragment()` when one transaction can change more than 1.5 MiB.

## Troubleshooting

| Symptom | Do |
|---|---|
| The watch ends with a compact revision | The history is gone. Read the range again, then watch from that read's revision plus 1. |
| `watcher event buffer overflow` | The client read too slowly. Watch again from the last revision received, or raise `watch.buffer_size`. |
| `store recovered from a snapshot` | Watch again from the last revision received. |
| `watcher limit reached` | Close watches, or raise `watch.max_watchers`. |
| `etcdserver: no leader` | The database has no Raft leader. Retry when it has one. |
