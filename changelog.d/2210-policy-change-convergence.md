Added:

- **Replicas follow a changed placement policy (#2210).** When a tenant's
  placement policy changes, or a node stops being admitted by it, the leader of
  each of the tenant's groups moves the replicas the policy now refuses. It adds
  one replica on an admitted node, waits until that replica votes, and only then
  removes one refused replica, so the group never has fewer voters than its
  replication factor and never drops below a quorum. Without an admitted node to
  move to, the refused replica stays and the node logs why; only a tenant's
  home group gives up a refused replica without a new one, once enough of its
  voters are on admitted nodes. A scale or another
  replica change for the same group is refused as a conflict while a replica is
  being replaced.
