Changed:

- **A one-node cluster grows without a restart of its founder (#3260).** A node
  alone in its peer list runs its Raft transport from its first start when it
  holds a Raft certificate and either signs joins (`--cluster-join-enabled`) or
  has a Raft address that another host can dial. It then uses the ordinary
  election timing. A founder that signs joins adds a second node while it keeps
  running; one that does not is restarted with `--cluster-join-enabled` first,
  because a new member enrolls with a member that signs joins. A node
  that signs joins needs a fixed port in its Raft and its listen address: on
  port 0 it does not start. A node on a loopback Raft address that signs no
  joins still has no transport, unless its Raft log names another member: a
  founder that has grown keeps its transport, whatever it is started with, until
  the removal of its last other member is committed. A node started with `--join` always has one, so it needs a fixed Raft port. It
  never makes a cluster CA of its own, also when its peer list names one entry:
  it enrolls with its `--bootstrap-*` flags, loads the certificate it has, or is
  refused. An embedded node with `raft.join` needs `node.WithRaftMTLS`. Like
  every node with a transport, a `qrdbd` founder answers with a retryable
  `SEAL_STATE_UNCONFIRMED` for a moment after its start, until it has read which
  features its cluster has activated. An embedded founder is handed out by
  `node.NewClusteredNode` after that check. When the check refuses the founder,
  times out or is cancelled, the constructor and `Unseal` return that error:
  the constructor hands out no node, and `Unseal` leaves the node sealed.
