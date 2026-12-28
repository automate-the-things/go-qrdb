Changed:

- **One node founds a tenant's Raft group, and its leader adds the rest (#3260).**
  A tenant's home group or dedicated-raft database used to start with every
  placed node as a founding voter, and could serve nothing until a majority of
  them had the tenant's barrier open. Now the first placed node whose barrier is
  open starts the group with itself as the only member. The leader adds the
  other nodes as observers and promotes each once it has caught up, until the
  group has the number of replicas asked for. A group founded by an earlier
  release goes on from its log. The `RaftHost` interface of `pkg/service` no
  longer has `AddFollowerNode`. A rebalance move of the founder's replica waits
  until another replica has been promoted, and is refused unchanged if none is.

Fixed:

- **An added replica of a young group becomes a voter (#3260).** A group that
  has taken no snapshot yet sends a new replica its log, and such a replica was
  never recorded as caught up, so it stayed an observer.
