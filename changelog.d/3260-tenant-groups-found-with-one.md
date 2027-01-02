Changed:

- **One node founds a tenant's Raft group, and its leader adds the rest (#3260).**
  A tenant's home group or dedicated-raft database used to start with every
  placed node as a founding voter, and could serve nothing until a majority of
  them had the tenant's barrier open. Now the first placed node whose barrier is
  open starts the group with itself as the only member. The leader adds the
  other nodes as observers and promotes each once it answers and holds what the
  leader has applied, until the group has the number of replicas asked for. It
  does so during a rolling upgrade too, on nodes of either release. A group
  founded by an earlier release goes on from its log. Where no node holds that
  log, no node founds the group again: a request for the database is refused
  after 15 seconds without an answer from a leader. The `RaftHost` interface
  of `pkg/service` no longer has `AddFollowerNode`, and `pkg/server` no longer
  exports `ReplicaRecordReader`. A `Promoter` passed to `WithPromoter` also needs
  the methods `CommittedMembers` and `AddObserver` for the leader to add the
  placed replicas; with only the two it had, the leader promotes and adds none.
  A create returns once the group is founded and
  every replica it asked for, one or several, is a voter, or after 10 seconds
  without the ones that are not, as can happen on a slow disk. A rebalance move of the founder's replica waits until another
  replica has been promoted, and is refused unchanged if none is. The wait ends
  with a conflict when the placement entry names another group or the replica
  has moved. A move of a group's single replica is refused unchanged with
  `RebalanceSoleReplicaError`.

Fixed:

- **An added replica of a young group becomes a voter (#3260).** A group that
  has taken no snapshot yet sends a new replica its log, and such a replica was
  never recorded as caught up, so it stayed an observer.
- **A group elects a leader after all its nodes restart (#3260).** A replica
  that restarted before its first snapshot had no address for the members added
  after the group was founded, and could not ask them for their votes. It now
  takes a snapshot at such a start and reads the addresses from it.
- **A tenant create outlasts a slow system group (#3260).** A read or write of
  the home group's placement entry that timed out undid the whole create. The
  start of the home group is now tried again within the 30 seconds a create
  waits for it.
- **A promoted replica that leads its group is not restarted (#3260).** A
  replica starts again as a voter after its promotion. When it had become the
  leader in the meantime, as in a rebalance move of the founder's replica, the
  restart left the group without a leader and the move failed. It is now
  left running for as long as it leads.
- **A move asks again when the new leader is not ready (#3260).** A replica
  that has just started again as a voter refuses the leadership for a short
  time. A rebalance move that ran into this waited 5 seconds in vain and then
  removed the leader itself, which left the group without a leader until its
  next election. The leadership is now offered a second time.
- **A new group gets its voters sooner (#3260).** The nodes checked a new group
  less and less often while it elected its leader or caught up a replica. A
  create on a slow disk could then reach its 10 seconds with one voter, and the
  group could not lose that node. They now check it four times a second for the
  first 10 seconds of each step.
