Changed:

- **etcd `Status` reports the group that serves the database (#2208).** The version is etcd 3.5.13, the lowest release at which the kube-apiserver enables every etcd feature it detects; the database size, Raft term, applied index and leader are those of the database's serving Raft group, and `MemberList` lists that group's members.
