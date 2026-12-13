Added:

- **An etcd watch keeps etcd's progress and leader contract (#2207).** `Created` and `Canceled` responses carry the current revision. A `ProgressRequest`, and the periodic `progress_notify` of a watch created with it, is answered on each watch with a revision no newer than the events already delivered on that watch, and only after a `start_revision` replay is done. A watch stream opened with require-leader is refused with `etcdserver: no leader` while the database's Raft group has no leader. The upstream etcd client proves each in the integration suite.
