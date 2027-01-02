Fixed:

- **A read at exactly the compacted revision is answered (#3027).** After a compaction to revision N, a single-key or range read at N was refused as compacted, though etcd answers it and the keys' state at N was still stored. It now returns the state at N on every transport and through the etcd listener, and `kv restore --revision N` works; a read below N is still refused, and so are a second compaction to N and a watch starting at N, whose events the compaction discards.
