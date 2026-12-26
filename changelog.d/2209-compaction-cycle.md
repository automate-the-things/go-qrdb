Added:

- **The Kubernetes API server's compaction cycle is raced against the etcd listener (#2209).** The scheduled etcd conformance job has a `compaction` leg per pinned Kubernetes minor: clients on all three nodes race the API server's compare-and-swap on the compaction key, by hand and with that minor's own compactor. The leg fails unless exactly one client wins each round, the others read what it wrote, and every node then refuses a range and a watch below the revision the winner compacted at. `make etcd-conformance-compaction K8S_MINOR=<minor>` runs it against a conformance cluster.
