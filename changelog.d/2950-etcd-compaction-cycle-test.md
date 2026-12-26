Changed:

- **The etcd listener's documentation says what is tested for Kubernetes (#2950).** An integration test now runs the API server's compaction cycle on three nodes: several etcd clients race a compare-and-swap on the version of one key, and the winner calls `Compact`. No test runs `kube-apiserver`, and it is still not a supported client.
