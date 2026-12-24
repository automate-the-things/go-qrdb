Added:

- **The Kubernetes storage test helpers run against the etcd listener (#2209).** `test/etcdconformance/storage` is a test module of its own that runs every storage helper `k8s.io/apiserver/pkg/storage/testing` exports, with the store and the etcd client of each pinned Kubernetes minor. The scheduled etcd conformance job has a `storage` leg per minor, `make etcd-conformance-storage K8S_MINOR=<minor>` runs one against a conformance cluster, and `make test-etcdconformance` fails when a minor exports a helper the suite does not run.
