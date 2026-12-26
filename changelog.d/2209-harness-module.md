Added:

- **The etcd conformance harness starts as its own test module (#2209).** `test/etcdconformance` pins the three newest upstream Kubernetes minors, none older than 1.36, that the conformance run covers, and defines the run's published result, which passes only when every suite passed for every minor. `make test-etcdconformance` runs its unit tests, and CI runs that target on every code pull request. No conformance suite runs against the listener yet.
