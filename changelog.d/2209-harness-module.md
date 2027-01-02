Added:

- **The etcd conformance harness starts as its own test module (#2209).** `test/etcdconformance` pins the three newest upstream Kubernetes minors, none older than 1.36, that the conformance run covers, and defines the run's published result, which passes only when every suite passed for every minor. A suite's report counts only for the commit, image and Kubernetes release it names. `make test-etcdconformance` runs its unit tests, `make test` includes them, and CI runs that target on every code pull request. No conformance suite runs against the listener yet.
