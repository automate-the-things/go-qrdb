Added:

- **Nightly etcd conformance job (#2209).** The nightly CI run, a manual dispatch and a pull request that changes the conformance harness now run one conformance leg per pinned Kubernetes minor. Each leg fails when the pinned Kubernetes versions are no longer the newest stable ones. A result job publishes every leg's verdict in the job summary and in the `etcd-conformance-result` artifact, and passes only when every leg passed.
