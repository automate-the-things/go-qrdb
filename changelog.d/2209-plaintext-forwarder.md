Added:

- **Plaintext forwarder for the etcd conformance run (#2209).** `etcdconformance forward` serves the conformance cluster in plaintext on a loopback address, for the upstream suites that cannot speak TLS. It opens a mutual-TLS connection to a node for each connection it accepts, always verifies the node's certificate, and refuses any listen address that is not loopback. It is test tooling: the product's etcd listener stays mutual TLS only.
