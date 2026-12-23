Added:

- **The software CA key and node leaves can use ML-DSA, Ed25519 or a larger ECDSA curve (#2722).** `cakey.WithKeyAlgorithm` sets the algorithm of the CA key the built-in provider generates, and `clusterca.IssueNodeLeafWithAlgorithm` that of a node leaf's key, both named through the new `pkg/keyalg`. The default stays ECDSA P-256 and no configuration key selects another yet. A CA key already stored keeps its algorithm. A joining node's CSR may carry an ML-DSA key, and a leaf over an Ed25519 or ML-DSA key no longer asserts keyEncipherment, which RFC 8410 and RFC 9881 forbid.
