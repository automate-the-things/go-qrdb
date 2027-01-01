Added:

- **The protection report of `pkg/protection` names the barrier's algorithms
  (#2720).** `BarrierProtection` states the cipher values are encrypted with
  (key, nonce and tag length, and how many messages one key encrypts), the
  derivation of the cipher's key, and what seals the root key: the passphrase
  derivation with its costs, the Shamir split and the HPKE suites that carried
  its shares to the holders, or the node barrier's own algorithms. Each has a
  class: classical, hybrid, post-quantum, or none for an algorithm without a
  public-key part. For a barrier this node has not opened they come from the
  stored root-key record and holder roster; the costs of a passphrase
  derivation are stated only while the barrier is open under its passphrase.
  A barrier opened by its recovery quorum states what sealed its root key,
  which a recovery does not change. A report leaves out what the node does not
  know. `sdk/go` exports the class as `AlgorithmClass`. No API, SDK or CLI
  serves the report yet.
