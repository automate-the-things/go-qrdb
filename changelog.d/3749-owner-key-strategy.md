Added:

- **A barrier can be sealed for its owner's passkeys and recovery key
  (#3749).** The `owner-key` seal strategy (`seal.StrategyOwnerKey`) stores each
  node's root key wrapped under a symmetric key once for each entry of the
  owner's list. The owner's client opens a wrap and gives the node its own root
  key back with a fresh wrap; the secret behind the wrap stays with the client.
  Entries for devices that hold a private key are planned. The Go client is the
  new package `sdk/go/ownerkey`, whose test vectors serve clients in other
  languages. `owner-key` is one of the software strategies a tenant may choose
  when `allowed_barrier_modes` is empty. Tenant barrier init does not take it.
