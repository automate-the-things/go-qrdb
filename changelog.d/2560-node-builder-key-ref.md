Added:

- feat(dek): the node builder passes a DEK key-wrap provider ID and key reference to the software tenant DEK keyring: `node.WithDEKProviderID` and `node.WithDEKKeyRef` (and `server.WithDEKProviderID` and `server.WithDEKKeyRef`, surfaced as `CryptoOptions.DEKProviderID` and `DEKKeyRef` and carried in `lifecycle.Infra.DEKProviderID` and `DEKKeyRef`) wrap each new key version under a composer's registered `keywrap.Provider` and a tenant-scoped reference. Unset, the keyring keeps the built-in `"software"` provider and the tenant ID; a `WithDEKProvider` device ignores both (#2560).
