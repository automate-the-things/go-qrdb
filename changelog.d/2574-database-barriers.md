Added:

- feat(database): a database with a store of its own can be created with a barrier whose key a key provider releases: `keyRef` in the barrier configuration on every transport and in the SDK, `--barrier-key-ref` in the CLI. After a restart the node asks the provider again and opens the database with no call from anyone. A refusal or an unreachable provider leaves it sealed, and the node asks again.
- feat(database): the barrier status of such a database shows the last attempt at the key provider: its outcome, the key's custody and the time, never the provider's reason.
- feat(database): a database barrier that its owner sealed stays sealed across restarts until an authorized unseal. The node records the owner's seal in its own system store.

Changed:

- feat(database)!: a key reference with the `passphrase`, `shamir` or `none` strategy is refused at create and at reopen, and an unseal that carries a secret is refused for a barrier with a key reference. The Go method `DatabaseBarrierManager.BarrierStatus` returns `*database.BarrierStatus`, which embeds `seal.BarrierStatus` and adds the key provider's last answer.
