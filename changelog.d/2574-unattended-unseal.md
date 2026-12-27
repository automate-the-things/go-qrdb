Added:

- feat(tenant): after a restart a node asks the key provider again for every tenant barrier it holds whose owner named a key reference, and unseals it with no call from anyone. A refusal or an unreachable provider leaves the barrier sealed, and the node asks again after 1 second, doubling up to 1 minute.
- feat(tenant): a barrier with a key reference that its owner sealed stays sealed across restarts until an authorized unseal. The node records the owner's seal in its own system store.

Changed:

- feat(cli)!: `qrdb tenant barrier-unseal` sends no key when `--key` is left out, and an unseal that carries a key is refused for a barrier with a key reference. The CLI type `TenantUnsealInputError` is removed.
