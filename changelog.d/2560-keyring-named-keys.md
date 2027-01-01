Added:

- feat(dek): the tenant DEK keyring holds named keys (`dek.NamedProvider`:
  `CreateKey`, `KeyStatus`, `ListKeys`, `RotateKey`, `DisableKey`,
  `DestroyKey`, `EncryptKey`, `DecryptKey`), each a separate key per tenant
  and name, stored at `__sys:dek/keys/<name>` beside the unchanged default
  keyring. Disable is one-way and refuses encrypt, decrypt and rotate;
  destroy removes every version's wrapped key and keeps the name taken.
  Named ciphertexts carry format 2 and bind the key name, so the default
  keyring refuses them and the reverse. New errors: `UnknownKeyError`,
  `KeyExistsError`, `KeyDisabledError`, `KeyDestroyedError`,
  `UnsupportedError`. No service, API or CLI reaches named keys yet (#2560).
