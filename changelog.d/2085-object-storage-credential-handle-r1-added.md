Added:

- **The object-storage credential crosses only as a protected-memory handle**
  (#1143, SPEC row `object-storage-credential-handle`). The `objstore`
  backend reads `storage.objstore.credentials.key_file` / `secret_file` into
  go-enclave handles and passes them to go-objstore's
  `Storage.Configure(settings, common.Credentials)`; settings never carry a
  credential, the adapter holds no plaintext copy, and both handles are
  destroyed when the open returns, on success and on every error path.
  qrdbd never echoes either value or writes it under its data directory.
- **`objstore` `Engine.Close` waits for calls in flight and releases its
  providers once** (#1566). Every engine call holds a lifetime lock from its
  closed check to its return and rechecks closed under it; `Close` waits for
  those calls, then closes the data and journal providers once (the local
  provider's `os.Root` and lifecycle goroutine), and a failed `objstore.New`
  releases every provider it created.
