Changed:

- **An encrypted volume pool records how its key is derived (#2723).** At a
  pool's first unlock the node writes a small sealed record beside the root
  key. It names the algorithm and the key length, and both are bound into the
  derivation. At every later unseal the node reads it; a changed or
  missing record keeps that pool locked. Back up every key whose name starts
  with `<root key path>.volume-key` together with the root key.
- **Breaking: volumes encrypted by an earlier release do not open (#2723).**
  The derivation of the volume key changed and nothing is migrated. Move the
  tenants off an encrypted pool before the upgrade, or create the pool's
  volumes again. The log of the first unlock that fails for such a pool says
  that it had no key record. A pool on a plain directory (`dir`) is not
  affected. With a key provider of your own, a pool opens only if the provider
  returns the same key as before the upgrade. One that calls
  `volume.DeriveVolumeKey` returns another key now: move that pool's tenants
  off before the upgrade too, or create its volumes again.
- **`volume.DeriveVolumeKey` takes the algorithm header (#2723).** Its second
  argument is an `algparams.Header`. One that does not describe a 32-byte key
  is refused with `*volume.VolumeKeyDerivationError`.
